package com.seshat.demo;

import co.elastic.clients.elasticsearch.ElasticsearchClient;
import co.elastic.clients.elasticsearch._types.ElasticsearchException;
import co.elastic.clients.elasticsearch._types.Refresh;
import co.elastic.clients.elasticsearch._types.SortOrder;
import co.elastic.clients.elasticsearch._types.query_dsl.Query;
import com.fasterxml.jackson.annotation.JsonProperty;
import com.seshat.ingestion.service.DeletedRunCheck;
import com.seshat.queue.QueueStatsService;
import com.seshat.queue.QueueWorkBarrier;
import com.seshat.storage.elasticsearch.ElasticsearchBulkWriter;
import org.springframework.http.HttpStatus;
import org.springframework.stereotype.Service;
import org.springframework.web.server.ResponseStatusException;

import java.io.IOException;
import java.nio.file.FileVisitResult;
import java.nio.file.Files;
import java.nio.file.NoSuchFileException;
import java.nio.file.Path;
import java.nio.file.SimpleFileVisitor;
import java.nio.file.attribute.BasicFileAttributes;
import java.util.ArrayList;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;

/**
 * 시연 실행 이력과 삭제 상태를 Elasticsearch 별도 관리 인덱스(seshat-demo-runs-v1)에 보관한다.
 * 수신과 소비 경로의 삭제 여부 확인은 메모리 캐시를 통해 O(1)로 응답하여
 * 매 이벤트마다 ES를 조회하는 병목을 만들지 않는다.
 */
@Service
public class DemoRunCleanupService implements DeletedRunCheck {

    public static final String RUNS_INDEX = "seshat-demo-runs-v1";

    private static final System.Logger LOG = System.getLogger(DemoRunCleanupService.class.getName());
    private static final String LOGS_INDEX = ElasticsearchBulkWriter.INDEX;
    private static final Path WORK_ROOT = Path.of("build", "demo-runs").toAbsolutePath().normalize();
    private static final int MAX_HISTORY_SIZE = 1_000;

    private final ElasticsearchClient elasticsearch;
    private final QueueWorkBarrier workBarrier;
    private final QueueStatsService stats;

    private final Set<String> deletedRunSources = ConcurrentHashMap.newKeySet();
    private volatile boolean runsIndexReady;
    private volatile boolean cacheLoaded;

    public DemoRunCleanupService(
            ElasticsearchClient elasticsearch,
            QueueWorkBarrier workBarrier,
            QueueStatsService stats
    ) {
        this.elasticsearch = elasticsearch;
        this.workBarrier = workBarrier;
        this.stats = stats;
    }

    @Override
    public boolean isDeletedOrDeleting(String runId, String sourceId) {
        if (runId == null || sourceId == null) {
            return false;
        }
        ensureCacheLoadedQuietly();
        return deletedRunSources.contains(cacheKey(runId, sourceId));
    }

    /**
     * 테스트 또는 로컬 초기화에서 삭제 상태를 캐시에 반영한다.
     */
    public void markDeletedInCache(String runId, String sourceId) {
        deletedRunSources.add(cacheKey(runId, sourceId));
    }

    void register(String runId, String sourceId, DemoScenarioController.Scenario scenario) {
        try {
            ensureRunsIndex();
            var entry = new RunEntry(runId, sourceId, scenario.name(), System.currentTimeMillis(), State.RUNNING);
            elasticsearch.index(request -> request
                    .index(RUNS_INDEX)
                    .id(runId)
                    .document(entry)
                    .refresh(Refresh.WaitFor));
        } catch (IOException error) {
            throw new IllegalStateException("시연 실행 이력을 등록하지 못했습니다.", error);
        }
    }

    void finish(String runId, boolean succeeded) {
        try {
            RunEntry existing = findRun(runId);
            if (existing == null || existing.state() != State.RUNNING) {
                return;
            }
            var updated = new RunEntry(
                    existing.runId(),
                    existing.sourceId(),
                    existing.scenario(),
                    existing.startedAtMs(),
                    succeeded ? State.COMPLETED : State.FAILED
            );
            elasticsearch.index(request -> request
                    .index(RUNS_INDEX)
                    .id(runId)
                    .document(updated)
                    .refresh(Refresh.WaitFor));
        } catch (IOException error) {
            throw new IllegalStateException("시연 실행 종료 상태를 갱신하지 못했습니다.", error);
        }
    }

    public List<RunEntry> history() {
        try {
            ensureCacheLoaded();
            var response = elasticsearch.search(s -> s
                            .index(RUNS_INDEX)
                            .size(MAX_HISTORY_SIZE)
                            .query(Query.of(q -> q.bool(b -> b
                                    .mustNot(m -> m.term(t -> t.field("state").value(State.DELETED.name()))))))
                            .sort(sort -> sort.field(f -> f.field("started_at_ms").order(SortOrder.Desc)))
                            .sort(sort -> sort.field(f -> f.field("run_id").order(SortOrder.Asc))),
                    RunEntry.class);
            List<RunEntry> runs = new ArrayList<>(response.hits().hits().size());
            for (var hit : response.hits().hits()) {
                if (hit.source() != null) {
                    runs.add(hit.source());
                }
            }
            return runs;
        } catch (ElasticsearchException error) {
            if (missingIndex(error)) {
                return List.of();
            }
            throw error;
        } catch (IOException error) {
            throw new IllegalStateException("시연 실행 이력을 조회하지 못했습니다.", error);
        }
    }

    public List<PreviewEntry> preview(String runId) throws IOException {
        List<RunEntry> runs = runId == null
                ? history().stream().filter(run -> run.state() != State.RUNNING).toList()
                : List.of(requireRun(runId));
        List<PreviewEntry> preview = new ArrayList<>(runs.size());
        for (RunEntry run : runs) {
            if (run.state() == State.DELETED) {
                throw new ResponseStatusException(HttpStatus.GONE, "이미 삭제된 시연입니다.");
            }
            long unaccounted = stats.getStats(run.runId()).unaccountedCount();
            preview.add(new PreviewEntry(run, unaccounted, countDocuments(run)));
        }
        return preview;
    }

    public synchronized List<CleanupResult> delete(List<String> runIds) {
        if (runIds == null || runIds.isEmpty() || runIds.stream().anyMatch(id -> id == null || id.isBlank())) {
            throw new ResponseStatusException(HttpStatus.BAD_REQUEST, "삭제할 시연 실행을 선택하세요.");
        }
        // 삭제를 시작하기 전에 요청 전체를 검증한다.
        List<RunEntry> runs = new LinkedHashSet<>(runIds).stream().map(this::requireRun).toList();
        return runs.stream().map(this::deleteRun).toList();
    }

    private RunEntry requireRun(String runId) {
        RunEntry run;
        try {
            run = findRun(runId);
        } catch (IOException error) {
            throw new IllegalStateException("시연 실행 정보를 읽지 못했습니다.", error);
        }
        if (run == null) {
            throw new ResponseStatusException(HttpStatus.NOT_FOUND, "등록된 시연 실행을 찾을 수 없습니다.");
        }
        if (run.state() == State.RUNNING) {
            throw new ResponseStatusException(HttpStatus.CONFLICT, "실행이 종료된 뒤 삭제할 수 있습니다.");
        }
        return run;
    }

    private CleanupResult deleteRun(RunEntry run) {
        if (run.state() == State.DELETED) {
            deletedRunSources.add(cacheKey(run.runId(), run.sourceId()));
            return new CleanupResult(run.runId(), true);
        }

        try {
            workBarrier.delete(() -> markStateUnchecked(run, State.DELETING));
            deletedRunSources.add(cacheKey(run.runId(), run.sourceId()));
            deleteDocuments(run);
            deleteWorkDirectory(run.runId());
            stats.clearRun(run.runId());
            markState(run, State.DELETED);
            return new CleanupResult(run.runId(), true);
        } catch (IOException | RuntimeException error) {
            LOG.log(System.Logger.Level.WARNING, "시연 데이터 삭제 실패 " + run.runId(), error);
            return new CleanupResult(run.runId(), false);
        }
    }

    private void markStateUnchecked(RunEntry run, State state) {
        try {
            markState(run, state);
            if (state == State.DELETING || state == State.DELETED) {
                deletedRunSources.add(cacheKey(run.runId(), run.sourceId()));
            }
        } catch (IOException error) {
            throw new IllegalStateException("시연 삭제 상태 기록에 실패했습니다.", error);
        }
    }

    private void markState(RunEntry run, State state) throws IOException {
        ensureRunsIndex();
        var updated = new RunEntry(run.runId(), run.sourceId(), run.scenario(), run.startedAtMs(), state);
        elasticsearch.index(request -> request
                .index(RUNS_INDEX)
                .id(run.runId())
                .document(updated)
                .refresh(Refresh.WaitFor));
    }

    private RunEntry findRun(String runId) throws IOException {
        try {
            var response = elasticsearch.get(g -> g.index(RUNS_INDEX).id(runId), RunEntry.class);
            return response.found() ? response.source() : null;
        } catch (ElasticsearchException error) {
            if (missingIndex(error)) {
                return null;
            }
            throw error;
        }
    }

    private void ensureCacheLoadedQuietly() {
        if (cacheLoaded) {
            return;
        }
        try {
            ensureCacheLoaded();
        } catch (IOException | RuntimeException ignored) {
            // 테스트 환경 등 ES가 아직 기동되지 않은 경우에는 메모리 캐시만 사용한다.
        }
    }

    private void ensureCacheLoaded() throws IOException {
        if (cacheLoaded) {
            return;
        }
        synchronized (this) {
            if (cacheLoaded) {
                return;
            }
            try {
                var response = elasticsearch.search(s -> s
                                .index(RUNS_INDEX)
                                .size(MAX_HISTORY_SIZE)
                                .query(Query.of(q -> q.terms(t -> t
                                        .field("state")
                                        .terms(v -> v.value(List.of(
                                                co.elastic.clients.elasticsearch._types.FieldValue.of(State.DELETING.name()),
                                                co.elastic.clients.elasticsearch._types.FieldValue.of(State.DELETED.name())
                                        )))))),
                        RunEntry.class);
                for (var hit : response.hits().hits()) {
                    if (hit.source() != null) {
                        deletedRunSources.add(cacheKey(hit.source().runId(), hit.source().sourceId()));
                    }
                }
            } catch (ElasticsearchException error) {
                if (!missingIndex(error)) {
                    throw error;
                }
            }
            cacheLoaded = true;
        }
    }

    private void ensureRunsIndex() throws IOException {
        if (runsIndexReady) {
            return;
        }
        synchronized (this) {
            if (runsIndexReady) {
                return;
            }
            if (!elasticsearch.indices().exists(request -> request.index(RUNS_INDEX)).value()) {
                try {
                    var created = elasticsearch.indices().create(request -> request
                            .index(RUNS_INDEX)
                            .mappings(m -> m
                                    .properties("run_id", p -> p.keyword(k -> k))
                                    .properties("source_id", p -> p.keyword(k -> k))
                                    .properties("scenario", p -> p.keyword(k -> k))
                                    .properties("started_at_ms", p -> p.long_(l -> l))
                                    .properties("state", p -> p.keyword(k -> k))));
                    if (!created.acknowledged()) {
                        throw new IOException("Demo runs management index creation was not acknowledged.");
                    }
                } catch (ElasticsearchException exception) {
                    if (exception.error() == null
                            || !"resource_already_exists_exception".equals(exception.error().type())) {
                        throw exception;
                    }
                }
            }
            runsIndexReady = true;
        }
    }

    private Query scope(RunEntry run) {
        return Query.of(q -> q.bool(b -> b
                .filter(f -> f.term(t -> t.field("run_id").value(run.runId())))
                .filter(f -> f.term(t -> t.field("source_id").value(run.sourceId())))));
    }

    private long countDocuments(RunEntry run) throws IOException {
        try {
            var response = elasticsearch.count(c -> c.index(LOGS_INDEX).query(scope(run)));
            if (response.shards().failed().intValue() > 0) {
                throw new IOException("시연 검색 문서 건수를 모두 확인하지 못했습니다.");
            }
            return response.count();
        } catch (ElasticsearchException error) {
            if (missingIndex(error)) {
                return 0;
            }
            throw error;
        }
    }

    private void deleteDocuments(RunEntry run) throws IOException {
        try {
            // 마지막 Bulk 결과가 검색에 보이는 상태에서 삭제를 시작한다.
            var refreshed = elasticsearch.indices().refresh(r -> r.index(LOGS_INDEX));
            if (refreshed.shards().failed().intValue() > 0) {
                throw new IOException("시연 검색 인덱스 갱신에 실패했습니다.");
            }
            var response = elasticsearch.deleteByQuery(d -> d.index(LOGS_INDEX).query(scope(run)).refresh(true));
            if (Boolean.TRUE.equals(response.timedOut()) || !response.failures().isEmpty()
                    || countDocuments(run) != 0) {
                throw new IOException("시연 검색 문서가 일부 남아 있습니다.");
            }
        } catch (ElasticsearchException error) {
            if (!missingIndex(error)) {
                throw error;
            }
        }
    }

    private boolean missingIndex(ElasticsearchException error) {
        return error.status() == 404
                && error.error() != null
                && "index_not_found_exception".equals(error.error().type());
    }

    private static String cacheKey(String runId, String sourceId) {
        return runId + "\0" + sourceId;
    }

    static Path workDirectory(String runId) {
        Path directory = WORK_ROOT.resolve(runId).normalize();
        if (!WORK_ROOT.equals(directory.getParent())) {
            throw new IllegalArgumentException("잘못된 시연 작업 경로입니다.");
        }
        return directory;
    }

    private void deleteWorkDirectory(String runId) throws IOException {
        Path directory = workDirectory(runId);
        try {
            Files.walkFileTree(directory, new SimpleFileVisitor<>() {
                @Override
                public FileVisitResult visitFile(Path file, BasicFileAttributes attributes) throws IOException {
                    Files.delete(file);
                    return FileVisitResult.CONTINUE;
                }

                @Override
                public FileVisitResult postVisitDirectory(Path path, IOException failure) throws IOException {
                    if (failure != null) {
                        throw failure;
                    }
                    Files.delete(path);
                    return FileVisitResult.CONTINUE;
                }
            });
        } catch (NoSuchFileException missing) {
            if (!Files.notExists(directory)) {
                throw missing;
            }
        }
    }

    public enum State { RUNNING, COMPLETED, FAILED, DELETING, DELETED }

    public record RunEntry(
            @JsonProperty("run_id") String runId,
            @JsonProperty("source_id") String sourceId,
            String scenario,
            @JsonProperty("started_at_ms") long startedAtMs,
            State state) {}

    public record PreviewEntry(
            RunEntry run,
            @JsonProperty("queue_count") long queueCount,
            @JsonProperty("indexed_count") long indexedCount) {}

    public record CleanupResult(@JsonProperty("run_id") String runId, boolean deleted) {}
}
