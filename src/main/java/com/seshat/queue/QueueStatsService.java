package com.seshat.queue;

import co.elastic.clients.elasticsearch.ElasticsearchClient;
import co.elastic.clients.elasticsearch._types.ElasticsearchException;
import co.elastic.clients.elasticsearch._types.query_dsl.Query;
import com.seshat.ingestion.dto.QueueStatsResponse;
import com.seshat.ingestion.dto.QueueTrafficResponse;
import com.seshat.storage.elasticsearch.ElasticsearchBulkWriter;
import org.springframework.stereotype.Service;

import java.io.IOException;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.LongAdder;

/**
 * SQLite log_queue 대신 메모리 기반 실시간 파이프라인 관측 집계와
 * Elasticsearch 기반 파싱 실패 건수 조회를 제공한다.
 * <p>
 * 메모리 집계는 프로세스 재시작 시 초기화되며, Kafka 물리 오프셋 lag와
 * 일대일 대응하지 않는다.
 */
@Service
public class QueueStatsService {

    static final long BUCKET_MS = 5_000;
    static final int BUCKET_COUNT = 180;
    private static final long RETENTION_BUCKETS = BUCKET_COUNT + 24;

    private final ElasticsearchClient elasticsearch;
    private final ConcurrentHashMap<String, RunCounters> byRun = new ConcurrentHashMap<>();
    private final ConcurrentHashMap<Long, LongAdder> acceptedBuckets = new ConcurrentHashMap<>();
    private final AtomicLong globalInFlight = new AtomicLong();
    private final AtomicLong globalRetrying = new AtomicLong();

    public QueueStatsService(ElasticsearchClient elasticsearch) {
        this.elasticsearch = elasticsearch;
    }

    public void recordAccepted(String runId, long count, long receivedAtMs) {
        if (runId == null || runId.isBlank() || count <= 0) {
            return;
        }
        counters(runId).accepted.add(count);
        long bucketStart = Math.floorDiv(receivedAtMs, BUCKET_MS) * BUCKET_MS;
        acceptedBuckets.computeIfAbsent(bucketStart, ignored -> new LongAdder()).add(count);
        pruneOldBuckets(bucketStart);
    }

    public void recordInFlightDelta(String runId, long delta) {
        if (delta == 0) {
            return;
        }
        if (runId != null && !runId.isBlank()) {
            counters(runId).inFlight.addAndGet(delta);
        }
        globalInFlight.addAndGet(delta);
    }

    public void recordRetryingDelta(long delta) {
        if (delta != 0) {
            globalRetrying.addAndGet(delta);
        }
    }

    public void recordStoredUnique(String runId, long count) {
        if (runId != null && !runId.isBlank() && count > 0) {
            counters(runId).storedUnique.add(count);
        }
    }

    public void recordDuplicates(String runId, long count) {
        if (runId != null && !runId.isBlank() && count > 0) {
            counters(runId).duplicates.add(count);
        }
    }

    public void recordFailedTopic(String runId, long count) {
        if (runId != null && !runId.isBlank() && count > 0) {
            counters(runId).failedTopic.add(count);
        }
    }

    public void recordDeletedSkipped(String runId, long count) {
        if (runId != null && !runId.isBlank() && count > 0) {
            counters(runId).deletedSkipped.add(count);
        }
    }

    public void clearRun(String runId) {
        if (runId != null) {
            byRun.remove(runId);
        }
    }

    public void clearAll() {
        byRun.clear();
        acceptedBuckets.clear();
        globalInFlight.set(0);
        globalRetrying.set(0);
    }

    public long countParseFailures(String runId) {
        if (runId == null || runId.isBlank()) {
            throw new IllegalArgumentException("run_id must not be blank.");
        }
        try {
            var response = elasticsearch.count(request -> request
                    .index(ElasticsearchBulkWriter.INDEX)
                    .query(Query.of(q -> q.bool(b -> b
                            .filter(f -> f.term(t -> t.field("run_id").value(runId)))
                            .filter(f -> f.term(t -> t.field("parse_status").value("FAILED")))))));
            return response.count();
        } catch (ElasticsearchException exception) {
            if (exception.status() == 404
                    && exception.error() != null
                    && "index_not_found_exception".equals(exception.error().type())) {
                return 0L;
            }
            throw new IllegalStateException("Failed to count parse failures from Elasticsearch.", exception);
        } catch (IOException exception) {
            throw new IllegalStateException("Failed to count parse failures from Elasticsearch.", exception);
        }
    }

    public QueueTrafficResponse getTraffic() {
        long end = Math.floorDiv(System.currentTimeMillis(), BUCKET_MS) * BUCKET_MS;
        long start = end - BUCKET_COUNT * BUCKET_MS;
        List<Long> counts = new ArrayList<>(BUCKET_COUNT);
        for (int index = 0; index < BUCKET_COUNT; index++) {
            long bucket = start + index * BUCKET_MS;
            LongAdder adder = acceptedBuckets.get(bucket);
            counts.add(adder == null ? 0L : adder.sum());
        }

        long totalUnaccounted = 0L;
        for (var entry : byRun.values()) {
            totalUnaccounted += entry.unaccounted();
        }
        long processing = Math.max(0L, globalInFlight.get());
        long retrying = Math.max(0L, globalRetrying.get());
        long queued = Math.max(0L, totalUnaccounted - processing);

        return new QueueTrafficResponse(
                start,
                end,
                BUCKET_MS,
                queued,
                processing,
                retrying,
                List.copyOf(counts)
        );
    }

    public QueueStatsResponse getStats(String runId) {
        if (runId == null || runId.isBlank()) {
            throw new IllegalArgumentException("run_id must not be blank.");
        }

        RunCounters c = byRun.get(runId);
        if (c == null) {
            return new QueueStatsResponse(runId, 0, 0, 0, 0, 0, 0);
        }

        long accepted = c.accepted.sum();
        long stored = c.storedUnique.sum();
        long duplicates = c.duplicates.sum();
        long failedTopic = c.failedTopic.sum();
        long inFlight = Math.max(0L, c.inFlight.get());
        long unaccounted = c.unaccounted();

        return new QueueStatsResponse(
                runId,
                accepted,
                stored,
                duplicates,
                failedTopic,
                inFlight,
                unaccounted
        );
    }

    private RunCounters counters(String runId) {
        return byRun.computeIfAbsent(runId, ignored -> new RunCounters());
    }

    private void pruneOldBuckets(long latestBucketStart) {
        long cutoff = latestBucketStart - RETENTION_BUCKETS * BUCKET_MS;
        acceptedBuckets.keySet().removeIf(bucket -> bucket < cutoff);
    }

    private static final class RunCounters {
        final LongAdder accepted = new LongAdder();
        final LongAdder storedUnique = new LongAdder();
        final LongAdder duplicates = new LongAdder();
        final LongAdder failedTopic = new LongAdder();
        final LongAdder deletedSkipped = new LongAdder();
        final AtomicLong inFlight = new AtomicLong();

        long unaccounted() {
            long resolved = storedUnique.sum() + duplicates.sum() + failedTopic.sum() + deletedSkipped.sum();
            return Math.max(0L, accepted.sum() - resolved);
        }
    }
}
