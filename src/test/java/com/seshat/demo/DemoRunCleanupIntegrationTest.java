package com.seshat.demo;

import co.elastic.clients.elasticsearch.ElasticsearchClient;
import com.seshat.ingestion.dto.ParsingMode;
import com.seshat.storage.elasticsearch.ElasticsearchBulkWriter;
import com.seshat.storage.elasticsearch.ElasticsearchDocumentFactory;
import com.seshat.storage.elasticsearch.StorageLogEvent;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.http.HttpStatus;
import org.springframework.web.server.ResponseStatusException;
import tools.jackson.databind.json.JsonMapper;

import java.nio.file.Files;
import java.util.List;
import java.util.UUID;

import static org.junit.jupiter.api.Assertions.*;

@SpringBootTest
class DemoRunCleanupIntegrationTest {
    private static final String DEMO_SOURCE = "demo-source";
    private static final String INDEX = ElasticsearchBulkWriter.INDEX;

    @Autowired private DemoRunCleanupService cleanup;
    @Autowired private ElasticsearchClient elasticsearch;
    @Autowired private ElasticsearchBulkWriter writer;
    @Autowired private ElasticsearchDocumentFactory documents;
    @Autowired private JsonMapper mapper;

    @Test
    void 삭제_미리보기의_종료된_시연만_정리하고_일반_데이터와_이후_실행을_보존한다() throws Exception {
        String completed = register();
        cleanup.finish(completed, true);
        String failed = register();
        cleanup.finish(failed, false);
        String running = register();
        String unregistered = demoShapedId();

        var selected = event(completed, DEMO_SOURCE);
        var otherSource = event(completed, "real-source");
        var ordinary = event(unregistered, DEMO_SOURCE);
        var active = event(running, DEMO_SOURCE);
        var indexedEvents = List.of(selected, otherSource, ordinary, active);

        var directory = DemoRunCleanupService.workDirectory(completed);
        Files.createDirectories(directory);
        Files.writeString(directory.resolve("app.log"), "test demo data");

        String newer = null;
        try {
            assertTrue(writer.create(indexedEvents).stream().allMatch(result -> result.successful()));
            elasticsearch.indices().refresh(r -> r.index(INDEX));

            assertEquals(HttpStatus.NOT_FOUND, assertThrows(ResponseStatusException.class,
                    () -> cleanup.delete(List.of(completed, unregistered))).getStatusCode());
            assertEquals(HttpStatus.CONFLICT, assertThrows(ResponseStatusException.class,
                    () -> cleanup.delete(List.of(completed, running))).getStatusCode());

            var preview = cleanup.preview(null);
            var completedPreview = preview.stream()
                    .filter(entry -> entry.run().runId().equals(completed)).findFirst().orElseThrow();
            assertEquals(1, completedPreview.indexedCount());

            newer = register();
            cleanup.finish(newer, true);

            var ids = List.of(completed, failed);
            assertTrue(cleanup.delete(ids).stream().allMatch(DemoRunCleanupService.CleanupResult::deleted));
            assertTrue(cleanup.delete(ids).stream().allMatch(DemoRunCleanupService.CleanupResult::deleted));
            assertFalse(Files.exists(directory));

            assertFalse(isIndexed(selected));
            for (var preserved : List.of(otherSource, ordinary, active)) {
                assertTrue(isIndexed(preserved));
            }
            assertTrue(cleanup.isDeletedOrDeleting(completed, DEMO_SOURCE));
            assertFalse(cleanup.isDeletedOrDeleting(completed, "real-source"));
            assertFalse(cleanup.isDeletedOrDeleting(newer, DEMO_SOURCE));
        } finally {
            for (var event : indexedEvents) {
                if (isIndexed(event)) {
                    elasticsearch.delete(d -> d.index(INDEX).id(documents.documentId(event)));
                }
            }
            for (String runId : List.of(completed, failed, running)) {
                elasticsearch.delete(d -> d.index(DemoRunCleanupService.RUNS_INDEX).id(runId));
            }
            if (newer != null) {
                String newerId = newer;
                elasticsearch.delete(d -> d.index(DemoRunCleanupService.RUNS_INDEX).id(newerId));
            }
            Files.deleteIfExists(directory.resolve("app.log"));
            Files.deleteIfExists(directory);
        }
    }

    private String register() {
        String runId = demoShapedId();
        cleanup.register(runId, DEMO_SOURCE, DemoScenarioController.Scenario.CENTRAL);
        return runId;
    }

    private String demoShapedId() {
        return "demo-central-" + UUID.randomUUID();
    }

    private StorageLogEvent event(String runId, String sourceId) {
        var result = mapper.createObjectNode();
        result.put("raw", "{}");
        result.put("parse_status", "SUCCESS");
        result.putObject("parsed");
        return new StorageLogEvent(runId, sourceId, UUID.randomUUID(), ParsingMode.CENTRAL, result);
    }

    private boolean isIndexed(StorageLogEvent event) throws Exception {
        return elasticsearch.exists(e -> e.index(INDEX).id(documents.documentId(event))).value();
    }
}
