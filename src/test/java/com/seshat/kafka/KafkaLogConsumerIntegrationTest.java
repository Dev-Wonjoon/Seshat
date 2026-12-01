package com.seshat.kafka;

import com.seshat.ingestion.dto.LogBatchRequest;
import com.seshat.ingestion.dto.LogEventRequest;
import com.seshat.ingestion.dto.ParseError;
import com.seshat.ingestion.dto.ParseStatus;
import com.seshat.ingestion.dto.ParsingMode;
import com.seshat.ingestion.service.DeletedRunCheck;
import com.seshat.ingestion.service.KafkaLogBatchIngestionService;
import com.seshat.processing.JavaLogProcessor;
import com.seshat.queue.QueueWorkBarrier;
import com.seshat.storage.elasticsearch.ElasticsearchBulkWriter;
import com.seshat.storage.elasticsearch.ElasticsearchDocumentFactory;
import com.seshat.storage.elasticsearch.StorageLogEvent;
import com.seshat.storage.elasticsearch.StorageWriteResult;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.kafka.KafkaException;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.test.EmbeddedKafkaBroker;
import org.springframework.kafka.test.context.EmbeddedKafka;
import org.springframework.test.annotation.DirtiesContext;
import org.springframework.test.context.bean.override.mockito.MockitoBean;
import tools.jackson.databind.json.JsonMapper;
import tools.jackson.databind.node.ObjectNode;

import java.io.IOException;
import java.math.BigDecimal;
import java.math.BigInteger;
import java.net.ConnectException;
import java.time.Duration;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.BooleanSupplier;

import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyList;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

@SpringBootTest(properties = {
        "spring.kafka.bootstrap-servers=${spring.embedded.kafka.brokers}",
        "seshat.kafka.ingestion-topic=seshat.logs.ingest.consumer-test",
        "seshat.kafka.failure-topic=seshat.logs.failed.consumer-test",
        "seshat.kafka.consumer-enabled=false",
        "seshat.kafka.outage-retry-delay-ms=100"
})
@EmbeddedKafka(
        partitions = 3,
        topics = {"seshat.logs.ingest.consumer-test", "seshat.logs.failed.consumer-test"},
        brokerProperties = {
                "transaction.state.log.replication.factor=1",
                "transaction.state.log.min.isr=1",
                "offsets.topic.replication.factor=1",
                "message.max.bytes=33554432"
        }
)
@DirtiesContext
class KafkaLogConsumerIntegrationTest {

    private static final String INGEST_TOPIC = "seshat.logs.ingest.consumer-test";
    private static final String FAILURE_TOPIC = "seshat.logs.failed.consumer-test";

    @Autowired
    private EmbeddedKafkaBroker embeddedKafka;

    @Autowired
    private KafkaLogBatchIngestionService ingestionService;

    @Autowired
    private KafkaFailurePublisher failurePublisher;

    @Autowired
    private FailureTopicReplayService replayService;

    @Autowired
    private KafkaTemplate<String, String> kafkaTemplate;

    @Autowired
    private ElasticsearchDocumentFactory documentFactory;

    @Autowired
    private ElasticsearchFailureClassifier classifier;

    @Autowired
    private JavaLogProcessor logProcessor;

    @Autowired
    private QueueWorkBarrier workBarrier;

    @Autowired
    private SeshatKafkaProperties properties;

    @Autowired
    private JsonMapper mapper;

    @MockitoBean
    private ElasticsearchBulkWriter bulkWriter;

    private final Map<String, ObjectNode> fakeEsStore = new ConcurrentHashMap<>();
    private final Set<String> rejectedDocIds = ConcurrentHashMap.newKeySet();
    private final AtomicBoolean esOutage = new AtomicBoolean(false);
    private final Set<String> deletedRuns = ConcurrentHashMap.newKeySet();

    @BeforeEach
    void setUpFakeEs() throws Exception {
        fakeEsStore.clear();
        rejectedDocIds.clear();
        esOutage.set(false);
        deletedRuns.clear();

        when(bulkWriter.isHealthy()).thenAnswer(invocation -> !esOutage.get());

        when(bulkWriter.create(anyList())).thenAnswer(invocation -> {
            if (esOutage.get()) {
                throw new ConnectException("Simulated Elasticsearch outage");
            }
            @SuppressWarnings("unchecked")
            List<StorageLogEvent> batch = invocation.getArgument(0);
            List<StorageWriteResult> results = new ArrayList<>(batch.size());
            for (var event : batch) {
                String docId = documentFactory.documentId(event);
                if (rejectedDocIds.contains(docId)) {
                    results.add(new StorageWriteResult(
                            docId, false, 400, "strict_dynamic_mapping_exception", "Simulated document error"
                    ));
                    continue;
                }
                ObjectNode doc = documentFactory.document(event);
                ObjectNode previous = fakeEsStore.putIfAbsent(docId, doc);
                if (previous != null) {
                    results.add(new StorageWriteResult(
                            docId, false, 409, "version_conflict_engine_exception", "document already exists"
                    ));
                } else {
                    results.add(new StorageWriteResult(docId, true, 201, null, null));
                }
            }
            return results;
        });

        when(bulkWriter.fetchDocuments(anyList())).thenAnswer(invocation -> {
            if (esOutage.get()) {
                throw new ConnectException("Simulated Elasticsearch outage during mget");
            }
            @SuppressWarnings("unchecked")
            List<String> ids = invocation.getArgument(0);
            Map<String, ObjectNode> found = new HashMap<>();
            for (String id : ids) {
                ObjectNode existing = fakeEsStore.get(id);
                if (existing != null) {
                    found.put(id, existing.deepCopy());
                }
            }
            return found;
        });
    }

    @Test
    void 정상_배치를_소비하여_중앙_에이전트_파싱과_파싱실패_계약을_유지하고_계측한다() throws Exception {
        String runId = "consumer-normal-" + UUID.randomUUID();
        var registry = new SimpleMeterRegistry();
        var metrics = new PipelineStageMetrics(registry);
        var worker = newWorker(runId, metrics);

        BigInteger bigInt = new BigInteger("123456789012345678901234567890");
        BigDecimal bigDec = new BigDecimal("0.12345678901234567890123456789");
        ObjectNode parsed = mapper.createObjectNode();
        parsed.put("integer", bigInt);
        parsed.put("decimal", bigDec);

        var centralOk = new LogEventRequest(new UUID(0, 1), "{\"msg\":\"hello\"}", null, null, null);
        var centralBad = new LogEventRequest(new UUID(0, 2), "{\"broken\":", null, null, null);
        var agentOk = new LogEventRequest(new UUID(0, 3), mapper.writeValueAsString(parsed), ParseStatus.SUCCESS, parsed, null);
        var agentBad = new LogEventRequest(new UUID(0, 4), "{\"bad\":", ParseStatus.FAILED, null,
                new ParseError("INVALID_JSON", "Invalid JSON syntax."));

        ingestionService.ingest(new LogBatchRequest(runId, "src-1", ParsingMode.CENTRAL, List.of(centralOk, centralBad)));
        ingestionService.ingest(new LogBatchRequest(runId, "src-1", ParsingMode.AGENT, List.of(agentOk, agentBad)));

        worker.start();
        try {
            awaitCondition(() -> countStoredForRun(runId) == 4, "4개 이벤트 ES 저장 완료");

            var doc1 = storedDoc(runId, "src-1", centralOk.eventId());
            var doc2 = storedDoc(runId, "src-1", centralBad.eventId());
            var doc3 = storedDoc(runId, "src-1", agentOk.eventId());
            var doc4 = storedDoc(runId, "src-1", agentBad.eventId());

            assertEquals("SUCCESS", doc1.path("parse_status").stringValue());
            assertEquals("hello", doc1.at("/parsed/msg").stringValue());

            // 파싱 실패도 실패 토픽이 아니라 정상 ES 문서로 저장된다.
            assertEquals("FAILED", doc2.path("parse_status").stringValue());
            assertEquals("{\"broken\":", doc2.path("raw").stringValue());

            assertEquals(bigInt, doc3.at("/parsed/integer").decimalValue().toBigIntegerExact());
            assertEquals(0, bigDec.compareTo(doc3.at("/parsed/decimal").decimalValue()));

            assertEquals("FAILED", doc4.path("parse_status").stringValue());
            assertEquals("INVALID_JSON", doc4.at("/parse_error/code").stringValue());

            assertTrue(consumeFailuresForRun(runId, 0).isEmpty());
            assertTrue(registry.get("seshat.pipeline.consumer.events.stored_unique").counter().count() >= 4.0);
            assertTrue(registry.get("seshat.pipeline.consumer.parse").timer().count() >= 1L);
            assertTrue(registry.get("seshat.pipeline.consumer.es_bulk").timer().count() >= 1L);
        } finally {
            worker.stop();
        }
    }

    @Test
    void 동일_재전송은_멱등_처리하고_동일_ID_다른_내용은_덮어쓰지_않고_실패_토픽에_격리한다() throws Exception {
        String runId = "consumer-conflict-" + UUID.randomUUID();
        var registry = new SimpleMeterRegistry();
        var metrics = new PipelineStageMetrics(registry);
        var worker = newWorker(runId, metrics);

        UUID eventId = new UUID(0, 10);
        var original = new LogEventRequest(eventId, "{\"value\":1}", null, null, null);
        var conflicting = new LogEventRequest(eventId, "{\"value\":2}", null, null, null);

        ingestionService.ingest(new LogBatchRequest(runId, "src-1", ParsingMode.CENTRAL, List.of(original)));

        worker.start();
        try {
            awaitCondition(() -> countStoredForRun(runId) == 1, "최초 문서 ES 저장");

            // 1) 동일 내용 재전송 -> 409 후 _mget 일치 -> 멱등 성공, 실패 토픽 0건
            ingestionService.ingest(new LogBatchRequest(runId, "src-1", ParsingMode.CENTRAL, List.of(original)));
            awaitCondition(() -> registry.get("seshat.pipeline.consumer.events.duplicates_deduped").counter().count() >= 1.0,
                    "동일 중복 멱등 확인");
            assertEquals("{\"value\":1}", storedDoc(runId, "src-1", eventId).path("raw").stringValue());
            assertTrue(consumeFailuresForRun(runId, 0).isEmpty());

            // 2) 동일 ID에 다른 내용 전송 -> 기존 문서 덮어쓰지 않고 즉시 실패 토픽 격리
            ingestionService.ingest(new LogBatchRequest(runId, "src-1", ParsingMode.CENTRAL, List.of(conflicting)));
            var failures = consumeFailuresForRun(runId, 1);

            assertEquals(1, failures.size());
            assertEquals("EVENT_ID_CONFLICT", failures.getFirst().reasonCode());
            assertEquals(1, failures.getFirst().attemptCount());
            assertEquals(eventId, failures.getFirst().eventId());
            assertEquals(1L, countStoredForRun(runId));
            // 기존 ES 문서는 덮어쓰여지지 않았어야 한다.
            assertEquals("{\"value\":1}", storedDoc(runId, "src-1", eventId).path("raw").stringValue());
        } finally {
            worker.stop();
        }
    }

    @Test
    void ES_전체_장애시_소비를_일시_중지하고_재시도_예산을_차감하지_않으며_복구후_재개한다() throws Exception {
        String runId = "consumer-outage-" + UUID.randomUUID();
        var registry = new SimpleMeterRegistry();
        var metrics = new PipelineStageMetrics(registry);
        var worker = newWorker(runId, metrics);

        esOutage.set(true);
        ingestionService.ingest(new LogBatchRequest(
                runId, "src-1", ParsingMode.CENTRAL,
                List.of(
                        new LogEventRequest(new UUID(0, 21), "{\"seq\":1}", null, null, null),
                        new LogEventRequest(new UUID(0, 22), "{\"seq\":2}", null, null, null)
                )
        ));

        worker.start();
        try {
            awaitCondition(() -> registry.get("seshat.pipeline.consumer.outage.pauses").counter().count() >= 1.0,
                    "ES 전체 장애 감지 및 pause 진입");

            // 장애 대기 중에는 개별 재시도 횟수가 소진되지 않고 실패 토픽에도 보관되지 않는다.
            assertEquals(0.0, registry.get("seshat.pipeline.consumer.retry.attempts").counter().count());
            assertEquals(0L, countStoredForRun(runId));
            assertTrue(consumeFailuresForRun(runId, 0).isEmpty());

            // ES 복구 -> 자동으로 소비를 재개해 모든 문서를 저장한다.
            esOutage.set(false);
            awaitCondition(() -> countStoredForRun(runId) == 2, "ES 복구 후 저장 완료");
            assertEquals(0.0, registry.get("seshat.pipeline.consumer.retry.attempts").counter().count());
            assertTrue(consumeFailuresForRun(runId, 0).isEmpty());
        } finally {
            worker.stop();
        }
    }

    @Test
    void 개별_실패는_총_4회_1초_2초_4초_간격으로_재시도후_실패토픽에_보관하고_선택_재처리한다() throws Exception {
        String runId = "consumer-retry-replay-" + UUID.randomUUID();
        var registry = new SimpleMeterRegistry();
        var metrics = new PipelineStageMetrics(registry);
        var processor = newProcessor(metrics, failurePublisher);

        UUID goodId = new UUID(0, 31);
        UUID badId = new UUID(0, 32);
        String badDocId = documentFactory.documentId(runId, "src-1", badId);
        rejectedDocIds.add(badDocId);

        var goodRecord = buildConsumerRecord(0, 0, runId, "src-1",
                new LogEventRequest(goodId, "{\"ok\":true}", null, null, null));
        var badRecord = buildConsumerRecord(0, 1, runId, "src-1",
                new LogEventRequest(badId, "{\"bad_mapping\":true}", null, null, null));

        List<Long> recordedDelays = new ArrayList<>();
        var outcome = processor.processBatch(List.of(goodRecord, badRecord), recordedDelays::add);

        assertFalse(outcome.storageOutage());
        assertNull(outcome.failureTopicError());
        assertFalse(outcome.hasUnresolvedRecords());
        assertEquals(2L, outcome.commits().get(new TopicPartition(INGEST_TOPIC, 0)).offset());

        // 최초 시도 + 3회 재시도(1s, 2s, 4s) = 총 4회 시도 확인
        assertEquals(List.of(1_000L, 2_000L, 4_000L), recordedDelays);
        assertEquals(1L, countStoredForRun(runId));
        assertNotNull(storedDoc(runId, "src-1", goodId));
        assertNull(storedDoc(runId, "src-1", badId));

        var failures = consumeFailuresForRun(runId, 1);
        assertEquals(1, failures.size());
        assertEquals(badId, failures.getFirst().eventId());
        assertEquals("ES_DOCUMENT_REJECTED", failures.getFirst().reasonCode());
        assertEquals(4, failures.getFirst().attemptCount());

        // 원인 해결 후 선택적 재처리 실행 (자동 순환 없음)
        rejectedDocIds.remove(badDocId);
        var report = replayService.replayMatching(record ->
                runId.equals(record.runId()) && badId.equals(record.eventId()));
        assertEquals(1, report.matchedCount());
        assertEquals(1, report.replayedCount());
        assertEquals(List.of(badId), report.replayedEventIds());

        // 재투입된 메시지가 소비자에서 정상 ES 저장되는지 확인
        var worker = newWorker(runId + "-replay", PipelineStageMetrics.noop());
        worker.start();
        try {
            awaitCondition(() -> storedDoc(runId, "src-1", badId) != null, "선택 재처리 문서 ES 저장");
            assertEquals("{\"bad_mapping\":true}", storedDoc(runId, "src-1", badId).path("raw").stringValue());
        } finally {
            worker.stop();
        }
    }

    @Test
    void 실패_토픽_발행이_실패하면_원본_오프셋을_진행하지_않고_미확정_이벤트를_건너뛰지_않는다() throws Exception {
        String runId = "consumer-dlq-fail-" + UUID.randomUUID();
        KafkaFailurePublisher brokenFailurePublisher = mock(KafkaFailurePublisher.class);
        doThrow(new KafkaException("Failure topic broker unavailable"))
                .when(brokenFailurePublisher).publishAll(any());

        var processor = newProcessor(PipelineStageMetrics.noop(), brokenFailurePublisher);

        UUID id0 = new UUID(0, 40);
        UUID id1 = new UUID(0, 41);
        UUID id2 = new UUID(0, 42);
        rejectedDocIds.add(documentFactory.documentId(runId, "src-1", id1));

        var r0 = buildConsumerRecord(0, 10, runId, "src-1", new LogEventRequest(id0, "{\"seq\":0}", null, null, null));
        var r1 = buildConsumerRecord(0, 11, runId, "src-1", new LogEventRequest(id1, "{\"seq\":1}", null, null, null));
        var r2 = buildConsumerRecord(0, 12, runId, "src-1", new LogEventRequest(id2, "{\"seq\":2}", null, null, null));

        var outcome = processor.processBatch(List.of(r0, r1, r2), delay -> {});

        assertNotNull(outcome.failureTopicError());
        assertTrue(outcome.hasUnresolvedRecords());

        TopicPartition tp0 = new TopicPartition(INGEST_TOPIC, 0);
        // offset 10은 완료되어 다음 커밋 오프셋은 11이지만, 미확정 offset 11을 건너뛰어 13을 커밋하지 않는다.
        assertEquals(11L, outcome.commits().get(tp0).offset());
        assertEquals(11L, outcome.rewindOffsets().get(tp0));
    }

    @Test
    void 삭제된_시연_실행의_지연_메시지는_ES_문서를_재생성하지_않는다() throws Exception {
        String runId = "consumer-deleted-run-" + UUID.randomUUID();
        deletedRuns.add(runId + ":src-1");

        var registry = new SimpleMeterRegistry();
        var metrics = new PipelineStageMetrics(registry);
        var processor = newProcessor(metrics, failurePublisher);

        var delayed = buildConsumerRecord(0, 5, runId, "src-1",
                new LogEventRequest(new UUID(0, 50), "{\"delayed\":true}", null, null, null));

        var outcome = processor.processBatch(List.of(delayed), delay -> {});

        assertFalse(outcome.hasUnresolvedRecords());
        assertEquals(6L, outcome.commits().get(new TopicPartition(INGEST_TOPIC, 0)).offset());
        assertEquals(0L, countStoredForRun(runId));
        assertEquals(1.0, registry.get("seshat.pipeline.consumer.events.deleted_run_skipped").counter().count());
    }

    @Test
    void 같은_poll_배치내_중복과_충돌_및_256KiB_이벤트를_처리한다() throws Exception {
        String runId = "consumer-same-poll-256k-" + UUID.randomUUID();
        var registry = new SimpleMeterRegistry();
        var metrics = new PipelineStageMetrics(registry);
        var processor = newProcessor(metrics, failurePublisher);

        UUID dupId = new UUID(0, 60);
        var r0 = buildConsumerRecord(0, 0, runId, "src-1",
                new LogEventRequest(dupId, "{\"v\":1}", null, null, null));
        var r1Same = buildConsumerRecord(0, 1, runId, "src-1",
                new LogEventRequest(dupId, "{\"v\":1}", null, null, null));
        var r2Conflict = buildConsumerRecord(0, 2, runId, "src-1",
                new LogEventRequest(dupId, "{\"v\":2}", null, null, null));

        var outcome = processor.processBatch(List.of(r0, r1Same, r2Conflict), delay -> {});
        assertFalse(outcome.hasUnresolvedRecords());
        assertEquals(3L, outcome.commits().get(new TopicPartition(INGEST_TOPIC, 0)).offset());
        assertEquals("{\"v\":1}", storedDoc(runId, "src-1", dupId).path("raw").stringValue());

        var failures = consumeFailuresForRun(runId, 1);
        assertEquals(1, failures.size());
        assertEquals("EVENT_ID_CONFLICT", failures.getFirst().reasonCode());

        // 256 KiB 대용량 로그가 CENTRAL/AGENT 양 모드에서 Kafka -> 소비자 -> ES까지 통과하는지 확인
        String pad = "a".repeat(256 * 1024 - 20);
        String largeRaw = "{\"msg\":\"" + pad + "\"}";
        UUID centralLargeId = new UUID(0, 61);
        UUID agentLargeId = new UUID(0, 62);
        var agentParsed = mapper.readTree(largeRaw);

        ingestionService.ingest(new LogBatchRequest(runId, "src-large", ParsingMode.CENTRAL,
                List.of(new LogEventRequest(centralLargeId, largeRaw, null, null, null))));
        ingestionService.ingest(new LogBatchRequest(runId, "src-large", ParsingMode.AGENT,
                List.of(new LogEventRequest(agentLargeId, largeRaw, ParseStatus.SUCCESS, agentParsed, null))));

        var worker = newWorker(runId + "-256k", PipelineStageMetrics.noop());
        worker.start();
        try {
            awaitCondition(() ->
                            storedDoc(runId, "src-large", centralLargeId) != null
                                    && storedDoc(runId, "src-large", agentLargeId) != null,
                    "256 KiB CENTRAL/AGENT 이벤트 ES 저장");
            assertEquals(largeRaw, storedDoc(runId, "src-large", centralLargeId).path("raw").stringValue());
            assertEquals(largeRaw, storedDoc(runId, "src-large", agentLargeId).path("raw").stringValue());
        } finally {
            worker.stop();
        }
    }

    private KafkaLogRecordProcessor newProcessor(
            PipelineStageMetrics metrics,
            KafkaFailurePublisher publisher
    ) {
        DeletedRunCheck check = (r, s) -> deletedRuns.contains(r + ":" + s);
        return new KafkaLogRecordProcessor(
                mapper,
                logProcessor,
                check,
                documentFactory,
                bulkWriter,
                classifier,
                publisher,
                properties,
                metrics
        );
    }

    private KafkaLogConsumerWorker newWorker(String groupSuffix, PipelineStageMetrics metrics) {
        var testProps = new SeshatKafkaProperties();
        testProps.setIngestionTopic(INGEST_TOPIC);
        testProps.setFailureTopic(FAILURE_TOPIC);
        testProps.setConsumerGroupId("test-group-" + groupSuffix);
        testProps.setConsumerConcurrency(1);
        testProps.setPollTimeoutMs(100);
        testProps.setOutageRetryDelayMs(100);
        testProps.setRetryDelaysMs(List.of(10L, 20L, 40L));

        DeletedRunCheck check = (r, s) -> deletedRuns.contains(r + ":" + s);
        var processor = new KafkaLogRecordProcessor(
                mapper,
                logProcessor,
                check,
                documentFactory,
                bulkWriter,
                classifier,
                failurePublisher,
                testProps,
                metrics
        );
        return new KafkaLogConsumerWorker(
                embeddedKafka.getBrokersAsString(),
                testProps,
                processor,
                bulkWriter,
                workBarrier,
                metrics
        );
    }

    private ConsumerRecord<String, String> buildConsumerRecord(
            int partition,
            long offset,
            String runId,
            String sourceId,
            LogEventRequest event
    ) {
        var envelope = KafkaLogEventEnvelope.from(
                runId,
                sourceId,
                ParsingMode.CENTRAL,
                System.currentTimeMillis(),
                event
        );
        return new ConsumerRecord<>(
                INGEST_TOPIC,
                partition,
                offset,
                envelope.partitionKey(),
                mapper.writeValueAsString(envelope)
        );
    }

    private long countStoredForRun(String runId) {
        return fakeEsStore.values().stream()
                .filter(doc -> runId.equals(doc.path("run_id").stringValue()))
                .count();
    }

    private ObjectNode storedDoc(String runId, String sourceId, UUID eventId) {
        return fakeEsStore.get(documentFactory.documentId(runId, sourceId, eventId));
    }

    private List<KafkaFailureRecord> consumeFailuresForRun(String runId, int expectedMinimum) {
        Map<String, Object> props = new HashMap<>();
        props.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, embeddedKafka.getBrokersAsString());
        props.put(ConsumerConfig.GROUP_ID_CONFIG, "verify-failures-" + UUID.randomUUID());
        props.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest");
        props.put(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, false);
        props.put(ConsumerConfig.ISOLATION_LEVEL_CONFIG, "read_committed");
        props.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class);
        props.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class);

        List<KafkaFailureRecord> matched = new ArrayList<>();
        try (var consumer = new KafkaConsumer<String, String>(props)) {
            consumer.subscribe(List.of(FAILURE_TOPIC));
            long deadline = System.nanoTime() + Duration.ofSeconds(expectedMinimum == 0 ? 2 : 10).toNanos();
            while (System.nanoTime() < deadline) {
                var polled = consumer.poll(Duration.ofMillis(150));
                for (var record : polled) {
                    var parsed = mapper.readValue(record.value(), KafkaFailureRecord.class);
                    if (runId.equals(parsed.runId())) {
                        matched.add(parsed);
                    }
                }
                if (expectedMinimum > 0 && matched.size() >= expectedMinimum) {
                    break;
                }
            }
        }
        return matched;
    }

    private static void awaitCondition(BooleanSupplier condition, String description) throws InterruptedException {
        long deadline = System.nanoTime() + Duration.ofSeconds(15).toNanos();
        while (System.nanoTime() < deadline) {
            if (condition.getAsBoolean()) {
                return;
            }
            Thread.sleep(50);
        }
        fail("제한 시간 안에 조건이 충족되지 않았습니다: " + description);
    }
}
