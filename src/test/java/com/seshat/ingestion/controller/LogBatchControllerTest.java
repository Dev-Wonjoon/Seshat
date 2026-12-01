package com.seshat.ingestion.controller;

import com.seshat.demo.DemoRunCleanupService;
import com.seshat.ingestion.dto.LogBatchRequest;
import com.seshat.ingestion.dto.LogEventRequest;
import com.seshat.ingestion.dto.ParsingMode;
import com.seshat.ingestion.service.DeletedRunCheck;
import com.seshat.ingestion.service.KafkaLogBatchIngestionService;
import com.seshat.kafka.SeshatKafkaProperties;
import jakarta.validation.Validator;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.apache.kafka.common.serialization.StringSerializer;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.webmvc.test.autoconfigure.AutoConfigureMockMvc;
import org.springframework.http.MediaType;
import org.springframework.kafka.KafkaException;
import org.springframework.kafka.core.DefaultKafkaProducerFactory;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.test.EmbeddedKafkaBroker;
import org.springframework.kafka.test.context.EmbeddedKafka;
import org.springframework.test.annotation.DirtiesContext;
import org.springframework.test.web.servlet.MockMvc;
import org.springframework.test.web.servlet.ResultActions;
import org.springframework.test.web.servlet.setup.MockMvcBuilders;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.json.JsonMapper;
import tools.jackson.databind.node.ObjectNode;

import java.math.BigDecimal;
import java.math.BigInteger;
import java.time.Duration;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;

import static org.junit.jupiter.api.Assertions.*;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.post;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.*;

@SpringBootTest(properties = {
        "spring.kafka.bootstrap-servers=${spring.embedded.kafka.brokers}",
        "seshat.kafka.ingestion-topic=seshat.logs.ingest.test"
})
@AutoConfigureMockMvc
@EmbeddedKafka(
        partitions = 3,
        topics = {"seshat.logs.ingest.test"},
        brokerProperties = {
                "transaction.state.log.replication.factor=1",
                "transaction.state.log.min.isr=1",
                "offsets.topic.replication.factor=1",
                "message.max.bytes=33554432"
        }
)
@DirtiesContext
class LogBatchControllerTest {

    private static final String URL = "/api/logs/batches";
    private static final String TOPIC = "seshat.logs.ingest.test";

    @Autowired
    private MockMvc mockMvc;

    @Autowired
    private EmbeddedKafkaBroker embeddedKafka;

    @Autowired
    private DemoRunCleanupService demoRunCleanup;

    @Autowired
    private JsonMapper mapper;

    @Autowired
    private Validator validator;

    @Autowired
    private SeshatKafkaProperties kafkaProperties;

    private final String runId = "http-kafka-test-" + UUID.randomUUID();

    @Test
    void Kafka_트랜잭션_커밋이_완료되면_202와_수락_건수를_반환하고_개별_레코드로_발행한다()
            throws Exception {
        String raw = "  {\"message\":\"안녕\"}  ";

        postBatch(request(
                event(1, raw),
                event(2, "{\"message\":")
        ))
                .andExpect(status().isAccepted())
                .andExpect(jsonPath("$.accepted_count").value(2))
                .andExpect(jsonPath("$.inserted_count").doesNotExist())
                .andExpect(jsonPath("$.duplicate_count").doesNotExist());

        var records = consumeCommittedForRun(runId, 2);
        assertEquals(2, records.size());

        var byEventId = indexByEventId(records);
        var first = byEventId.get(new UUID(0, 1).toString());
        var second = byEventId.get(new UUID(0, 2).toString());

        assertNotNull(first);
        assertNotNull(second);
        assertEquals(1, first.path("schema_version").intValue());
        assertEquals(runId, first.path("run_id").stringValue());
        assertEquals("source-01", first.path("source_id").stringValue());
        assertEquals("CENTRAL", first.path("mode").stringValue());
        assertEquals(raw, first.path("raw").stringValue());
        assertTrue(first.path("received_at_ms").longValue() > 0);

        // 원문의 문법 오류도 중앙 모드에서는 정상 수신한다.
        assertEquals("{\"message\":", second.path("raw").stringValue());
        assertFalse(second.has("parsed"));

        for (var record : records) {
            JsonNode value = mapper.readTree(record.value());
            String expectedKey = runId + ":source-01:" + value.path("event_id").stringValue();
            assertEquals(expectedKey, record.key());
        }
    }

    @Test
    void 동일_요청의_재전송은_202를_반환하고_같은_이벤트_ID와_파티션_키를_유지한다()
            throws Exception {
        var body = request(event(1, "{}"));

        postBatch(body)
                .andExpect(status().isAccepted())
                .andExpect(jsonPath("$.accepted_count").value(1));

        postBatch(body)
                .andExpect(status().isAccepted())
                .andExpect(jsonPath("$.accepted_count").value(1));

        var records = consumeCommittedForRun(runId, 2);
        assertEquals(2, records.size());
        assertEquals(records.get(0).key(), records.get(1).key());
        assertEquals(records.get(0).partition(), records.get(1).partition());
        assertEquals(
                new UUID(0, 1).toString(),
                mapper.readTree(records.get(0).value()).path("event_id").stringValue()
        );
        assertEquals(
                new UUID(0, 1).toString(),
                mapper.readTree(records.get(1).value()).path("event_id").stringValue()
        );
    }

    @Test
    void HTTP_JSON_자체가_잘못되면_400을_반환한다() throws Exception {
        mockMvc.perform(post(URL)
                        .contentType(MediaType.APPLICATION_JSON)
                        .content("{"))
                .andExpect(status().isBadRequest())
                .andExpect(jsonPath("$.code").value("INVALID_REQUEST"));
    }

    @Test
    void 잘못된_요청_필드는_400을_반환하고_Kafka에_발행하지_않는다()
            throws Exception {
        var missingRaw = event(1, "{}");
        missingRaw.remove("raw");

        var inconsistent = event(1, "{}");
        inconsistent.put("parse_status", "SUCCESS");

        var invalidBodies = List.of(
                request(),                 // 빈 배치
                request(missingRaw),       // raw 누락
                request(inconsistent)      // CENTRAL에 파싱 상태 존재
        );

        for (var body : invalidBodies) {
            postBatch(body)
                    .andExpect(status().isBadRequest())
                    .andExpect(jsonPath("$.code").value("INVALID_REQUEST"));
        }

        assertTrue(consumeCommittedForRun(runId, 0).isEmpty());
    }

    @Test
    void 삭제된_시연_실행은_410을_반환하고_Kafka에_발행하지_않는다()
            throws Exception {
        demoRunCleanup.markDeletedInCache(runId, "source-01");

        postBatch(request(event(1, "{}")))
                .andExpect(status().isGone());

        assertTrue(consumeCommittedForRun(runId, 0).isEmpty());
    }

    @Test
    void 에이전트의_숫자와_오류와_형식이_Kafka_레코드에서도_보존된다()
            throws Exception {
        BigInteger integer = new BigInteger(
                "123456789012345678901234567890"
        );
        BigDecimal decimal = new BigDecimal(
                "0.12345678901234567890123456789"
        );

        var parsed = mapper.createObjectNode();
        parsed.put("integer", integer);
        parsed.put("decimal", decimal);

        var success = event(1, mapper.writeValueAsString(parsed));
        success.put("parse_status", "SUCCESS");
        success.set("parsed", parsed);
        success.put("log_format", "NGINX");

        var failure = event(2, "{\"message\":");
        failure.put("parse_status", "FAILED");
        failure.putObject("parse_error")
                .put("code", "INVALID_JSON")
                .put("message", "Invalid JSON syntax.");

        var body = request(success, failure);
        body.put("mode", "AGENT");

        postBatch(body)
                .andExpect(status().isAccepted())
                .andExpect(jsonPath("$.accepted_count").value(2));

        var byEventId = indexByEventId(consumeCommittedForRun(runId, 2));
        var storedSuccess = byEventId.get(new UUID(0, 1).toString());
        var storedFailure = byEventId.get(new UUID(0, 2).toString());

        assertNotNull(storedSuccess);
        assertNotNull(storedFailure);

        assertEquals(
                integer,
                storedSuccess.at("/parsed/integer")
                        .decimalValue().toBigIntegerExact()
        );
        assertEquals(
                0,
                decimal.compareTo(
                        storedSuccess.at("/parsed/decimal").decimalValue()
                )
        );
        assertEquals("NGINX", storedSuccess.path("log_format").stringValue());

        assertEquals(
                "INVALID_JSON",
                storedFailure.at("/parse_error/code").stringValue()
        );
        assertFalse(storedFailure.has("parsed"));
    }

    @Test
    void 배치_중간에_Kafka_발행이_실패하면_트랜잭션을_중단하고_503을_반환하며_부분_배치가_보이지_않는다()
            throws Exception {
        Map<String, Object> producerProps = new HashMap<>();
        producerProps.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, embeddedKafka.getBrokersAsString());
        producerProps.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class);
        producerProps.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, StringSerializer.class);
        producerProps.put(ProducerConfig.ACKS_CONFIG, "all");
        producerProps.put(ProducerConfig.ENABLE_IDEMPOTENCE_CONFIG, true);
        // 첫 이벤트는 통과하고 두 번째 대형 이벤트에서만 발행 실패가 나도록 크기 상한을 낮춘다.
        producerProps.put(ProducerConfig.MAX_REQUEST_SIZE_CONFIG, 4096);

        var producerFactory = new DefaultKafkaProducerFactory<String, String>(producerProps);
        producerFactory.setTransactionIdPrefix("seshat-abort-test-");
        try {
            var template = new KafkaTemplate<>(producerFactory);
            DeletedRunCheck neverDeleted = (r, s) -> false;
            var failingService = new KafkaLogBatchIngestionService(
                    template, kafkaProperties, neverDeleted, mapper, validator
            );

            MockMvc isolatedMvc = MockMvcBuilders
                    .standaloneSetup(new LogBatchController(failingService))
                    .setControllerAdvice(new LogBatchExceptionHandler())
                    .build();

            String oversizedRaw = "{\"data\":\"" + "x".repeat(6000) + "\"}";
            var batch = new LogBatchRequest(
                    runId,
                    "source-01",
                    ParsingMode.CENTRAL,
                    List.of(
                            new LogEventRequest(new UUID(0, 1), "{\"ok\":true}", null, null, null),
                            new LogEventRequest(new UUID(0, 2), oversizedRaw, null, null, null)
                    )
            );

            // 서비스 직접 호출 시 KafkaException 발생 확인
            assertThrows(KafkaException.class, () -> failingService.ingest(batch));

            // 컨트롤러 경로에서는 503 STORAGE_UNAVAILABLE 반환 확인
            isolatedMvc.perform(post(URL)
                            .contentType(MediaType.APPLICATION_JSON)
                            .content(mapper.writeValueAsBytes(batch)))
                    .andExpect(status().isServiceUnavailable())
                    .andExpect(jsonPath("$.code").value("STORAGE_UNAVAILABLE"));

            // read_committed 소비자에게는 첫 이벤트조차 보이지 않아야 한다.
            assertTrue(consumeCommittedForRun(runId, 0).isEmpty());
        } finally {
            producerFactory.destroy();
        }
    }

    private ObjectNode event(long sequence, String raw) {
        var event = mapper.createObjectNode();
        event.put("event_id", new UUID(0, sequence).toString());
        event.put("raw", raw);
        return event;
    }

    private ObjectNode request(ObjectNode... events) {
        var body = mapper.createObjectNode();
        body.put("run_id", runId);
        body.put("source_id", "source-01");
        body.put("mode", "CENTRAL");

        var array = body.putArray("events");
        for (var event : events) {
            array.add(event);
        }
        return body;
    }

    private ResultActions postBatch(JsonNode body) throws Exception {
        return mockMvc.perform(post(URL)
                .contentType(MediaType.APPLICATION_JSON)
                .content(mapper.writeValueAsBytes(body)));
    }

    private Map<String, JsonNode> indexByEventId(List<ConsumerRecord<String, String>> records) {
        Map<String, JsonNode> map = new HashMap<>();
        for (var record : records) {
            JsonNode node = mapper.readTree(record.value());
            map.put(node.path("event_id").stringValue(), node);
        }
        return map;
    }

    private List<ConsumerRecord<String, String>> consumeCommittedForRun(
            String targetRunId,
            int expectedMinimum
    ) {
        Map<String, Object> props = new HashMap<>();
        props.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, embeddedKafka.getBrokersAsString());
        props.put(ConsumerConfig.GROUP_ID_CONFIG, "verify-" + UUID.randomUUID());
        props.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest");
        props.put(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, false);
        props.put(ConsumerConfig.ISOLATION_LEVEL_CONFIG, "read_committed");
        props.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class);
        props.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class);

        List<ConsumerRecord<String, String>> matched = new ArrayList<>();
        try (var consumer = new KafkaConsumer<String, String>(props)) {
            consumer.subscribe(List.of(TOPIC));
            long deadline = System.nanoTime() + Duration.ofSeconds(expectedMinimum == 0 ? 2 : 10).toNanos();
            while (System.nanoTime() < deadline) {
                var polled = consumer.poll(Duration.ofMillis(200));
                for (var record : polled) {
                    if (record.key() != null && record.key().startsWith(targetRunId + ":")) {
                        matched.add(record);
                    }
                }
                if (expectedMinimum > 0 && matched.size() >= expectedMinimum) {
                    break;
                }
            }
        }
        return matched;
    }
}
