package com.seshat.monitoring.controller;

import com.seshat.kafka.PipelineStageMetrics;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.webmvc.test.autoconfigure.AutoConfigureMockMvc;
import org.springframework.test.web.servlet.MockMvc;

import static org.hamcrest.Matchers.greaterThanOrEqualTo;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.get;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.*;

@SpringBootTest
@AutoConfigureMockMvc
class PipelineMetricsControllerTest {

    @Autowired
    private MockMvc mockMvc;

    @Autowired
    private PipelineStageMetrics metrics;

    @Test
    void 파이프라인_단계별_스냅샷과_JVM_누적_CPU_GC_지표를_반환한다() throws Exception {
        metrics.recordIngestionSerialize(2_500_000L);
        metrics.recordIngestionKafkaCommit(5_000_000L, 10);
        metrics.recordConsumerDeserialize(1_000_000L, 10);
        metrics.recordConsumerParse(3_000_000L);
        metrics.recordConsumerEsBulk(4_000_000L);
        metrics.recordConsumerOffsetCommit(500_000L);
        metrics.incrementStoredUnique(10);

        mockMvc.perform(get("/api/system/pipeline-metrics"))
                .andExpect(status().isOk())
                .andExpect(header().string("Cache-Control", "no-store"))
                .andExpect(jsonPath("$.sampled_at_ms").isNumber())
                .andExpect(jsonPath("$.jvm.uptime_ms").value(greaterThanOrEqualTo(0)))
                .andExpect(jsonPath("$.jvm.available_processors").value(greaterThanOrEqualTo(1)))
                .andExpect(jsonPath("$.jvm.gc_count").value(greaterThanOrEqualTo(0)))
                .andExpect(jsonPath("$.jvm.gc_time_ms").value(greaterThanOrEqualTo(0)))
                .andExpect(jsonPath("$.stages.ingestion_serialize.count").value(greaterThanOrEqualTo(1)))
                .andExpect(jsonPath("$.stages.ingestion_kafka_commit.count").value(greaterThanOrEqualTo(1)))
                .andExpect(jsonPath("$.stages.consumer_deserialize.count").value(greaterThanOrEqualTo(1)))
                .andExpect(jsonPath("$.stages.consumer_parse.count").value(greaterThanOrEqualTo(1)))
                .andExpect(jsonPath("$.stages.consumer_es_bulk.count").value(greaterThanOrEqualTo(1)))
                .andExpect(jsonPath("$.stages.consumer_offset_commit.count").value(greaterThanOrEqualTo(1)))
                .andExpect(jsonPath("$.counters.events_accepted").value(greaterThanOrEqualTo(10)))
                .andExpect(jsonPath("$.counters.events_stored_unique").value(greaterThanOrEqualTo(10)));
    }

    @Test
    void 액추에이터_메트릭_엔드포인트에_파이프라인_타이머가_노출된다() throws Exception {
        mockMvc.perform(get("/actuator/metrics/seshat.pipeline.consumer.parse"))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.name").value("seshat.pipeline.consumer.parse"));
    }
}
