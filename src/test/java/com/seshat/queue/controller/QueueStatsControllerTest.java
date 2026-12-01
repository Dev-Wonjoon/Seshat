package com.seshat.queue.controller;

import com.seshat.queue.QueueStatsService;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.webmvc.test.autoconfigure.AutoConfigureMockMvc;
import org.springframework.test.context.bean.override.mockito.MockitoSpyBean;
import org.springframework.test.web.servlet.MockMvc;

import java.util.List;
import java.util.UUID;

import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.Mockito.doThrow;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.get;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.*;

@SpringBootTest
@AutoConfigureMockMvc
class QueueStatsControllerTest {

    private static final String URL = "/api/queue/stats";

    @Autowired
    private MockMvc mockMvc;

    @MockitoSpyBean
    private QueueStatsService stats;

    private final String runId = "stats-test-" + UUID.randomUUID();
    private final String otherRunId = runId + "-other";

    @AfterEach
    void cleanUp() {
        stats.clearAll();
    }

    @Test
    void 실행별_실시간_파이프라인_집계를_반환한다() throws Exception {
        long now = System.currentTimeMillis();
        stats.recordAccepted(runId, 6, now);
        stats.recordStoredUnique(runId, 2);
        stats.recordDuplicates(runId, 1);
        stats.recordFailedTopic(runId, 1);
        stats.recordInFlightDelta(runId, 1);

        stats.recordAccepted(otherRunId, 3, now);

        mockMvc.perform(get(URL).param("run_id", runId))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.run_id").value(runId))
                .andExpect(jsonPath("$.accepted_count").value(6))
                .andExpect(jsonPath("$.stored_count").value(2))
                .andExpect(jsonPath("$.duplicate_count").value(1))
                .andExpect(jsonPath("$.failed_topic_count").value(1))
                .andExpect(jsonPath("$.in_flight_count").value(1))
                .andExpect(jsonPath("$.unaccounted_count").value(2));
    }

    @Test
    void 일치하는_이벤트가_없으면_모든_건수가_0이다() throws Exception {
        stats.recordAccepted(otherRunId, 2, System.currentTimeMillis());

        mockMvc.perform(get(URL).param("run_id", runId))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.run_id").value(runId))
                .andExpect(jsonPath("$.accepted_count").value(0))
                .andExpect(jsonPath("$.stored_count").value(0))
                .andExpect(jsonPath("$.duplicate_count").value(0))
                .andExpect(jsonPath("$.failed_topic_count").value(0))
                .andExpect(jsonPath("$.in_flight_count").value(0))
                .andExpect(jsonPath("$.unaccounted_count").value(0));
    }

    @Test
    void 실행_ID가_없거나_공백이면_400을_반환한다() throws Exception {
        var requests = List.of(
                get(URL),
                get(URL).param("run_id", ""),
                get(URL).param("run_id", "   ")
        );

        for (var request : requests) {
            mockMvc.perform(request)
                    .andExpect(status().isBadRequest())
                    .andExpect(jsonPath("$.code").value("INVALID_REQUEST"));
        }
    }

    @Test
    void 통계_조회_실패는_503을_반환한다() throws Exception {
        doThrow(new IllegalStateException("Forced query failure."))
                .when(stats).getStats(runId);

        mockMvc.perform(get(URL).param("run_id", runId))
                .andExpect(status().isServiceUnavailable())
                .andExpect(jsonPath("$.code").value("STORAGE_UNAVAILABLE"));
    }

    @Test
    void 유입량은_완료된_5초_구간만_집계하고_빈_구간과_실시간_대기열을_표시한다()
            throws Exception {
        long interval = 5_000;
        long boundary = System.currentTimeMillis() / interval * interval;

        stats.recordAccepted(runId, 2, boundary - interval);
        stats.recordStoredUnique(runId, 1);
        stats.recordAccepted(otherRunId, 1, boundary + 60_000);
        stats.recordInFlightDelta(otherRunId, 1);
        stats.recordRetryingDelta(1);

        var response = stats.getTraffic();
        assertEquals(180, response.counts().size());
        assertEquals(interval, response.bucketMs());
        assertEquals(900_000, response.windowEndMs() - response.windowStartMs());
        int index = (int) ((boundary - interval - response.windowStartMs()) / interval);
        assertEquals(2L, response.counts().get(index));
        assertEquals(2L, response.counts().stream().mapToLong(Long::longValue).sum());

        mockMvc.perform(get("/api/queue/traffic"))
                .andExpect(status().isOk())
                .andExpect(header().string("Cache-Control", "no-store"))
                .andExpect(jsonPath("$.queued_count").value(1))
                .andExpect(jsonPath("$.processing_count").value(1))
                .andExpect(jsonPath("$.retry_wait_count").value(1));
    }
}
