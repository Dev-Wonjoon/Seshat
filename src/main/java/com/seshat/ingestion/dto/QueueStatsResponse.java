package com.seshat.ingestion.dto;

import com.fasterxml.jackson.annotation.JsonProperty;

/**
 * 중앙 프로세스 메모리 관측 기반의 실시간 파이프라인 통계.
 * 프로세스 재시작 시 초기화되므로 영속 완료 증거나 최종 유실 판정의 유일한 근거로 사용하지 않는다.
 */
public record QueueStatsResponse(
        @JsonProperty("run_id")
        String runId,

        @JsonProperty("accepted_count")
        long acceptedCount,

        @JsonProperty("stored_count")
        long storedCount,

        @JsonProperty("duplicate_count")
        long duplicateCount,

        @JsonProperty("failed_topic_count")
        long failedTopicCount,

        @JsonProperty("in_flight_count")
        long inFlightCount,

        @JsonProperty("unaccounted_count")
        long unaccountedCount
) {
}
