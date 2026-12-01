package com.seshat.kafka;

import com.fasterxml.jackson.annotation.JsonInclude;
import com.fasterxml.jackson.annotation.JsonProperty;

import java.util.UUID;

@JsonInclude(JsonInclude.Include.NON_NULL)
public record KafkaFailureRecord(
        @JsonProperty("schema_version")
        int schemaVersion,

        @JsonProperty("failed_at_ms")
        long failedAtMs,

        @JsonProperty("reason_code")
        String reasonCode,

        @JsonProperty("error_message")
        String errorMessage,

        @JsonProperty("attempt_count")
        int attemptCount,

        @JsonProperty("original_topic")
        String originalTopic,

        @JsonProperty("original_partition")
        int originalPartition,

        @JsonProperty("original_offset")
        long originalOffset,

        @JsonProperty("original_key")
        String originalKey,

        @JsonProperty("original_payload")
        String originalPayload,

        @JsonProperty("run_id")
        String runId,

        @JsonProperty("source_id")
        String sourceId,

        @JsonProperty("event_id")
        UUID eventId
) {
    public static final int CURRENT_SCHEMA_VERSION = 1;

    public String failureKey() {
        if (originalKey != null && !originalKey.isBlank()) {
            return originalKey;
        }
        return originalTopic + ":" + originalPartition + ":" + originalOffset;
    }
}
