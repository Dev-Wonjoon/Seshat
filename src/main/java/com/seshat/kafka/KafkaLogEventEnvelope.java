package com.seshat.kafka;

import com.fasterxml.jackson.annotation.JsonInclude;
import com.fasterxml.jackson.annotation.JsonProperty;
import com.seshat.ingestion.dto.LogEventRequest;
import com.seshat.ingestion.dto.LogFormat;
import com.seshat.ingestion.dto.ParseError;
import com.seshat.ingestion.dto.ParseStatus;
import com.seshat.ingestion.dto.ParsingMode;
import tools.jackson.databind.JsonNode;

import java.util.UUID;

@JsonInclude(JsonInclude.Include.NON_NULL)
public record KafkaLogEventEnvelope(
        @JsonProperty("schema_version")
        int schemaVersion,

        @JsonProperty("run_id")
        String runId,

        @JsonProperty("source_id")
        String sourceId,

        @JsonProperty("event_id")
        UUID eventId,

        ParsingMode mode,

        @JsonProperty("received_at_ms")
        long receivedAtMs,

        String raw,

        @JsonProperty("parse_status")
        ParseStatus parseStatus,

        JsonNode parsed,

        @JsonProperty("parse_error")
        ParseError parseError,

        @JsonProperty("log_format")
        LogFormat logFormat
) {
    public static final int CURRENT_SCHEMA_VERSION = 1;

    public static KafkaLogEventEnvelope from(
            String runId,
            String sourceId,
            ParsingMode mode,
            long receivedAtMs,
            LogEventRequest event
    ) {
        JsonNode parsed = event.parsed();
        if (parsed != null && parsed.isNull()) {
            parsed = null;
        }
        return new KafkaLogEventEnvelope(
                CURRENT_SCHEMA_VERSION,
                runId,
                sourceId,
                event.eventId(),
                mode,
                receivedAtMs,
                event.raw(),
                event.parseStatus(),
                parsed,
                event.parseError(),
                event.logFormat()
        );
    }

    public String partitionKey() {
        return runId + ":" + sourceId + ":" + eventId;
    }
}
