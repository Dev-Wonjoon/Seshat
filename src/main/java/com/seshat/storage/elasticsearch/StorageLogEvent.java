package com.seshat.storage.elasticsearch;

import com.seshat.ingestion.dto.ParsingMode;
import tools.jackson.databind.node.ObjectNode;

import java.util.UUID;

public record StorageLogEvent(
        String runId,
        String sourceId,
        UUID eventId,
        ParsingMode mode,
        ObjectNode result
) {
}
