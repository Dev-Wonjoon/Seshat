package com.seshat.ingestion.dto;

import com.fasterxml.jackson.annotation.JsonProperty;

public record LogBatchResponse(
        @JsonProperty("accepted_count")
        int acceptedCount
) {
}
