package com.seshat.storage.elasticsearch;

public record StorageWriteResult(
        String documentId,
        boolean successful,
        int status,
        String errorType,
        String errorReason
) {
}
