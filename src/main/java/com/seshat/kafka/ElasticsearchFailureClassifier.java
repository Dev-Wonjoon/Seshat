package com.seshat.kafka;

import co.elastic.clients.elasticsearch._types.ElasticsearchException;
import com.seshat.storage.elasticsearch.StorageWriteResult;
import org.springframework.stereotype.Component;

import java.io.IOException;
import java.util.Objects;

@Component
public class ElasticsearchFailureClassifier {

    public enum BatchFailureKind {
        STORAGE_OUTAGE,
        INDIVIDUAL_FAILURE
    }

    public enum ItemOutcomeKind {
        SUCCESS,
        VERSION_CONFLICT,
        STORAGE_OUTAGE,
        ITEM_FAILURE
    }

    public BatchFailureKind classifyBatchException(Throwable throwable) {
        Objects.requireNonNull(throwable, "throwable");
        Throwable current = throwable;
        while (current != null) {
            if (current instanceof IOException) {
                return BatchFailureKind.STORAGE_OUTAGE;
            }
            if (current instanceof ElasticsearchException esException) {
                int status = esException.status();
                if (isBatchOutageStatus(status)) {
                    return BatchFailureKind.STORAGE_OUTAGE;
                }
            }
            current = current.getCause();
        }
        return BatchFailureKind.INDIVIDUAL_FAILURE;
    }

    public ItemOutcomeKind classifyItemResult(StorageWriteResult result) {
        Objects.requireNonNull(result, "result");
        if (result.successful()) {
            return ItemOutcomeKind.SUCCESS;
        }
        int status = result.status();
        if (status == 409) {
            return ItemOutcomeKind.VERSION_CONFLICT;
        }
        if (status == 401 || status == 403 || status == 502 || status == 504) {
            return ItemOutcomeKind.STORAGE_OUTAGE;
        }
        return ItemOutcomeKind.ITEM_FAILURE;
    }

    private boolean isBatchOutageStatus(int status) {
        return status == 401
                || status == 403
                || status == 429
                || status == 502
                || status == 503
                || status == 504;
    }
}
