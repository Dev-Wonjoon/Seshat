package com.seshat.kafka;

import co.elastic.clients.elasticsearch._types.ElasticsearchException;
import co.elastic.clients.elasticsearch._types.ErrorResponse;
import com.seshat.storage.elasticsearch.StorageWriteResult;
import org.junit.jupiter.api.Test;

import java.io.IOException;
import java.net.ConnectException;

import static com.seshat.kafka.ElasticsearchFailureClassifier.BatchFailureKind;
import static com.seshat.kafka.ElasticsearchFailureClassifier.ItemOutcomeKind;
import static org.junit.jupiter.api.Assertions.assertEquals;

class ElasticsearchFailureClassifierTest {

    private final ElasticsearchFailureClassifier classifier = new ElasticsearchFailureClassifier();

    @Test
    void 네트워크와_클러스터_장애_예외는_저장소_전체_장애로_분류한다() {
        assertEquals(BatchFailureKind.STORAGE_OUTAGE,
                classifier.classifyBatchException(new ConnectException("Connection refused")));
        assertEquals(BatchFailureKind.STORAGE_OUTAGE,
                classifier.classifyBatchException(new IllegalStateException("wrapped", new IOException("timeout"))));
        assertEquals(BatchFailureKind.STORAGE_OUTAGE,
                classifier.classifyBatchException(esException(401, "security_exception")));
        assertEquals(BatchFailureKind.STORAGE_OUTAGE,
                classifier.classifyBatchException(esException(403, "security_exception")));
        assertEquals(BatchFailureKind.STORAGE_OUTAGE,
                classifier.classifyBatchException(esException(429, "es_rejected_execution_exception")));
        assertEquals(BatchFailureKind.STORAGE_OUTAGE,
                classifier.classifyBatchException(esException(503, "unavailable_shards_exception")));
    }

    @Test
    void 비저장소_런타임_예외는_개별_실패로_분류한다() {
        assertEquals(BatchFailureKind.INDIVIDUAL_FAILURE,
                classifier.classifyBatchException(new IllegalArgumentException("bad argument")));
        assertEquals(BatchFailureKind.INDIVIDUAL_FAILURE,
                classifier.classifyBatchException(esException(400, "mapper_parsing_exception")));
    }

    @Test
    void 항목별_ES_Bulk_응답을_정확히_분류한다() {
        assertEquals(ItemOutcomeKind.SUCCESS,
                classifier.classifyItemResult(new StorageWriteResult("doc-1", true, 201, null, null)));
        assertEquals(ItemOutcomeKind.VERSION_CONFLICT,
                classifier.classifyItemResult(new StorageWriteResult("doc-1", false, 409, "version_conflict_engine_exception", "already exists")));
        assertEquals(ItemOutcomeKind.STORAGE_OUTAGE,
                classifier.classifyItemResult(new StorageWriteResult("doc-1", false, 401, "security_exception", "unauthorized")));
        assertEquals(ItemOutcomeKind.STORAGE_OUTAGE,
                classifier.classifyItemResult(new StorageWriteResult("doc-1", false, 502, "bad_gateway", "bad gateway")));
        assertEquals(ItemOutcomeKind.ITEM_FAILURE,
                classifier.classifyItemResult(new StorageWriteResult("doc-1", false, 400, "strict_dynamic_mapping_exception", "strict")));
        assertEquals(ItemOutcomeKind.ITEM_FAILURE,
                classifier.classifyItemResult(new StorageWriteResult("doc-1", false, 429, "es_rejected_execution_exception", "busy")));
        assertEquals(ItemOutcomeKind.ITEM_FAILURE,
                classifier.classifyItemResult(new StorageWriteResult("doc-1", false, 500, "internal_server_error", "error")));
    }

    private static ElasticsearchException esException(int status, String type) {
        ErrorResponse response = ErrorResponse.of(error -> error
                .status(status)
                .error(cause -> cause.type(type).reason("simulated " + type)));
        return new ElasticsearchException("bulk", response);
    }
}
