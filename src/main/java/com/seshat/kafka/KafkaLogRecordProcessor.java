package com.seshat.kafka;

import com.seshat.ingestion.dto.ParseStatus;
import com.seshat.ingestion.dto.ParsingMode;
import com.seshat.ingestion.service.DeletedRunCheck;
import com.seshat.processing.JavaLogProcessor;
import com.seshat.queue.QueueStatsService;
import com.seshat.storage.elasticsearch.ElasticsearchBulkWriter;
import com.seshat.storage.elasticsearch.ElasticsearchDocumentFactory;
import com.seshat.storage.elasticsearch.StorageLogEvent;
import com.seshat.storage.elasticsearch.StorageWriteResult;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.OffsetAndMetadata;
import org.apache.kafka.common.TopicPartition;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.stereotype.Service;
import tools.jackson.databind.json.JsonMapper;
import tools.jackson.databind.node.ObjectNode;

import java.io.IOException;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;

/**
 * Kafka poll 배치 1개를 단계별로 처리한다.
 * - 역직렬화 -> 파싱/준비 -> 배치 내 중복·충돌 정리 -> ES Bulk create & 409 대조
 *   -> 개별 실패 1s/2s/4s 재시도 -> 실패 토픽 확정 발행 -> 파티션별 연속 오프셋 계산
 */
@Service
public class KafkaLogRecordProcessor {

    private static final Logger log = LoggerFactory.getLogger(KafkaLogRecordProcessor.class);

    private final JsonMapper mapper;
    private final JavaLogProcessor logProcessor;
    private final DeletedRunCheck deletedRunCheck;
    private final ElasticsearchDocumentFactory documentFactory;
    private final ElasticsearchBulkWriter bulkWriter;
    private final ElasticsearchFailureClassifier classifier;
    private final KafkaFailurePublisher failurePublisher;
    private final SeshatKafkaProperties properties;
    private final PipelineStageMetrics metrics;
    private final QueueStatsService stats;

    @Autowired
    public KafkaLogRecordProcessor(
            JsonMapper mapper,
            JavaLogProcessor logProcessor,
            DeletedRunCheck deletedRunCheck,
            ElasticsearchDocumentFactory documentFactory,
            ElasticsearchBulkWriter bulkWriter,
            ElasticsearchFailureClassifier classifier,
            KafkaFailurePublisher failurePublisher,
            SeshatKafkaProperties properties,
            PipelineStageMetrics metrics,
            QueueStatsService stats
    ) {
        this.mapper = mapper;
        this.logProcessor = logProcessor;
        this.deletedRunCheck = deletedRunCheck;
        this.documentFactory = documentFactory;
        this.bulkWriter = bulkWriter;
        this.classifier = classifier;
        this.failurePublisher = failurePublisher;
        this.properties = properties;
        this.metrics = metrics;
        this.stats = stats;
    }

    public KafkaLogRecordProcessor(
            JsonMapper mapper,
            JavaLogProcessor logProcessor,
            DeletedRunCheck deletedRunCheck,
            ElasticsearchDocumentFactory documentFactory,
            ElasticsearchBulkWriter bulkWriter,
            ElasticsearchFailureClassifier classifier,
            KafkaFailurePublisher failurePublisher,
            SeshatKafkaProperties properties,
            PipelineStageMetrics metrics
    ) {
        this(mapper, logProcessor, deletedRunCheck, documentFactory, bulkWriter,
                classifier, failurePublisher, properties, metrics, null);
    }

    public BatchProcessOutcome processBatch(
            List<ConsumerRecord<String, String>> records,
            BackoffWaiter backoffWaiter
    ) throws InterruptedException {
        Objects.requireNonNull(records, "records");
        Objects.requireNonNull(backoffWaiter, "backoffWaiter");
        if (records.isEmpty()) {
            return new BatchProcessOutcome(Map.of(), Map.of(), false, null, null);
        }

        Set<RecordRef> resolved = new HashSet<>();
        List<PendingFailure> failuresToPublish = new ArrayList<>();

        long deserializeStart = System.nanoTime();
        var deserialized = deserializeRecords(records, failuresToPublish);
        metrics.recordConsumerDeserialize(System.nanoTime() - deserializeStart, records.size());

        Map<String, Long> inFlightByRun = countByRun(deserialized);
        adjustInFlight(inFlightByRun, 1L);
        try {
            long parseStart = System.nanoTime();
            var prepared = prepareEvents(deserialized, resolved, failuresToPublish);
            metrics.recordConsumerParse(System.nanoTime() - parseStart);

            var candidateGroups = deduplicateBatch(prepared, failuresToPublish);

            boolean storageOutage = false;
            Throwable outageCause = null;

            if (!candidateGroups.isEmpty()) {
                var writeOutcome = writeWithBoundedRetries(
                        candidateGroups,
                        resolved,
                        failuresToPublish,
                        backoffWaiter
                );
                storageOutage = writeOutcome.storageOutage();
                outageCause = writeOutcome.outageCause();
            }

            Throwable failureTopicError = null;
            if (!storageOutage && !failuresToPublish.isEmpty()) {
                try {
                    failurePublisher.publishAll(failuresToPublish.stream().map(PendingFailure::failureRecord).toList());
                    for (var failure : failuresToPublish) {
                        resolved.add(failure.ref());
                        if (stats != null && failure.failureRecord().runId() != null) {
                            stats.recordFailedTopic(failure.failureRecord().runId(), 1);
                        }
                    }
                    metrics.incrementFailurePublished(failuresToPublish.size());
                } catch (RuntimeException exception) {
                    log.error("Failed to publish {} failed event(s) to failure topic; original offsets will not advance.",
                            failuresToPublish.size(), exception);
                    failureTopicError = exception;
                }
            }

            var offsetPlan = computeOffsetPlan(records, resolved);
            return new BatchProcessOutcome(
                    offsetPlan.commits(),
                    offsetPlan.rewindOffsets(),
                    storageOutage,
                    outageCause,
                    failureTopicError
            );
        } finally {
            adjustInFlight(inFlightByRun, -1L);
        }
    }

    private Map<String, Long> countByRun(List<DeserializedRecord> deserialized) {
        if (stats == null || deserialized.isEmpty()) {
            return Map.of();
        }
        Map<String, Long> counts = new HashMap<>();
        for (var item : deserialized) {
            counts.merge(item.envelope().runId(), 1L, Long::sum);
        }
        return counts;
    }

    private void adjustInFlight(Map<String, Long> counts, long sign) {
        if (stats == null || counts.isEmpty()) {
            return;
        }
        for (var entry : counts.entrySet()) {
            stats.recordInFlightDelta(entry.getKey(), sign * entry.getValue());
        }
    }

    private List<DeserializedRecord> deserializeRecords(
            List<ConsumerRecord<String, String>> records,
            List<PendingFailure> failuresToPublish
    ) {
        var result = new ArrayList<DeserializedRecord>(records.size());
        for (var record : records) {
            var ref = RecordRef.of(record);
            try {
                var envelope = mapper.readValue(record.value(), KafkaLogEventEnvelope.class);
                validateEnvelope(envelope);
                result.add(new DeserializedRecord(ref, record, envelope));
            } catch (RuntimeException exception) {
                failuresToPublish.add(new PendingFailure(
                        ref,
                        buildFailureRecord(
                                record,
                                null,
                                "INVALID_ENVELOPE",
                                describe(exception),
                                1
                        )
                ));
            }
        }
        return result;
    }

    private void validateEnvelope(KafkaLogEventEnvelope envelope) {
        if (envelope == null
                || envelope.runId() == null || envelope.runId().isBlank()
                || envelope.sourceId() == null || envelope.sourceId().isBlank()
                || envelope.eventId() == null
                || envelope.mode() == null
                || envelope.raw() == null) {
            throw new IllegalArgumentException("Kafka event envelope is missing required fields.");
        }
        if (envelope.mode() == ParsingMode.AGENT) {
            if (envelope.parseStatus() == null) {
                throw new IllegalArgumentException("AGENT envelope must contain parse_status.");
            }
            if (envelope.parseStatus() == ParseStatus.SUCCESS
                    && (envelope.parsed() == null || !envelope.parsed().isObject())) {
                throw new IllegalArgumentException("AGENT SUCCESS envelope must contain a JSON object in parsed.");
            }
            if (envelope.parseStatus() == ParseStatus.FAILED && envelope.parseError() == null) {
                throw new IllegalArgumentException("AGENT FAILED envelope must contain parse_error.");
            }
        }
    }

    private List<PreparedRecord> prepareEvents(
            List<DeserializedRecord> deserialized,
            Set<RecordRef> resolved,
            List<PendingFailure> failuresToPublish
    ) {
        var prepared = new ArrayList<PreparedRecord>(deserialized.size());
        Map<RunSourceKey, Boolean> deletedCache = new HashMap<>();
        long deletedSkipped = 0;

        for (var item : deserialized) {
            var envelope = item.envelope();
            var runSourceKey = new RunSourceKey(envelope.runId(), envelope.sourceId());
            boolean deleted = deletedCache.computeIfAbsent(
                    runSourceKey,
                    key -> deletedRunCheck.isDeletedOrDeleting(key.runId(), key.sourceId())
            );
            if (deleted) {
                // 삭제된 시연 실행의 지연 메시지는 ES 문서를 재생성하지 않고 완료 처리한다.
                resolved.add(item.ref());
                deletedSkipped++;
                if (stats != null) {
                    stats.recordDeletedSkipped(envelope.runId(), 1);
                }
                continue;
            }

            try {
                ObjectNode resultNode = buildResultNode(envelope);
                var storageEvent = new StorageLogEvent(
                        envelope.runId(),
                        envelope.sourceId(),
                        envelope.eventId(),
                        envelope.mode(),
                        resultNode
                );
                String documentId = documentFactory.documentId(storageEvent);
                ObjectNode canonicalDocument = documentFactory.canonicalComparisonDocument(
                        documentFactory.document(storageEvent)
                );
                prepared.add(new PreparedRecord(
                        item.ref(),
                        item.record(),
                        envelope,
                        storageEvent,
                        documentId,
                        canonicalDocument
                ));
            } catch (RuntimeException exception) {
                failuresToPublish.add(new PendingFailure(
                        item.ref(),
                        buildFailureRecord(
                                item.record(),
                                envelope,
                                "PROCESSING_FAILED",
                                describe(exception),
                                1
                        )
                ));
            }
        }

        metrics.incrementDeletedRunSkipped(deletedSkipped);
        return prepared;
    }

    private ObjectNode buildResultNode(KafkaLogEventEnvelope envelope) {
        if (envelope.mode() == ParsingMode.CENTRAL) {
            return envelope.logFormat() == null
                    ? logProcessor.process(envelope.raw())
                    : logProcessor.process(envelope.raw(), envelope.logFormat());
        }

        ObjectNode result = mapper.createObjectNode();
        result.put("raw", envelope.raw());
        result.put("parse_status", envelope.parseStatus().name());
        if (envelope.parseStatus() == ParseStatus.SUCCESS) {
            result.set("parsed", envelope.parsed().deepCopy());
        } else {
            ObjectNode error = mapper.createObjectNode();
            error.put("code", envelope.parseError().code());
            error.put("message", envelope.parseError().message());
            result.set("parse_error", error);
        }
        return result;
    }

    private List<CandidateGroup> deduplicateBatch(
            List<PreparedRecord> prepared,
            List<PendingFailure> failuresToPublish
    ) {
        Map<String, CandidateGroup> groups = new LinkedHashMap<>();
        long duplicates = 0;
        long conflicts = 0;

        for (var item : prepared) {
            CandidateGroup existing = groups.get(item.documentId());
            if (existing == null) {
                var members = new ArrayList<PreparedRecord>();
                members.add(item);
                groups.put(item.documentId(), new CandidateGroup(
                        item.documentId(),
                        item.storageEvent(),
                        item.canonicalDocument(),
                        members
                ));
                continue;
            }

            if (existing.canonicalDocument().equals(item.canonicalDocument())) {
                existing.records().add(item);
                duplicates++;
                if (stats != null) {
                    stats.recordDuplicates(item.envelope().runId(), 1);
                }
            } else {
                conflicts++;
                failuresToPublish.add(new PendingFailure(
                        item.ref(),
                        buildFailureRecord(
                                item.record(),
                                item.envelope(),
                                "EVENT_ID_CONFLICT",
                                "Duplicate event_id within the same Kafka batch has different content or mode.",
                                1
                        )
                ));
            }
        }

        metrics.incrementDuplicatesDeduped(duplicates);
        metrics.incrementConflicts(conflicts);
        return new ArrayList<>(groups.values());
    }

    private WriteOutcome writeWithBoundedRetries(
            List<CandidateGroup> initialGroups,
            Set<RecordRef> resolved,
            List<PendingFailure> failuresToPublish,
            BackoffWaiter backoffWaiter
    ) throws InterruptedException {
        List<Long> retryDelays = properties.getRetryDelaysMs();
        List<CandidateGroup> pending = new ArrayList<>(initialGroups);
        int attempt = 1;

        while (!pending.isEmpty()) {
            List<StorageLogEvent> eventsToWrite = pending.stream()
                    .map(CandidateGroup::storageEvent)
                    .toList();

            List<StorageWriteResult> results;
            long esStart = System.nanoTime();
            try {
                results = bulkWriter.create(eventsToWrite);
            } catch (IOException | RuntimeException exception) {
                metrics.recordConsumerEsBulk(System.nanoTime() - esStart);
                if (classifier.classifyBatchException(exception) == ElasticsearchFailureClassifier.BatchFailureKind.STORAGE_OUTAGE) {
                    return new WriteOutcome(true, exception);
                }

                if (attempt <= retryDelays.size()) {
                    awaitRetry(backoffWaiter, retryDelays.get(attempt - 1), pending.size());
                    attempt++;
                    metrics.incrementRetryAttempts(pending.size());
                    continue;
                }

                for (var group : pending) {
                    for (var member : group.records()) {
                        failuresToPublish.add(new PendingFailure(
                                member.ref(),
                                buildFailureRecord(
                                        member.record(),
                                        member.envelope(),
                                        "ES_RETRIES_EXHAUSTED",
                                        describe(exception),
                                        attempt
                                )
                        ));
                    }
                }
                return new WriteOutcome(false, null);
            }
            metrics.recordConsumerEsBulk(System.nanoTime() - esStart);

            if (results.size() != pending.size()) {
                return new WriteOutcome(
                        true,
                        new IOException("Bulk response size mismatch: expected " + pending.size() + ", got " + results.size())
                );
            }

            List<CandidateGroup> conflictGroups = new ArrayList<>();
            List<FailedGroup> failedThisAttempt = new ArrayList<>();
            boolean outageDetected = false;
            Throwable outageCause = null;
            long storedUnique = 0;

            for (int i = 0; i < pending.size(); i++) {
                CandidateGroup group = pending.get(i);
                StorageWriteResult itemResult = results.get(i);
                switch (classifier.classifyItemResult(itemResult)) {
                    case SUCCESS -> {
                        for (var member : group.records()) {
                            resolved.add(member.ref());
                        }
                        storedUnique++;
                        if (stats != null) {
                            stats.recordStoredUnique(group.storageEvent().runId(), 1);
                        }
                    }
                    case VERSION_CONFLICT -> conflictGroups.add(group);
                    case STORAGE_OUTAGE -> {
                        outageDetected = true;
                        if (outageCause == null) {
                            outageCause = new IOException("Elasticsearch storage outage status " + itemResult.status()
                                    + ": " + itemResult.errorType() + " - " + itemResult.errorReason());
                        }
                    }
                    case ITEM_FAILURE -> failedThisAttempt.add(new FailedGroup(group, itemResult));
                }
            }
            metrics.incrementStoredUnique(storedUnique);

            if (!conflictGroups.isEmpty()) {
                long mgetStart = System.nanoTime();
                Map<String, ObjectNode> existingDocs;
                try {
                    existingDocs = bulkWriter.fetchDocuments(
                            conflictGroups.stream().map(CandidateGroup::documentId).toList()
                    );
                } catch (IOException | RuntimeException exception) {
                    metrics.recordConsumerEsBulk(System.nanoTime() - mgetStart);
                    if (classifier.classifyBatchException(exception) == ElasticsearchFailureClassifier.BatchFailureKind.STORAGE_OUTAGE) {
                        return new WriteOutcome(true, exception);
                    }
                    for (var group : conflictGroups) {
                        failedThisAttempt.add(new FailedGroup(
                                group,
                                new StorageWriteResult(group.documentId(), false, 409, "conflict_lookup_failed", describe(exception))
                        ));
                    }
                    existingDocs = null;
                }

                if (existingDocs != null) {
                    metrics.recordConsumerEsBulk(System.nanoTime() - mgetStart);
                    long duplicatesResolved = 0;
                    long conflictsDetected = 0;
                    for (var group : conflictGroups) {
                        ObjectNode existingDoc = existingDocs.get(group.documentId());
                        if (existingDoc == null) {
                            failedThisAttempt.add(new FailedGroup(
                                    group,
                                    new StorageWriteResult(group.documentId(), false, 409, "conflict_document_missing",
                                            "Document reported 409 conflict but was not found on lookup.")
                            ));
                            continue;
                        }
                        ObjectNode canonicalExisting = documentFactory.canonicalComparisonDocument(existingDoc);
                        if (canonicalExisting.equals(group.canonicalDocument())) {
                            for (var member : group.records()) {
                                resolved.add(member.ref());
                            }
                            duplicatesResolved += group.records().size();
                            if (stats != null) {
                                stats.recordDuplicates(group.storageEvent().runId(), group.records().size());
                            }
                        } else {
                            conflictsDetected += group.records().size();
                            for (var member : group.records()) {
                                failuresToPublish.add(new PendingFailure(
                                        member.ref(),
                                        buildFailureRecord(
                                                member.record(),
                                                member.envelope(),
                                                "EVENT_ID_CONFLICT",
                                                "Existing Elasticsearch document for the same event_id has different content or mode.",
                                                attempt
                                        )
                                ));
                            }
                        }
                    }
                    metrics.incrementDuplicatesDeduped(duplicatesResolved);
                    metrics.incrementConflicts(conflictsDetected);
                }
            }

            if (outageDetected) {
                return new WriteOutcome(true, outageCause);
            }

            if (failedThisAttempt.isEmpty()) {
                return new WriteOutcome(false, null);
            }

            if (attempt <= retryDelays.size()) {
                awaitRetry(backoffWaiter, retryDelays.get(attempt - 1), failedThisAttempt.size());
                attempt++;
                metrics.incrementRetryAttempts(failedThisAttempt.size());
                pending = failedThisAttempt.stream().map(FailedGroup::group).toList();
            } else {
                for (var failed : failedThisAttempt) {
                    String reasonCode = failed.result().status() == 400
                            ? "ES_DOCUMENT_REJECTED"
                            : "ES_RETRIES_EXHAUSTED";
                    String errorDetail = formatItemError(failed.result());
                    for (var member : failed.group().records()) {
                        failuresToPublish.add(new PendingFailure(
                                member.ref(),
                                buildFailureRecord(
                                        member.record(),
                                        member.envelope(),
                                        reasonCode,
                                        errorDetail,
                                        attempt
                                )
                        ));
                    }
                }
                return new WriteOutcome(false, null);
            }
        }

        return new WriteOutcome(false, null);
    }

    private void awaitRetry(BackoffWaiter backoffWaiter, long delayMs, int count) throws InterruptedException {
        if (stats != null) {
            stats.recordRetryingDelta(count);
        }
        try {
            backoffWaiter.await(delayMs);
        } finally {
            if (stats != null) {
                stats.recordRetryingDelta(-count);
            }
        }
    }

    private OffsetPlan computeOffsetPlan(
            List<ConsumerRecord<String, String>> records,
            Set<RecordRef> resolved
    ) {
        Map<TopicPartition, List<ConsumerRecord<String, String>>> byPartition = new LinkedHashMap<>();
        for (var record : records) {
            byPartition.computeIfAbsent(
                    new TopicPartition(record.topic(), record.partition()),
                    ignored -> new ArrayList<>()
            ).add(record);
        }

        Map<TopicPartition, OffsetAndMetadata> commits = new LinkedHashMap<>();
        Map<TopicPartition, Long> rewindOffsets = new LinkedHashMap<>();

        for (var entry : byPartition.entrySet()) {
            TopicPartition partition = entry.getKey();
            List<ConsumerRecord<String, String>> partitionRecords = entry.getValue();
            partitionRecords.sort(Comparator.comparingLong(ConsumerRecord::offset));

            Long lastContiguousResolvedOffset = null;
            Long firstUnresolvedOffset = null;

            for (var record : partitionRecords) {
                var ref = RecordRef.of(record);
                if (resolved.contains(ref)) {
                    lastContiguousResolvedOffset = record.offset();
                } else {
                    firstUnresolvedOffset = record.offset();
                    break;
                }
            }

            if (lastContiguousResolvedOffset != null) {
                commits.put(partition, new OffsetAndMetadata(lastContiguousResolvedOffset + 1));
            }
            if (firstUnresolvedOffset != null) {
                rewindOffsets.put(partition, firstUnresolvedOffset);
            }
        }

        return new OffsetPlan(commits, rewindOffsets);
    }

    private KafkaFailureRecord buildFailureRecord(
            ConsumerRecord<String, String> record,
            KafkaLogEventEnvelope envelope,
            String reasonCode,
            String errorMessage,
            int attemptCount
    ) {
        return new KafkaFailureRecord(
                KafkaFailureRecord.CURRENT_SCHEMA_VERSION,
                System.currentTimeMillis(),
                reasonCode,
                errorMessage,
                attemptCount,
                record.topic(),
                record.partition(),
                record.offset(),
                record.key(),
                record.value(),
                envelope == null ? null : envelope.runId(),
                envelope == null ? null : envelope.sourceId(),
                envelope == null ? null : envelope.eventId()
        );
    }

    private static String formatItemError(StorageWriteResult result) {
        return "%d / %s: %s".formatted(
                result.status(),
                Objects.requireNonNullElse(result.errorType(), "unknown"),
                Objects.requireNonNullElse(result.errorReason(), "No error reason was provided.")
        );
    }

    private static String describe(Throwable throwable) {
        String message = throwable.getMessage();
        return throwable.getClass().getSimpleName() + (message == null ? "" : ": " + message);
    }

    @FunctionalInterface
    public interface BackoffWaiter {
        void await(long delayMillis) throws InterruptedException;
    }

    public record BatchProcessOutcome(
            Map<TopicPartition, OffsetAndMetadata> commits,
            Map<TopicPartition, Long> rewindOffsets,
            boolean storageOutage,
            Throwable outageCause,
            Throwable failureTopicError
    ) {
        public boolean hasUnresolvedRecords() {
            return !rewindOffsets.isEmpty();
        }
    }

    private record RecordRef(String topic, int partition, long offset) {
        static RecordRef of(ConsumerRecord<String, String> record) {
            return new RecordRef(record.topic(), record.partition(), record.offset());
        }
    }

    private record RunSourceKey(String runId, String sourceId) {
    }

    private record DeserializedRecord(
            RecordRef ref,
            ConsumerRecord<String, String> record,
            KafkaLogEventEnvelope envelope
    ) {
    }

    private record PreparedRecord(
            RecordRef ref,
            ConsumerRecord<String, String> record,
            KafkaLogEventEnvelope envelope,
            StorageLogEvent storageEvent,
            String documentId,
            ObjectNode canonicalDocument
    ) {
    }

    private record CandidateGroup(
            String documentId,
            StorageLogEvent storageEvent,
            ObjectNode canonicalDocument,
            List<PreparedRecord> records
    ) {
    }

    private record FailedGroup(
            CandidateGroup group,
            StorageWriteResult result
    ) {
    }

    private record PendingFailure(
            RecordRef ref,
            KafkaFailureRecord failureRecord
    ) {
    }

    private record WriteOutcome(
            boolean storageOutage,
            Throwable outageCause
    ) {
    }

    private record OffsetPlan(
            Map<TopicPartition, OffsetAndMetadata> commits,
            Map<TopicPartition, Long> rewindOffsets
    ) {
    }
}
