package com.seshat.ingestion.service;

import com.seshat.ingestion.dto.LogBatchRequest;
import com.seshat.ingestion.dto.LogEventRequest;
import com.seshat.kafka.KafkaLogEventEnvelope;
import com.seshat.kafka.PipelineStageMetrics;
import com.seshat.kafka.SeshatKafkaProperties;
import com.seshat.queue.QueueStatsService;
import jakarta.validation.ConstraintViolationException;
import jakarta.validation.Validator;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.http.HttpStatus;
import org.springframework.kafka.KafkaException;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.support.SendResult;
import org.springframework.stereotype.Service;
import org.springframework.web.server.ResponseStatusException;
import tools.jackson.databind.json.JsonMapper;

import java.util.ArrayList;
import java.util.List;
import java.util.Objects;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;

@Service
public class KafkaLogBatchIngestionService {

    private final KafkaTemplate<String, String> kafkaTemplate;
    private final SeshatKafkaProperties properties;
    private final DeletedRunCheck deletedRunCheck;
    private final JsonMapper mapper;
    private final Validator validator;
    private final PipelineStageMetrics metrics;
    private final QueueStatsService stats;

    @Autowired
    public KafkaLogBatchIngestionService(
            KafkaTemplate<String, String> kafkaTemplate,
            SeshatKafkaProperties properties,
            DeletedRunCheck deletedRunCheck,
            JsonMapper mapper,
            Validator validator,
            PipelineStageMetrics metrics,
            QueueStatsService stats
    ) {
        this.kafkaTemplate = kafkaTemplate;
        this.properties = properties;
        this.deletedRunCheck = deletedRunCheck;
        this.mapper = mapper;
        this.validator = validator;
        this.metrics = metrics;
        this.stats = stats;
    }

    public KafkaLogBatchIngestionService(
            KafkaTemplate<String, String> kafkaTemplate,
            SeshatKafkaProperties properties,
            DeletedRunCheck deletedRunCheck,
            JsonMapper mapper,
            Validator validator
    ) {
        this(kafkaTemplate, properties, deletedRunCheck, mapper, validator, PipelineStageMetrics.noop(), null);
    }

    public int ingest(LogBatchRequest batch) {
        Objects.requireNonNull(batch, "batch must not be null");

        var violations = validator.validate(batch);
        if (!violations.isEmpty()) {
            throw new ConstraintViolationException(violations);
        }

        if (deletedRunCheck.isDeletedOrDeleting(batch.runId(), batch.sourceId())) {
            throw new ResponseStatusException(HttpStatus.GONE, "삭제된 시연 실행입니다.");
        }

        long receivedAt = System.currentTimeMillis();
        long serializeStart = System.nanoTime();
        var serialized = serializeBatch(batch, receivedAt);
        metrics.recordIngestionSerialize(System.nanoTime() - serializeStart);

        long commitStart = System.nanoTime();
        publishTransactionally(serialized);
        metrics.recordIngestionKafkaCommit(System.nanoTime() - commitStart, serialized.size());
        if (stats != null) {
            stats.recordAccepted(batch.runId(), serialized.size(), receivedAt);
        }

        return serialized.size();
    }

    private List<SerializedEvent> serializeBatch(LogBatchRequest batch, long receivedAt) {
        var serialized = new ArrayList<SerializedEvent>(batch.events().size());
        for (LogEventRequest event : batch.events()) {
            var envelope = KafkaLogEventEnvelope.from(
                    batch.runId(),
                    batch.sourceId(),
                    batch.mode(),
                    receivedAt,
                    event
            );
            serialized.add(new SerializedEvent(
                    envelope.partitionKey(),
                    mapper.writeValueAsString(envelope)
            ));
        }
        return serialized;
    }

    private void publishTransactionally(List<SerializedEvent> serialized) {
        String topic = properties.getIngestionTopic();
        kafkaTemplate.executeInTransaction(operations -> {
            List<CompletableFuture<SendResult<String, String>>> futures = new ArrayList<>(serialized.size());
            for (var item : serialized) {
                futures.add(operations.send(topic, item.key(), item.payload()));
            }
            operations.flush();
            try {
                CompletableFuture.allOf(futures.toArray(CompletableFuture[]::new)).join();
            } catch (CompletionException exception) {
                Throwable cause = exception.getCause();
                if (cause instanceof KafkaException kafkaException) {
                    throw kafkaException;
                }
                throw new KafkaException("Failed to publish one or more log events in the batch.", cause);
            }
            return null;
        });
    }

    private record SerializedEvent(String key, String payload) {
    }
}
