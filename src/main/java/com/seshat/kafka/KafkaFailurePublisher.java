package com.seshat.kafka;

import org.springframework.kafka.KafkaException;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.support.SendResult;
import org.springframework.stereotype.Service;
import tools.jackson.databind.json.JsonMapper;

import java.util.ArrayList;
import java.util.List;
import java.util.Objects;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;

/**
 * 실패 토픽(seshat.logs.failed.v1)에 실패 레코드를 트랜잭션으로 확정 발행한다.
 * 발행 또는 커밋에 실패하면 예외를 던져 소비자가 원본 오프셋을 진행하지 못하게 한다.
 */
@Service
public class KafkaFailurePublisher {

    private final KafkaTemplate<String, String> kafkaTemplate;
    private final SeshatKafkaProperties properties;
    private final JsonMapper mapper;

    public KafkaFailurePublisher(
            KafkaTemplate<String, String> kafkaTemplate,
            SeshatKafkaProperties properties,
            JsonMapper mapper
    ) {
        this.kafkaTemplate = kafkaTemplate;
        this.properties = properties;
        this.mapper = mapper;
    }

    public void publishAll(List<KafkaFailureRecord> records) {
        Objects.requireNonNull(records, "records");
        if (records.isEmpty()) {
            return;
        }

        var serialized = new ArrayList<SerializedFailure>(records.size());
        for (var record : records) {
            serialized.add(new SerializedFailure(
                    record.failureKey(),
                    mapper.writeValueAsString(record)
            ));
        }

        String topic = properties.getFailureTopic();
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
                throw new KafkaException("Failed to publish one or more records to the failure topic.", cause);
            }
            return null;
        });
    }

    private record SerializedFailure(String key, String payload) {
    }
}
