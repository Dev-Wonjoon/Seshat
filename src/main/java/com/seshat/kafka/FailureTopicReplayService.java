package com.seshat.kafka;

import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.common.PartitionInfo;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.kafka.KafkaException;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.support.SendResult;
import org.springframework.stereotype.Service;
import tools.jackson.databind.json.JsonMapper;

import java.time.Duration;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.function.Predicate;

/**
 * 실패 토픽(seshat.logs.failed.v1)에 보관된 레코드를 자동 순환 없이
 * 조건에 맞는 대상만 선택적으로 원본 수집 토픽에 재투입한다.
 */
@Service
public class FailureTopicReplayService {

    private final String bootstrapServers;
    private final SeshatKafkaProperties properties;
    private final KafkaTemplate<String, String> kafkaTemplate;
    private final JsonMapper mapper;

    public FailureTopicReplayService(
            @Value("${spring.kafka.bootstrap-servers:127.0.0.1:9092}") String bootstrapServers,
            SeshatKafkaProperties properties,
            KafkaTemplate<String, String> kafkaTemplate,
            JsonMapper mapper
    ) {
        this.bootstrapServers = bootstrapServers;
        this.properties = properties;
        this.kafkaTemplate = kafkaTemplate;
        this.mapper = mapper;
    }

    public ReplayReport replayMatching(Predicate<KafkaFailureRecord> selector) {
        Objects.requireNonNull(selector, "selector");
        String failureTopic = properties.getFailureTopic();
        String ingestionTopic = properties.getIngestionTopic();

        Map<String, Object> props = new HashMap<>();
        props.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrapServers);
        props.put(ConsumerConfig.GROUP_ID_CONFIG, "seshat-failure-replay-" + UUID.randomUUID());
        props.put(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, false);
        props.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest");
        props.put(ConsumerConfig.ISOLATION_LEVEL_CONFIG, "read_committed");
        props.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class);
        props.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class);

        int scanned = 0;
        int matched = 0;
        int skipped = 0;
        List<ReplayCandidate> candidates = new ArrayList<>();

        try (var consumer = new KafkaConsumer<String, String>(props)) {
            List<PartitionInfo> partitionInfos = consumer.partitionsFor(failureTopic, Duration.ofSeconds(5));
            if (partitionInfos == null || partitionInfos.isEmpty()) {
                return new ReplayReport(0, 0, 0, 0, List.of());
            }

            List<TopicPartition> partitions = partitionInfos.stream()
                    .map(info -> new TopicPartition(failureTopic, info.partition()))
                    .toList();

            consumer.assign(partitions);
            consumer.seekToBeginning(partitions);
            Map<TopicPartition, Long> endOffsets = consumer.endOffsets(partitions);

            int consecutiveEmptyPolls = 0;
            while (!allReachedEnd(consumer, partitions, endOffsets) && consecutiveEmptyPolls < 5) {
                var polled = consumer.poll(Duration.ofMillis(200));
                if (polled.isEmpty()) {
                    consecutiveEmptyPolls++;
                    continue;
                }
                consecutiveEmptyPolls = 0;

                for (ConsumerRecord<String, String> record : polled) {
                    TopicPartition tp = new TopicPartition(record.topic(), record.partition());
                    long endOffset = endOffsets.getOrDefault(tp, 0L);
                    if (record.offset() >= endOffset) {
                        continue;
                    }
                    scanned++;
                    KafkaFailureRecord failure;
                    try {
                        failure = mapper.readValue(record.value(), KafkaFailureRecord.class);
                    } catch (RuntimeException ignored) {
                        skipped++;
                        continue;
                    }
                    if (!selector.test(failure)) {
                        continue;
                    }
                    matched++;
                    if (failure.originalPayload() == null || failure.originalPayload().isBlank()) {
                        skipped++;
                        continue;
                    }
                    candidates.add(new ReplayCandidate(
                            failure.failureKey(),
                            failure.originalPayload(),
                            failure.eventId()
                    ));
                }
            }
        }

        if (candidates.isEmpty()) {
            return new ReplayReport(scanned, matched, 0, skipped, List.of());
        }

        kafkaTemplate.executeInTransaction(operations -> {
            List<CompletableFuture<SendResult<String, String>>> futures = new ArrayList<>(candidates.size());
            for (var candidate : candidates) {
                futures.add(operations.send(ingestionTopic, candidate.key(), candidate.payload()));
            }
            operations.flush();
            try {
                CompletableFuture.allOf(futures.toArray(CompletableFuture[]::new)).join();
            } catch (CompletionException exception) {
                Throwable cause = exception.getCause();
                if (cause instanceof KafkaException kafkaException) {
                    throw kafkaException;
                }
                throw new KafkaException("Failed to replay selected failure records.", cause);
            }
            return null;
        });

        List<UUID> replayedIds = candidates.stream()
                .map(ReplayCandidate::eventId)
                .filter(Objects::nonNull)
                .toList();

        return new ReplayReport(scanned, matched, candidates.size(), skipped, replayedIds);
    }

    private boolean allReachedEnd(
            KafkaConsumer<String, String> consumer,
            List<TopicPartition> partitions,
            Map<TopicPartition, Long> endOffsets
    ) {
        for (TopicPartition partition : partitions) {
            long end = endOffsets.getOrDefault(partition, 0L);
            if (consumer.position(partition) < end) {
                return false;
            }
        }
        return true;
    }

    public record ReplayReport(
            int scannedCount,
            int matchedCount,
            int replayedCount,
            int skippedCount,
            List<UUID> replayedEventIds
    ) {
    }

    private record ReplayCandidate(String key, String payload, UUID eventId) {
    }
}
