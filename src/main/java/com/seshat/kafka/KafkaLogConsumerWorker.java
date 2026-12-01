package com.seshat.kafka;

import com.seshat.queue.QueueWorkBarrier;
import com.seshat.storage.elasticsearch.ElasticsearchBulkWriter;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRebalanceListener;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.errors.WakeupException;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.DisposableBean;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.ApplicationArguments;
import org.springframework.boot.ApplicationRunner;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.stereotype.Component;

import java.time.Duration;
import java.util.ArrayList;
import java.util.Collection;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.atomic.AtomicBoolean;

/**
 * Kafka read_committed 배치 소비자 워커.
 * - ES 전체 장애 시 소비를 일시 중지(pause)하고 복구 확인 후 재개한다.
 * - 파티션별 연속 완료 오프셋만 수동 커밋한다.
 */
@Component
@ConditionalOnProperty(
        prefix = "seshat.kafka",
        name = "consumer-enabled",
        havingValue = "true"
)
public class KafkaLogConsumerWorker implements ApplicationRunner, DisposableBean {

    private static final Logger log = LoggerFactory.getLogger(KafkaLogConsumerWorker.class);

    private final String bootstrapServers;
    private final SeshatKafkaProperties properties;
    private final KafkaLogRecordProcessor processor;
    private final ElasticsearchBulkWriter bulkWriter;
    private final QueueWorkBarrier workBarrier;
    private final PipelineStageMetrics metrics;

    private final AtomicBoolean running = new AtomicBoolean();
    private final List<ConsumerLoop> loops = new CopyOnWriteArrayList<>();

    public KafkaLogConsumerWorker(
            @Value("${spring.kafka.bootstrap-servers:127.0.0.1:9092}") String bootstrapServers,
            SeshatKafkaProperties properties,
            KafkaLogRecordProcessor processor,
            ElasticsearchBulkWriter bulkWriter,
            QueueWorkBarrier workBarrier,
            PipelineStageMetrics metrics
    ) {
        this.bootstrapServers = bootstrapServers;
        this.properties = properties;
        this.processor = processor;
        this.bulkWriter = bulkWriter;
        this.workBarrier = workBarrier;
        this.metrics = metrics;
    }

    @Override
    public void run(ApplicationArguments args) {
        start();
    }

    public void start() {
        if (!running.compareAndSet(false, true)) {
            return;
        }
        int concurrency = Math.max(1, properties.getConsumerConcurrency());
        for (int index = 0; index < concurrency; index++) {
            var loop = new ConsumerLoop(index);
            loops.add(loop);
            loop.start();
        }
        log.info("Started {} Kafka log consumer worker(s) for topic '{}' (group='{}').",
                concurrency, properties.getIngestionTopic(), properties.getConsumerGroupId());
    }

    @Override
    public void destroy() {
        stop();
    }

    public void stop() {
        if (!running.compareAndSet(true, false)) {
            return;
        }
        for (var loop : loops) {
            loop.requestStop();
        }
        for (var loop : loops) {
            loop.awaitStop();
        }
        loops.clear();
        log.info("Stopped Kafka log consumer worker(s).");
    }

    private Map<String, Object> consumerConfig(int workerIndex) {
        Map<String, Object> config = new HashMap<>();
        config.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrapServers);
        config.put(ConsumerConfig.GROUP_ID_CONFIG, properties.getConsumerGroupId());
        config.put(ConsumerConfig.CLIENT_ID_CONFIG, "seshat-log-consumer-" + workerIndex);
        config.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class);
        config.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class);
        config.put(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, false);
        config.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest");
        config.put(ConsumerConfig.ISOLATION_LEVEL_CONFIG, "read_committed");
        config.put(ConsumerConfig.MAX_POLL_RECORDS_CONFIG, properties.getMaxPollRecords());
        config.put(ConsumerConfig.FETCH_MAX_BYTES_CONFIG, properties.getFetchMaxBytes());
        config.put(ConsumerConfig.MAX_PARTITION_FETCH_BYTES_CONFIG, properties.getFetchMaxBytes());
        return config;
    }

    private final class ConsumerLoop implements Runnable {

        private final int workerIndex;
        private final KafkaConsumer<String, String> consumer;
        private final Thread thread;
        private boolean pausedForOutage;

        private ConsumerLoop(int workerIndex) {
            this.workerIndex = workerIndex;
            this.consumer = new KafkaConsumer<>(consumerConfig(workerIndex));
            this.thread = Thread.ofPlatform()
                    .name("seshat-kafka-consumer-" + workerIndex)
                    .daemon(true)
                    .unstarted(this);
        }

        private void start() {
            thread.start();
        }

        private void requestStop() {
            consumer.wakeup();
            thread.interrupt();
        }

        private void awaitStop() {
            try {
                if (!thread.join(Duration.ofSeconds(30))) {
                    log.warn("Kafka consumer worker {} did not stop within 30 seconds.", workerIndex);
                }
            } catch (InterruptedException exception) {
                Thread.currentThread().interrupt();
            }
        }

        @Override
        public void run() {
            try {
                consumer.subscribe(List.of(properties.getIngestionTopic()), new ConsumerRebalanceListener() {
                    @Override
                    public void onPartitionsRevoked(Collection<TopicPartition> partitions) {
                        // 오프셋은 배치 완료 후 즉시 동기 커밋하므로 리밸런싱 시 미완료 오프셋은 커밋하지 않는다.
                    }

                    @Override
                    public void onPartitionsAssigned(Collection<TopicPartition> partitions) {
                        if (pausedForOutage && !partitions.isEmpty()) {
                            consumer.pause(partitions);
                        }
                    }
                });

                while (running.get()) {
                    if (pausedForOutage) {
                        waitForElasticsearchRecovery();
                        continue;
                    }

                    ConsumerRecords<String, String> polled =
                            consumer.poll(Duration.ofMillis(properties.getPollTimeoutMs()));
                    if (polled.isEmpty()) {
                        continue;
                    }

                    List<ConsumerRecord<String, String>> batch = new ArrayList<>(polled.count());
                    polled.forEach(batch::add);

                    KafkaLogRecordProcessor.BatchProcessOutcome outcome = workBarrier.process(() -> {
                        try {
                            return processor.processBatch(batch, this::sleepInterruptibly);
                        } catch (InterruptedException exception) {
                            Thread.currentThread().interrupt();
                            return null;
                        }
                    });

                    if (outcome == null) {
                        break;
                    }

                    if (!outcome.commits().isEmpty()) {
                        long commitStart = System.nanoTime();
                        consumer.commitSync(outcome.commits());
                        metrics.recordConsumerOffsetCommit(System.nanoTime() - commitStart);
                    }

                    if (outcome.hasUnresolvedRecords()) {
                        rewindUnresolved(outcome.rewindOffsets());
                    }

                    if (outcome.storageOutage()) {
                        log.warn("Elasticsearch storage outage detected; pausing consumption until recovery.",
                                outcome.outageCause());
                        pauseAssignedPartitions();
                        metrics.incrementOutagePauses();
                    } else if (outcome.failureTopicError() != null) {
                        log.warn("Failure topic publish failed; holding uncommitted offsets and waiting before retry.",
                                outcome.failureTopicError());
                        pauseBriefly(properties.getOutageRetryDelayMs());
                    }
                }
            } catch (WakeupException expected) {
                if (running.get()) {
                    log.error("Unexpected wakeup in Kafka consumer worker {}.", workerIndex, expected);
                }
            } catch (InterruptedException interrupted) {
                Thread.currentThread().interrupt();
            } catch (RuntimeException exception) {
                log.error("Kafka consumer worker {} terminated due to an unexpected error.", workerIndex, exception);
            } finally {
                try {
                    consumer.close(Duration.ofSeconds(10));
                } catch (RuntimeException closeError) {
                    log.warn("Failed to close Kafka consumer cleanly.", closeError);
                }
            }
        }

        private void rewindUnresolved(Map<TopicPartition, Long> rewindOffsets) {
            Set<TopicPartition> assigned = consumer.assignment();
            for (var entry : rewindOffsets.entrySet()) {
                if (assigned.contains(entry.getKey())) {
                    consumer.seek(entry.getKey(), entry.getValue());
                }
            }
        }

        private void pauseAssignedPartitions() {
            pausedForOutage = true;
            Set<TopicPartition> assigned = consumer.assignment();
            if (!assigned.isEmpty()) {
                consumer.pause(assigned);
            }
        }

        private void waitForElasticsearchRecovery() throws InterruptedException {
            // 파티션이 일시 중지된 상태에서 poll을 유지해 하트비트와 리밸런싱을 정상 처리한다.
            consumer.poll(Duration.ofMillis(Math.min(200L, Math.max(50L, properties.getPollTimeoutMs()))));
            if (bulkWriter.isHealthy()) {
                pausedForOutage = false;
                Set<TopicPartition> assigned = consumer.assignment();
                if (!assigned.isEmpty()) {
                    consumer.resume(assigned);
                }
                log.info("Elasticsearch recovered; resumed Kafka consumption on worker {}.", workerIndex);
                return;
            }
            sleepInterruptibly(properties.getOutageRetryDelayMs());
        }

        private void pauseBriefly(long delayMillis) throws InterruptedException {
            Set<TopicPartition> assigned = consumer.assignment();
            if (!assigned.isEmpty()) {
                consumer.pause(assigned);
            }
            try {
                long deadline = System.nanoTime() + Duration.ofMillis(delayMillis).toNanos();
                while (running.get() && System.nanoTime() < deadline) {
                    consumer.poll(Duration.ofMillis(100));
                    long remainingMs = Duration.ofNanos(deadline - System.nanoTime()).toMillis();
                    if (remainingMs > 0) {
                        sleepInterruptibly(Math.min(100L, remainingMs));
                    }
                }
            } finally {
                Set<TopicPartition> current = consumer.assignment();
                if (!current.isEmpty()) {
                    consumer.resume(current);
                }
            }
        }

        private void sleepInterruptibly(long delayMillis) throws InterruptedException {
            if (delayMillis <= 0) {
                return;
            }
            if (!running.get()) {
                throw new InterruptedException("Consumer worker is stopping.");
            }
            Thread.sleep(delayMillis);
        }
    }
}
