package com.seshat.kafka;

import com.fasterxml.jackson.annotation.JsonProperty;
import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.MeterRegistry;
import io.micrometer.core.instrument.Timer;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.stereotype.Component;

import java.lang.management.GarbageCollectorMXBean;
import java.lang.management.ManagementFactory;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.TimeUnit;

/**
 * 논문 지적사항 1 대응을 위한 파이프라인 단계별 계측.
 * HTTP 수신(직렬화·Kafka 커밋)과 Kafka 소비(역직렬화·파싱·ES Bulk·오프셋 커밋)의
 * 시간과 건수를 분리해 Micrometer/Actuator 및 스냅샷 API로 노출한다.
 */
@Component
public class PipelineStageMetrics {

    private final Timer ingestionSerializeTimer;
    private final Timer ingestionKafkaCommitTimer;
    private final Timer consumerDeserializeTimer;
    private final Timer consumerParseTimer;
    private final Timer consumerEsBulkTimer;
    private final Timer consumerOffsetCommitTimer;

    private final Counter ingestionEventsAccepted;
    private final Counter consumerRecordsPolled;
    private final Counter consumerEventsStoredUnique;
    private final Counter consumerEventsDuplicatesDeduped;
    private final Counter consumerEventsConflicts;
    private final Counter consumerEventsFailurePublished;
    private final Counter consumerEventsDeletedRunSkipped;
    private final Counter consumerRetryAttempts;
    private final Counter consumerOutagePauses;

    @Autowired
    public PipelineStageMetrics(MeterRegistry registry) {
        this.ingestionSerializeTimer = Timer.builder("seshat.pipeline.ingestion.serialize")
                .description("Time spent serializing HTTP log events into Kafka envelopes")
                .register(registry);
        this.ingestionKafkaCommitTimer = Timer.builder("seshat.pipeline.ingestion.kafka_commit")
                .description("Time spent publishing and committing a batch transaction to Kafka")
                .register(registry);
        this.consumerDeserializeTimer = Timer.builder("seshat.pipeline.consumer.deserialize")
                .description("Time spent deserializing Kafka event envelopes")
                .register(registry);
        this.consumerParseTimer = Timer.builder("seshat.pipeline.consumer.parse")
                .description("Time spent running central parser or assembling agent parsed results")
                .register(registry);
        this.consumerEsBulkTimer = Timer.builder("seshat.pipeline.consumer.es_bulk")
                .description("Time spent writing bulk create requests and resolving 409 checks in Elasticsearch")
                .register(registry);
        this.consumerOffsetCommitTimer = Timer.builder("seshat.pipeline.consumer.offset_commit")
                .description("Time spent committing contiguous consumer offsets to Kafka")
                .register(registry);

        this.ingestionEventsAccepted = Counter.builder("seshat.pipeline.ingestion.events.accepted")
                .register(registry);
        this.consumerRecordsPolled = Counter.builder("seshat.pipeline.consumer.records.polled")
                .register(registry);
        this.consumerEventsStoredUnique = Counter.builder("seshat.pipeline.consumer.events.stored_unique")
                .register(registry);
        this.consumerEventsDuplicatesDeduped = Counter.builder("seshat.pipeline.consumer.events.duplicates_deduped")
                .register(registry);
        this.consumerEventsConflicts = Counter.builder("seshat.pipeline.consumer.events.conflicts")
                .register(registry);
        this.consumerEventsFailurePublished = Counter.builder("seshat.pipeline.consumer.events.failure_published")
                .register(registry);
        this.consumerEventsDeletedRunSkipped = Counter.builder("seshat.pipeline.consumer.events.deleted_run_skipped")
                .register(registry);
        this.consumerRetryAttempts = Counter.builder("seshat.pipeline.consumer.retry.attempts")
                .register(registry);
        this.consumerOutagePauses = Counter.builder("seshat.pipeline.consumer.outage.pauses")
                .register(registry);
    }

    public static PipelineStageMetrics noop() {
        return new PipelineStageMetrics(new SimpleMeterRegistry());
    }

    public void recordIngestionSerialize(long nanos) {
        ingestionSerializeTimer.record(nanos, TimeUnit.NANOSECONDS);
    }

    public void recordIngestionKafkaCommit(long nanos, int acceptedEvents) {
        ingestionKafkaCommitTimer.record(nanos, TimeUnit.NANOSECONDS);
        ingestionEventsAccepted.increment(acceptedEvents);
    }

    public void recordConsumerDeserialize(long nanos, int polledRecords) {
        consumerDeserializeTimer.record(nanos, TimeUnit.NANOSECONDS);
        consumerRecordsPolled.increment(polledRecords);
    }

    public void recordConsumerParse(long nanos) {
        consumerParseTimer.record(nanos, TimeUnit.NANOSECONDS);
    }

    public void recordConsumerEsBulk(long nanos) {
        consumerEsBulkTimer.record(nanos, TimeUnit.NANOSECONDS);
    }

    public void recordConsumerOffsetCommit(long nanos) {
        consumerOffsetCommitTimer.record(nanos, TimeUnit.NANOSECONDS);
    }

    public void incrementStoredUnique(long count) {
        if (count > 0) {
            consumerEventsStoredUnique.increment(count);
        }
    }

    public void incrementDuplicatesDeduped(long count) {
        if (count > 0) {
            consumerEventsDuplicatesDeduped.increment(count);
        }
    }

    public void incrementConflicts(long count) {
        if (count > 0) {
            consumerEventsConflicts.increment(count);
        }
    }

    public void incrementFailurePublished(long count) {
        if (count > 0) {
            consumerEventsFailurePublished.increment(count);
        }
    }

    public void incrementDeletedRunSkipped(long count) {
        if (count > 0) {
            consumerEventsDeletedRunSkipped.increment(count);
        }
    }

    public void incrementRetryAttempts(long count) {
        if (count > 0) {
            consumerRetryAttempts.increment(count);
        }
    }

    public void incrementOutagePauses() {
        consumerOutagePauses.increment();
    }

    /**
     * 워밍업 종료 시점과 본 측정 종료 시점의 차분(after - before)을 계산할 수 있도록
     * 누적 JVM CPU 시간, GC 누적치, 메모리, 단계별 타이머·카운터 스냅샷을 반환한다.
     */
    public PipelineMetricsSnapshot snapshot() {
        Long processCpuTimeNs = readProcessCpuTimeNs();
        var memoryBean = ManagementFactory.getMemoryMXBean();
        var heap = memoryBean.getHeapMemoryUsage();
        var nonHeap = memoryBean.getNonHeapMemoryUsage();

        long totalGcCount = 0L;
        long totalGcTimeMs = 0L;
        List<GcCollectorSnapshot> collectors = new ArrayList<>();
        for (GarbageCollectorMXBean gc : ManagementFactory.getGarbageCollectorMXBeans()) {
            long count = Math.max(0L, gc.getCollectionCount());
            long timeMs = Math.max(0L, gc.getCollectionTime());
            totalGcCount += count;
            totalGcTimeMs += timeMs;
            collectors.add(new GcCollectorSnapshot(gc.getName(), count, timeMs));
        }

        Map<String, StageTimerSnapshot> stages = new LinkedHashMap<>();
        stages.put("ingestion_serialize", timerSnapshot(ingestionSerializeTimer));
        stages.put("ingestion_kafka_commit", timerSnapshot(ingestionKafkaCommitTimer));
        stages.put("consumer_deserialize", timerSnapshot(consumerDeserializeTimer));
        stages.put("consumer_parse", timerSnapshot(consumerParseTimer));
        stages.put("consumer_es_bulk", timerSnapshot(consumerEsBulkTimer));
        stages.put("consumer_offset_commit", timerSnapshot(consumerOffsetCommitTimer));

        var counters = new PipelineCountersSnapshot(
                Math.round(ingestionEventsAccepted.count()),
                Math.round(consumerRecordsPolled.count()),
                Math.round(consumerEventsStoredUnique.count()),
                Math.round(consumerEventsDuplicatesDeduped.count()),
                Math.round(consumerEventsConflicts.count()),
                Math.round(consumerEventsFailurePublished.count()),
                Math.round(consumerEventsDeletedRunSkipped.count()),
                Math.round(consumerRetryAttempts.count()),
                Math.round(consumerOutagePauses.count())
        );

        var jvm = new JvmSnapshot(
                ManagementFactory.getRuntimeMXBean().getUptime(),
                Runtime.getRuntime().availableProcessors(),
                processCpuTimeNs,
                heap.getUsed() >= 0 ? heap.getUsed() : null,
                heap.getMax() > 0 ? heap.getMax() : null,
                nonHeap.getUsed() >= 0 ? nonHeap.getUsed() : null,
                totalGcCount,
                totalGcTimeMs,
                List.copyOf(collectors)
        );

        return new PipelineMetricsSnapshot(
                System.currentTimeMillis(),
                jvm,
                Map.copyOf(stages),
                counters
        );
    }

    private static StageTimerSnapshot timerSnapshot(Timer timer) {
        return new StageTimerSnapshot(
                timer.count(),
                timer.totalTime(TimeUnit.MILLISECONDS),
                timer.max(TimeUnit.MILLISECONDS)
        );
    }

    private static Long readProcessCpuTimeNs() {
        try {
            var bean = ManagementFactory.getOperatingSystemMXBean();
            if (bean instanceof com.sun.management.OperatingSystemMXBean os) {
                long cpuTime = os.getProcessCpuTime();
                return cpuTime >= 0 ? cpuTime : null;
            }
        } catch (RuntimeException ignored) {
            // 미지원 환경에서는 null로 반환한다.
        }
        return null;
    }

    public record PipelineMetricsSnapshot(
            @JsonProperty("sampled_at_ms") long sampledAtMs,
            JvmSnapshot jvm,
            Map<String, StageTimerSnapshot> stages,
            PipelineCountersSnapshot counters
    ) {
    }

    public record JvmSnapshot(
            @JsonProperty("uptime_ms") long uptimeMs,
            @JsonProperty("available_processors") int availableProcessors,
            @JsonProperty("process_cpu_time_ns") Long processCpuTimeNs,
            @JsonProperty("heap_used_bytes") Long heapUsedBytes,
            @JsonProperty("heap_max_bytes") Long heapMaxBytes,
            @JsonProperty("non_heap_used_bytes") Long nonHeapUsedBytes,
            @JsonProperty("gc_count") long gcCount,
            @JsonProperty("gc_time_ms") long gcTimeMs,
            @JsonProperty("gc_collectors") List<GcCollectorSnapshot> gcCollectors
    ) {
    }

    public record GcCollectorSnapshot(
            String name,
            @JsonProperty("collection_count") long collectionCount,
            @JsonProperty("collection_time_ms") long collectionTimeMs
    ) {
    }

    public record StageTimerSnapshot(
            long count,
            @JsonProperty("total_ms") double totalMs,
            @JsonProperty("max_ms") double maxMs
    ) {
    }

    public record PipelineCountersSnapshot(
            @JsonProperty("events_accepted") long eventsAccepted,
            @JsonProperty("records_polled") long recordsPolled,
            @JsonProperty("events_stored_unique") long eventsStoredUnique,
            @JsonProperty("events_duplicates_deduped") long eventsDuplicatesDeduped,
            @JsonProperty("events_conflicts") long eventsConflicts,
            @JsonProperty("events_failure_published") long eventsFailurePublished,
            @JsonProperty("events_deleted_run_skipped") long eventsDeletedRunSkipped,
            @JsonProperty("retry_attempts") long retryAttempts,
            @JsonProperty("outage_pauses") long outagePauses
    ) {
    }
}
