package com.seshat.kafka;

import org.springframework.beans.factory.config.BeanPostProcessor;
import org.springframework.boot.context.properties.ConfigurationProperties;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.core.env.Environment;
import org.springframework.kafka.core.DefaultKafkaProducerFactory;

import java.util.List;

@Configuration
@ConfigurationProperties(prefix = "seshat.kafka")
public class SeshatKafkaProperties {

    private String ingestionTopic = "seshat.logs.ingest.v1";
    private String failureTopic = "seshat.logs.failed.v1";
    private String transactionIdPrefix = "seshat-ingest-";
    private boolean consumerEnabled = false;
    private String consumerGroupId = "seshat-log-consumer-v1";
    private int consumerConcurrency = 1;
    private int maxPollRecords = 500;
    private long pollTimeoutMs = 250;
    private int fetchMaxBytes = 33_554_432;
    private long outageRetryDelayMs = 1_000;
    private List<Long> retryDelaysMs = List.of(1_000L, 2_000L, 4_000L);

    public String getIngestionTopic() {
        return ingestionTopic;
    }

    public void setIngestionTopic(String ingestionTopic) {
        this.ingestionTopic = ingestionTopic;
    }

    public String getFailureTopic() {
        return failureTopic;
    }

    public void setFailureTopic(String failureTopic) {
        this.failureTopic = failureTopic;
    }

    public String getTransactionIdPrefix() {
        return transactionIdPrefix;
    }

    public void setTransactionIdPrefix(String transactionIdPrefix) {
        this.transactionIdPrefix = transactionIdPrefix;
    }

    public boolean isConsumerEnabled() {
        return consumerEnabled;
    }

    public void setConsumerEnabled(boolean consumerEnabled) {
        this.consumerEnabled = consumerEnabled;
    }

    public String getConsumerGroupId() {
        return consumerGroupId;
    }

    public void setConsumerGroupId(String consumerGroupId) {
        this.consumerGroupId = consumerGroupId;
    }

    public int getConsumerConcurrency() {
        return consumerConcurrency;
    }

    public void setConsumerConcurrency(int consumerConcurrency) {
        this.consumerConcurrency = consumerConcurrency;
    }

    public int getMaxPollRecords() {
        return maxPollRecords;
    }

    public void setMaxPollRecords(int maxPollRecords) {
        this.maxPollRecords = maxPollRecords;
    }

    public long getPollTimeoutMs() {
        return pollTimeoutMs;
    }

    public void setPollTimeoutMs(long pollTimeoutMs) {
        this.pollTimeoutMs = pollTimeoutMs;
    }

    public int getFetchMaxBytes() {
        return fetchMaxBytes;
    }

    public void setFetchMaxBytes(int fetchMaxBytes) {
        this.fetchMaxBytes = fetchMaxBytes;
    }

    public long getOutageRetryDelayMs() {
        return outageRetryDelayMs;
    }

    public void setOutageRetryDelayMs(long outageRetryDelayMs) {
        this.outageRetryDelayMs = outageRetryDelayMs;
    }

    public List<Long> getRetryDelaysMs() {
        return retryDelaysMs;
    }

    public void setRetryDelaysMs(List<Long> retryDelaysMs) {
        this.retryDelaysMs = retryDelaysMs == null ? List.of() : List.copyOf(retryDelaysMs);
    }

    /**
     * spring.kafka.producer.transaction-id-prefix 를 직접 지정하면 Spring Boot 가
     * KafkaTransactionManager 를 자동 등록해 JDBC DataSourceTransactionManager 와 충돌한다.
     * ProducerFactory 에만 트랜잭션 접두사를 설정해 KafkaTemplate.executeInTransaction 을 활성화한다.
     */
    @Bean
    static BeanPostProcessor kafkaTransactionIdPrefixConfigurer(Environment environment) {
        String prefix = environment.getProperty("seshat.kafka.transaction-id-prefix", "seshat-ingest-");
        return new BeanPostProcessor() {
            @Override
            public Object postProcessBeforeInitialization(Object bean, String beanName) {
                if (bean instanceof DefaultKafkaProducerFactory<?, ?> factory
                        && !factory.transactionCapable()
                        && prefix != null
                        && !prefix.isBlank()) {
                    factory.setTransactionIdPrefix(prefix);
                }
                return bean;
            }
        };
    }
}
