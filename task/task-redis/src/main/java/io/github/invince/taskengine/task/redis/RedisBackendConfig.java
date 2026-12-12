package io.github.invince.taskengine.task.redis;

import java.time.Duration;
import java.util.Objects;

/** Redis backend settings. The queue name decides the hash-tag slot for every key. */
public record RedisBackendConfig(
        String queue,
        String keyPrefix,
        String consumerGroup,
        Duration visibilityTimeout,
        long waitReplicas,
        long waitTimeoutMs,
        boolean schedulerEnabled,
        Duration promotionInterval,
        int maxDeliveries) {

    public RedisBackendConfig {
        Objects.requireNonNull(queue, "queue");
        keyPrefix = keyPrefix == null ? "iw2:" : keyPrefix;
        consumerGroup = consumerGroup == null ? "workers" : consumerGroup;
        visibilityTimeout = visibilityTimeout == null ? Duration.ofSeconds(30) : visibilityTimeout;
        promotionInterval = promotionInterval == null ? Duration.ofMillis(200) : promotionInterval;
        if (maxDeliveries <= 0) maxDeliveries = 5;
    }

    public static RedisBackendConfig defaults(String queue) {
        return new RedisBackendConfig(queue, "iw2:", "workers", Duration.ofSeconds(30),
                1, 1000, true, Duration.ofMillis(200), 5);
    }

    public static Builder builder(String queue) { return new Builder(queue); }

    public static final class Builder {
        private final String queue;
        private String keyPrefix = "iw2:";
        private String consumerGroup = "workers";
        private Duration visibilityTimeout = Duration.ofSeconds(30);
        private long waitReplicas = 1;
        private long waitTimeoutMs = 1000;
        private boolean schedulerEnabled = true;
        private Duration promotionInterval = Duration.ofMillis(200);
        private int maxDeliveries = 5;

        private Builder(String queue) { this.queue = queue; }
        public Builder keyPrefix(String v) { keyPrefix = v; return this; }
        public Builder consumerGroup(String v) { consumerGroup = v; return this; }
        public Builder visibilityTimeout(Duration v) { visibilityTimeout = v; return this; }
        public Builder waitReplicas(long v) { waitReplicas = v; return this; }
        public Builder waitTimeoutMs(long v) { waitTimeoutMs = v; return this; }
        public Builder schedulerEnabled(boolean v) { schedulerEnabled = v; return this; }
        public Builder promotionInterval(Duration v) { promotionInterval = v; return this; }
        public Builder maxDeliveries(int v) { maxDeliveries = v; return this; }
        public RedisBackendConfig build() {
            return new RedisBackendConfig(queue, keyPrefix, consumerGroup, visibilityTimeout,
                    waitReplicas, waitTimeoutMs, schedulerEnabled, promotionInterval, maxDeliveries);
        }
    }
}
