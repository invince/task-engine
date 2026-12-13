package io.github.invince.taskengine.api;
import io.github.invince.taskengine.model.RetryPolicy;
import io.github.invince.taskengine.model.Role;
import io.github.invince.taskengine.model.SpawnMode;
import io.github.invince.taskengine.model.WorkerKind;

import java.time.Duration;
import java.util.Objects;

/** Immutable engine configuration (record + builder; no mutable setters). */
public record EngineConfig(
        String queue,
        String keyPrefix,
        Role role,
        WorkerKind defaultWorkerKind,
        SpawnMode spawnMode,
        int maxSlots,
        Duration claimTimeout,
        Duration visibilityTimeout,
        Duration shutdownGrace,
        Duration defaultForkRetention,
        Duration joinPollInterval,
        int maxPayloadBytes,
        long maxResultBytes,
        RetryPolicy defaultRetry,
        String consumerGroup,
        boolean schedulerEnabled,
        boolean fingerprintWriter,
        boolean abortOnClose,
        int schemaVersion,
        Duration outboxPollInterval) {

    public EngineConfig {
        Objects.requireNonNull(queue, "queue");
        keyPrefix = keyPrefix == null ? "iw2:" : keyPrefix;
        role = role == null ? Role.FULL : role;
        defaultWorkerKind = defaultWorkerKind == null ? WorkerKind.PERMANENT : defaultWorkerKind;
        spawnMode = spawnMode == null ? SpawnMode.EAGER : spawnMode;
        claimTimeout = claimTimeout == null ? Duration.ofSeconds(1) : claimTimeout;
        visibilityTimeout = visibilityTimeout == null ? Duration.ofSeconds(30) : visibilityTimeout;
        shutdownGrace = shutdownGrace == null ? Duration.ofSeconds(30) : shutdownGrace;
        defaultForkRetention = defaultForkRetention == null ? Duration.ofHours(24) : defaultForkRetention;
        joinPollInterval = joinPollInterval == null ? Duration.ofMillis(200) : joinPollInterval;
        if (maxPayloadBytes <= 0) maxPayloadBytes = 1 << 20;
        if (maxResultBytes <= 0) maxResultBytes = 1 << 22;
        defaultRetry = defaultRetry == null
                ? RetryPolicy.exponential(3, Duration.ofSeconds(1)) : defaultRetry;
        consumerGroup = consumerGroup == null ? "default" : consumerGroup;
        if (schemaVersion <= 0) schemaVersion = 1;
        outboxPollInterval = outboxPollInterval == null ? Duration.ofMillis(200) : outboxPollInterval;
        validateCombination(spawnMode, defaultWorkerKind, maxSlots);
    }

    static void validateCombination(SpawnMode mode, WorkerKind kind, int maxSlots) {
        if (mode == SpawnMode.EAGER && maxSlots < 0) {
            throw new IllegalArgumentException("EAGER spawn mode cannot pre-create unlimited slots");
        }
        if (mode == SpawnMode.EAGER && kind == WorkerKind.ONESHOT) {
            throw new IllegalArgumentException(
                    "EAGER + ONESHOT is illegal: one-shot slots exhaust and nobody replenishes them; "
                            + "use LAZY + ONESHOT with an explicit bootstrap request");
        }
    }

    public static Builder builder() { return new Builder(); }

    public static final class Builder {
        private String queue;
        private String keyPrefix = "iw2:";
        private Role role = Role.FULL;
        private WorkerKind defaultWorkerKind = WorkerKind.PERMANENT;
        private SpawnMode spawnMode = SpawnMode.EAGER;
        private int maxSlots = 4;
        private Duration claimTimeout = Duration.ofSeconds(1);
        private Duration visibilityTimeout = Duration.ofSeconds(30);
        private Duration shutdownGrace = Duration.ofSeconds(30);
        private Duration defaultForkRetention = Duration.ofHours(24);
        private Duration joinPollInterval = Duration.ofMillis(200);
        private Duration outboxPollInterval = Duration.ofMillis(200);
        private int maxPayloadBytes = 1 << 20;
        private long maxResultBytes = 1L << 22;
        private RetryPolicy defaultRetry = RetryPolicy.exponential(3, Duration.ofSeconds(1));
        private String consumerGroup = "default";
        private boolean schedulerEnabled = true;
        private boolean fingerprintWriter;
        private boolean abortOnClose;
        private int schemaVersion = 1;

        public Builder queue(String q) { this.queue = q; return this; }
        public Builder keyPrefix(String p) { this.keyPrefix = p; return this; }
        public Builder role(Role r) { this.role = r; return this; }
        public Builder defaultWorkerKind(WorkerKind k) { this.defaultWorkerKind = k; return this; }
        public Builder spawnMode(SpawnMode m) { this.spawnMode = m; return this; }
        public Builder maxSlots(int n) { this.maxSlots = n; return this; }
        /** Alias for {@link #maxSlots(int)}; -1 means unlimited (subject to combination validation). */
        public Builder concurrency(int n) { this.maxSlots = n; return this; }
        public Builder claimTimeout(Duration d) { this.claimTimeout = d; return this; }
        public Builder visibilityTimeout(Duration d) { this.visibilityTimeout = d; return this; }
        public Builder shutdownGrace(Duration d) { this.shutdownGrace = d; return this; }
        public Builder defaultForkRetention(Duration d) { this.defaultForkRetention = d; return this; }
        public Builder joinPollInterval(Duration d) { this.joinPollInterval = d; return this; }
        public Builder outboxPollInterval(Duration d) { this.outboxPollInterval = d; return this; }
        public Builder maxPayloadBytes(int n) { this.maxPayloadBytes = n; return this; }
        public Builder maxResultBytes(long n) { this.maxResultBytes = n; return this; }
        public Builder defaultRetry(RetryPolicy p) { this.defaultRetry = p; return this; }
        public Builder consumerGroup(String g) { this.consumerGroup = g; return this; }
        public Builder schedulerEnabled(boolean v) { this.schedulerEnabled = v; return this; }
        public Builder fingerprintWriter(boolean v) { this.fingerprintWriter = v; return this; }
        public Builder abortOnClose(boolean v) { this.abortOnClose = v; return this; }
        public Builder schemaVersion(int v) { this.schemaVersion = v; return this; }

        public EngineConfig build() {
            if (queue == null || queue.isBlank()) {
                throw new IllegalArgumentException("queue is required");
            }
            return new EngineConfig(queue, keyPrefix, role, defaultWorkerKind, spawnMode, maxSlots,
                    claimTimeout, visibilityTimeout, shutdownGrace, defaultForkRetention, joinPollInterval,
                    maxPayloadBytes, maxResultBytes, defaultRetry, consumerGroup, schedulerEnabled,
                    fingerprintWriter, abortOnClose, schemaVersion, outboxPollInterval);
        }
    }
}
