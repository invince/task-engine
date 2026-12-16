package io.github.invince.taskengine.task.redis;

import io.github.invince.taskengine.model.DeadLetterEntry;

import io.github.invince.taskengine.model.OutboxEntry;
import io.github.invince.taskengine.model.RouteDecision;
import io.github.invince.taskengine.spi.VersionGuard;
import java.util.Collection;
import java.util.Comparator;

import io.github.invince.taskengine.spi.ApplyResult;
import io.github.invince.taskengine.model.BrokerStatus;
import io.github.invince.taskengine.model.ClaimRequest;
import io.github.invince.taskengine.spi.ConflictException;
import io.github.invince.taskengine.model.Delivery;
import io.github.invince.taskengine.spi.EncodedResult;
import io.github.invince.taskengine.model.Envelope;
import io.github.invince.taskengine.model.ForkId;
import io.github.invince.taskengine.model.ForkSnapshot;
import io.github.invince.taskengine.model.ForkState;
import io.github.invince.taskengine.model.NackAction;
import io.github.invince.taskengine.api.Priority;
import io.github.invince.taskengine.model.ResultMode;
import io.github.invince.taskengine.model.RetryPolicy;
import io.github.invince.taskengine.model.SnapshotProjection;
import io.github.invince.taskengine.model.Subscription;
import io.github.invince.taskengine.spi.TaskBackendCapabilities;
import io.github.invince.taskengine.spi.TaskBackendOps;
import io.github.invince.taskengine.model.TaskError;
import io.github.invince.taskengine.model.TaskId;
import io.github.invince.taskengine.model.TaskRecord;
import io.github.invince.taskengine.model.TaskState;
import io.github.invince.taskengine.spi.TransitionPlan;
import io.github.invince.taskengine.spi.Codec;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Base64;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.function.Consumer;
import java.util.function.Function;
import redis.clients.jedis.DefaultJedisClientConfig;
import redis.clients.jedis.HostAndPort;
import redis.clients.jedis.Jedis;
import redis.clients.jedis.JedisClientConfig;
import redis.clients.jedis.JedisPool;
import redis.clients.jedis.JedisPoolConfig;
import redis.clients.jedis.JedisSentinelPool;
import redis.clients.jedis.Protocol;
import redis.clients.jedis.StreamEntryID;
import redis.clients.jedis.exceptions.JedisDataException;
import redis.clients.jedis.params.XAutoClaimParams;
import redis.clients.jedis.params.XClaimParams;
import redis.clients.jedis.params.XPendingParams;
import redis.clients.jedis.params.XReadGroupParams;
import redis.clients.jedis.resps.StreamEntry;
import redis.clients.jedis.util.Pool;
import tools.jackson.core.type.TypeReference;
import tools.jackson.databind.json.JsonMapper;

/**
 * Redis Streams + Lua implementation of {@link TaskBackendOps}.
 * One slot per queue (hash tag), one Lua script per apply(plan).
 */
public final class RedisTaskBackendOps implements TaskBackendOps {

    private final Pool<Jedis> pool;
    private final boolean ownPool;
    private final Codec codec;
    private final Map<String, Class<?>> inputTypes;
    private final Map<String, Class<?>> resultTypes;
    private final RedisBackendConfig config;
    private final JsonMapper json = JsonMapper.builder().build();
    private final Set<String> groupsEnsured = ConcurrentHashMap.newKeySet();
    private final AtomicBoolean closed = new AtomicBoolean();
    private Thread promotionThread;

    public RedisTaskBackendOps(Pool<Jedis> pool, Codec codec,
                               Map<String, Class<?>> inputTypes,
                               Map<String, Class<?>> resultTypes,
                               RedisBackendConfig config) {
        this(pool, codec, inputTypes, resultTypes, config, false);
    }

    private RedisTaskBackendOps(Pool<Jedis> pool, Codec codec,
                                Map<String, Class<?>> inputTypes,
                                Map<String, Class<?>> resultTypes,
                                RedisBackendConfig config, boolean ownPool) {
        this.pool = pool;
        this.codec = codec;
        this.inputTypes = Map.copyOf(inputTypes);
        this.resultTypes = Map.copyOf(resultTypes);
        this.config = config;
        this.ownPool = ownPool;
        if (config.schedulerEnabled()) startPromotionLoop();
    }

    /** Standalone (single-node / container) factory. */
    public static RedisTaskBackendOps standalone(HostAndPort hostPort, Codec codec,
                                                 Map<String, Class<?>> inputTypes,
                                                 Map<String, Class<?>> resultTypes,
                                                 RedisBackendConfig config) {
        // Default JedisPool maxTotal=8 starves at worker concurrency >= 8
        // (workers + submitters + renewer + snapshot readers share one pool):
        // borrows queue indefinitely, leases lapse, reclaim storms follow.
        JedisPoolConfig poolConfig = new JedisPoolConfig();
        poolConfig.setMaxTotal(64);
        poolConfig.setMaxIdle(64);
        poolConfig.setMinIdle(8);
        JedisPool pool = new JedisPool(poolConfig, hostPort.getHost(), hostPort.getPort());
        return new RedisTaskBackendOps(pool, codec, inputTypes, resultTypes, config, true);
    }

    /** Sentinel factory: masterName + sentinel addresses, optional password. */
    public static RedisTaskBackendOps sentinel(String masterName, Set<HostAndPort> sentinels,
                                               String password, Codec codec,
                                               Map<String, Class<?>> inputTypes,
                                               Map<String, Class<?>> resultTypes,
                                               RedisBackendConfig config) {
        JedisClientConfig clientConfig = password == null || password.isBlank()
                ? DefaultJedisClientConfig.builder().build()
                : DefaultJedisClientConfig.builder().password(password).build();
        JedisSentinelPool pool = new JedisSentinelPool(masterName, sentinels, clientConfig, clientConfig);
        return new RedisTaskBackendOps(pool, codec, inputTypes, resultTypes, config, true);
    }

    // --- key layout (all keys share the {queue} hash tag => one slot) ---
    private String base() { return config.keyPrefix() + "{" + config.queue() + "}"; }
    private String streamKey(Priority lane) { return base() + ":stream:" + lane.name().toLowerCase(); }
    private String delayedKey() { return base() + ":delayed"; }
    private String delayedDataKey() { return base() + ":delayed:data"; }
    private String dlqKey() { return base() + ":dlq"; }
    private String discardedDlqKey() { return base() + ":dlq:discarded"; }
    private String outboxKey() { return base() + ":outbox"; }
    private String metaKey() { return base() + ":meta"; }
    private String forkHash(ForkId fork) { return base() + ":fork:" + fork.value(); }
    private String tasksKey(ForkId fork) { return forkHash(fork) + ":tasks"; }
    private String resultsKey(ForkId fork) { return forkHash(fork) + ":results"; }
    private String childrenKey(ForkId fork) { return forkHash(fork) + ":children"; }
    private String forkChannel(ForkId fork) { return base() + ":fork:" + fork.value() + ":settled"; }

    private <T> T withJedis(Function<Jedis, T> fn) {
        Jedis jedis = pool.getResource();
        boolean broken = false;
        try {
            return fn.apply(jedis);
        } catch (redis.clients.jedis.exceptions.JedisConnectionException e) {
            broken = true;
            throw e;
        } finally {
            if (broken) {
                try { pool.returnBrokenResource(jedis); } catch (RuntimeException ignored) {}
            } else {
                pool.returnResource(jedis);
            }
        }
    }

    private void ensureGroup(Jedis jedis, String stream) {
        if (!groupsEnsured.contains(stream)) {
            try {
                jedis.xgroupCreate(stream, config.consumerGroup(), new StreamEntryID(0, 0), true);
            } catch (JedisDataException e) {
                if (e.getMessage() == null || !e.getMessage().contains("BUSYGROUP")) throw e;
            }
            groupsEnsured.add(stream);
        }
    }

    /**
     * Test seam (cf. LocalFaults): when set, invoked inside {@link #claim}
     * after a delivery has been claimed (and fenced, see below) but before
     * {@code claim()} returns — i.e. after PEL ownership transferred to this
     * consumer, before the ledger's onStart registration. Tests use it to
     * freeze the reclaim window deterministically. Null in production.
     */
    public static volatile java.util.function.Consumer<Delivery> afterClaimHookForTest;

    // --- delivery ---
    @Override
    public Delivery claim(ClaimRequest request) throws InterruptedException {
        long deadline = System.nanoTime() + request.timeout().toNanos();
        List<String> lanes = List.of(streamKey(Priority.HIGH), streamKey(Priority.NORMAL), streamKey(Priority.LOW));
        while (true) {
            for (String lane : lanes) {
                Delivery d = tryClaimLaneOnce(lane, request);
                if (d != null) { runAfterClaimHook(d); return d; }
            }
            Delivery reclaimed = tryReclaimOnce(lanes, request);
            if (reclaimed != null) { runAfterClaimHook(reclaimed); return reclaimed; }
            long remainingMs = TimeUnit.NANOSECONDS.toMillis(deadline - System.nanoTime());
            if (remainingMs <= 0) return null;
            Thread.sleep(Math.min(20, remainingMs));
        }
    }

    private Delivery tryClaimLaneOnce(String lane, ClaimRequest request) {
        return withJedis(jedis -> {
            ensureGroup(jedis, lane);
            XReadGroupParams params = XReadGroupParams.xReadGroupParams().count(1);
            List<Map.Entry<String, List<StreamEntry>>> result;
            try {
                result = jedis.xreadGroup(
                        config.consumerGroup(), request.consumerId(), params,
                        Map.of(lane, StreamEntryID.XREADGROUP_UNDELIVERED_ENTRY));
            } catch (JedisDataException e) {
                // NOGROUP: the stream/group vanished underneath us (Redis
                // restarted with an empty data set, e.g. a replaced pod).
                // Forget the cached ensure so the next claim recreates the
                // group instead of failing forever.
                if (e.getMessage() != null && e.getMessage().contains("NOGROUP")) {
                    groupsEnsured.remove(lane);
                    return null;
                }
                throw e;
            }
            if (result == null || result.isEmpty()) return null;
            List<StreamEntry> entries = result.get(0).getValue();
            if (entries == null || entries.isEmpty()) return null;
            StreamEntry entry = entries.get(0);
            try {
                Envelope env = fromFields(entry.getFields());
                long delivered = deliveredCount(jedis, lane, entry.getID().toString());
                var delivery = new Delivery(env, entry.getID().toString(), (int) delivered, request.consumerId());
                fenceClaim(jedis, delivery);
                return delivery;
            } catch (RuntimeException poison) {
                deadLetterRaw(jedis, entry);
                jedis.xack(lane, config.consumerGroup(), entry.getID());
                return null;
            }
        });
    }

    private Delivery tryReclaimOnce(List<String> lanes, ClaimRequest request) {
        return withJedis(jedis -> {
            for (String lane : lanes) {
                ensureGroup(jedis, lane);
                try {
                    var claimed = jedis.xautoclaim(lane, config.consumerGroup(), request.consumerId(),
                            config.visibilityTimeout().toMillis(), new StreamEntryID(0, 0),
                            XAutoClaimParams.xAutoClaimParams().count(1));
                    if (claimed != null && claimed.getValue() != null && !claimed.getValue().isEmpty()) {
                        StreamEntry entry = claimed.getValue().get(0);
                        try {
                            Envelope env = fromFields(entry.getFields());
                            long delivered = deliveredCount(jedis, lane, entry.getID().toString());
                            var delivery = new Delivery(env, entry.getID().toString(), (int) delivered, request.consumerId());
                            fenceClaim(jedis, delivery);
                            return delivery;
                        } catch (RuntimeException poison) {
                            deadLetterRaw(jedis, entry);
                            jedis.xack(lane, config.consumerGroup(), entry.getID());
                        }
                    }
                } catch (JedisDataException e) {
                    if (e.getMessage() != null && e.getMessage().contains("NOGROUP")) {
                        groupsEnsured.remove(lane);
                    }
                }
            }
            return null;
        });
    }

    private long deliveredCount(Jedis jedis, String lane, String entryId) {
        try {
            var pending = jedis.xpending(lane, config.consumerGroup(),
                    XPendingParams.xPendingParams(entryId, entryId, 1));
            if (pending != null && !pending.isEmpty()) return pending.get(0).getDeliveredTimes();
        } catch (RuntimeException ignored) {}
        return 1;
    }

    private void runAfterClaimHook(Delivery delivery) {
        var hook = afterClaimHookForTest;
        if (hook != null) hook.accept(delivery);
    }

    /**
     * Fence a just-claimed delivery at claim time (not only at onStart):
     * bump the task record's attempt to this delivery's effective attempt
     * and stamp the new owner, CAS-guarded. Between XAUTOCLAIM transferring
     * PEL ownership and the ledger's onStart registration, the previous
     * owner could otherwise still settle with its stale attempt — the
     * record would not learn about the reclaim until too late. Terminal
     * records are left untouched (onStart fencing discards the delivery).
     */
    private void fenceClaim(Jedis jedis, Delivery delivery) {
        int effective = Math.max(delivery.envelope().attempt(), delivery.deliveryCount());
        // Single-roundtrip Lua CAS: WATCH/MULTI on the shared tasks hash
        // would conflict constantly under concurrent load (every apply
        // touches it) and stall claim() in retries.
        String script = """
                local raw = redis.call('HGET', KEYS[1], ARGV[1])
                if not raw then return 0 end
                local rec = cjson.decode(raw)
                local st = tostring(rec.state or '')
                if st == 'SUCCEEDED' or st == 'FAILED' or st == 'CANCELLED' or st == 'DEAD_LETTERED' then return 0 end
                if tonumber(rec.attempt or 0) >= tonumber(ARGV[2]) then return 0 end
                rec.attempt = tonumber(ARGV[2])
                rec.owner = ARGV[3]
                redis.call('HSET', KEYS[1], ARGV[1], cjson.encode(rec))
                return 1
                """;
        try {
            jedis.eval(script, List.of(tasksKey(delivery.envelope().forkId())),
                    List.of(delivery.envelope().taskId().value(),
                            Integer.toString(effective), delivery.consumerId()));
        } catch (redis.clients.jedis.exceptions.JedisConnectionException e) {
            // Broken connection (e.g. stale pooled socket after broker
            // restart): let withJedis destroy it and the caller retry on a
            // fresh connection. Swallowing here would return the dead
            // connection to the pool as healthy and wedge recovery.
            throw e;
        } catch (RuntimeException e) {
            // Best-effort fence for other failures: must never lose the
            // delivery — in particular it must not fall into the claim
            // path's poison handling. onStart fencing still applies.
        }
    }

    /** Current PEL owner of a stream entry, or null when not pending. */
    private String pendingOwner(Jedis jedis, String lane, String entryId) {
        try {
            var pending = jedis.xpending(lane, config.consumerGroup(),
                    XPendingParams.xPendingParams(entryId, entryId, 1));
            if (pending != null && !pending.isEmpty()) return pending.get(0).getConsumerName();
        } catch (RuntimeException ignored) {}
        return null;
    }

    private String laneOf(Envelope env) {
        return streamKey(env.priority() == null ? Priority.NORMAL : env.priority());
    }

    @Override
    public void renew(Delivery delivery) {
        withJedis(jedis -> {
            // Only the current PEL owner may refresh the lease idle timer;
            // XCLAIM with min-idle 0 would otherwise steal the entry back
            // from a consumer that legitimately reclaimed it.
            String owner = pendingOwner(jedis, laneOf(delivery.envelope()), delivery.deliveryId());
            if (delivery.consumerId().equals(owner)) {
                jedis.xclaim(laneOf(delivery.envelope()), config.consumerGroup(), delivery.consumerId(), 0,
                        XClaimParams.xClaimParams(), new StreamEntryID(delivery.deliveryId()));
            }
            return null;
        });
    }

    @Override
    public void ack(Delivery delivery) {
        withJedis(jedis -> {
            // XACK removes the PEL entry regardless of caller: a stale owner
            // acking its discarded delivery must not delete the entry the
            // new owner is about to execute (it would never be redelivered).
            String owner = pendingOwner(jedis, laneOf(delivery.envelope()), delivery.deliveryId());
            if (owner == null || delivery.consumerId().equals(owner)) {
                jedis.xack(laneOf(delivery.envelope()), config.consumerGroup(), new StreamEntryID(delivery.deliveryId()));
            }
            return null;
        });
    }

    @Override
    public void nack(Delivery delivery, NackAction action) {
        ack(delivery);
        if (action == NackAction.RETRY) {
            schedule(delivery.envelope(), Instant.now());
        } else {
            Map<String, String> fields = toFields(delivery.envelope());
            fields.put("errorCode", "NACK");
            fields.put("errorMessage", "dead-lettered via nack");
            withJedis(jedis -> { jedis.xadd(dlqKey(), StreamEntryID.NEW_ENTRY, fields); return null; });
        }
    }

    @Override
    public BrokerStatus status() {
        return withJedis(jedis -> {
            long ready = 0, inFlight = 0;
            for (Priority lane : Priority.values()) {
                String key = streamKey(lane);
                try {
                    var groups = jedis.xinfoGroups(key);
                    boolean groupFound = false;
                    for (var g : groups) {
                        if (config.consumerGroup().equals(g.getName())) {
                            groupFound = true;
                            Object lag = g.getGroupInfo().get("lag");
                            ready += lag instanceof Number n ? n.longValue()
                                    : Math.max(0, jedis.xlen(key) - g.getPending());
                            inFlight += g.getPending();
                        }
                    }
                    if (!groupFound) {
                        // No group yet: every entry is deliverable once the group starts at 0.
                        // (Without this fallback ready stays 0 and no worker is ever spawned.)
                        ready += jedis.xlen(key);
                    }
                } catch (JedisDataException ignored) {
                    // stream/group not created yet: contributes zero
                }
            }
            long delayed = jedis.zcard(delayedKey());
            long dead = jedis.exists(dlqKey()) ? jedis.xlen(dlqKey()) : 0;
            return new BrokerStatus(config.queue(), ready, inFlight, delayed, dead);
        });
    }

    // --- envelope field encoding ---
    private Map<String, String> toFields(Envelope env) {
        Map<String, String> f = new LinkedHashMap<>();
        f.put("taskId", env.taskId().value());
        f.put("forkId", env.forkId().value());
        f.put("typeId", env.typeId());
        f.put("sequence", Long.toString(env.sequence()));
        f.put("attempt", Integer.toString(env.attempt()));
        f.put("priority", (env.priority() == null ? Priority.NORMAL : env.priority()).name());
        Class<?> inType = inputTypes.get(env.typeId());
        if (inType == null) throw new IllegalStateException("unknown input type: " + env.typeId());
        byte[] payloadBytes = env.payload() == null ? new byte[0] : codec.encode(env.payload(), (Class) inType);
        f.put("payloadB64", Base64.getEncoder().encodeToString(payloadBytes));
        var rp = env.retryPolicy();
        f.put("retryPolicy", rp == null ? "" : rp.maxAttempts() + "|" + rp.baseDelay().toMillis()
                + "|" + rp.multiplier() + "|" + rp.maxDelay().toMillis());
        f.put("idempotencyKey", env.idempotencyKey() == null ? "" : env.idempotencyKey());
        f.put("deadlineMs", env.deadline() == null ? "-1" : Long.toString(env.deadline().toEpochMilli()));
        f.put("submittedAtMs", Long.toString(env.submittedAt().toEpochMilli()));
        f.put("traceparent", env.traceparent() == null ? "" : env.traceparent());
        f.put("routeRuleId", env.route() == null ? "" : env.route().ruleId());
        f.put("routeTarget", env.route() == null ? "" : env.route().targetQueue());
        f.put("routeAtMs", env.route() == null ? "-1" : Long.toString(env.route().evaluatedAt().toEpochMilli()));
        try { f.put("tagsJson", json.writeValueAsString(env.tags())); }
        catch (RuntimeException e) { throw new IllegalStateException("tags encoding failed", e); }
        return f;
    }

    private RouteDecision decodeRouteFromFields(Map<String, String> f) {
        String ruleId = f.getOrDefault("routeRuleId", "");
        if (ruleId.isEmpty()) return null;
        long at = Long.parseLong(f.getOrDefault("routeAtMs", "-1"));
        return new RouteDecision(ruleId,
                f.getOrDefault("routeTarget", ""), at < 0 ? null : Instant.ofEpochMilli(at));
    }

    private Envelope fromFields(Map<String, String> f) {
        String typeId = f.get("typeId");
        Class<?> inType = inputTypes.get(typeId);
        if (inType == null) throw new IllegalArgumentException("unknown typeId: " + typeId);
        String b64 = f.getOrDefault("payloadB64", "");
        Object payload = b64.isEmpty() ? null : codec.decode(Base64.getDecoder().decode(b64), (Class) inType);
        RetryPolicy rp = null;
        String rpStr = f.getOrDefault("retryPolicy", "");
        if (!rpStr.isEmpty()) {
            String[] parts = rpStr.split("\\|", -1);
            rp = new RetryPolicy(Integer.parseInt(parts[0]), Duration.ofMillis(Long.parseLong(parts[1])),
                    Double.parseDouble(parts[2]), Duration.ofMillis(Long.parseLong(parts[3])));
        }
        Map<String, String> tags = Map.of();
        String tagsJson = f.getOrDefault("tagsJson", "{}");
        try { tags = json.readValue(tagsJson, new TypeReference<Map<String, String>>() {}); }
        catch (RuntimeException e) { throw new IllegalArgumentException("bad tagsJson", e); }
        long deadlineMs = Long.parseLong(f.getOrDefault("deadlineMs", "-1"));
        String trace = f.getOrDefault("traceparent", "");
        Priority prio = Priority.valueOf(f.getOrDefault("priority", "NORMAL"));
        String idem = f.getOrDefault("idempotencyKey", "");
        return new Envelope(
                TaskId.of(f.get("taskId")), ForkId.of(f.get("forkId")), typeId,
                Long.parseLong(f.get("sequence")), Integer.parseInt(f.get("attempt")),
                payload, rp, idem.isEmpty() ? null : idem, prio,
                deadlineMs < 0 ? null : Instant.ofEpochMilli(deadlineMs),
                tags, Instant.ofEpochMilli(Long.parseLong(f.get("submittedAtMs"))),
                trace.isEmpty() ? null : trace,
                decodeRouteFromFields(f));
    }

    private void deadLetterRaw(Jedis jedis, StreamEntry entry) {
        Map<String, String> fields = new LinkedHashMap<>(entry.getFields());
        fields.put("errorCode", "POISON");
        fields.put("errorMessage", "undecodable or unknown-type delivery");
        fields.put("deadAtMs", Long.toString(System.currentTimeMillis()));
        jedis.xadd(dlqKey(), StreamEntryID.NEW_ENTRY, fields);
    }

    // --- delayed scheduling + promotion ---
    private String delayId(Envelope env) { return env.taskId().value() + ":" + env.attempt(); }

    @Override
    public void schedule(Envelope envelope, Instant dueAt) {
        Map<String, String> fields = toFields(envelope);
        String fieldsJson;
        try { fieldsJson = json.writeValueAsString(fields); }
        catch (RuntimeException e) { throw new IllegalStateException("delayed envelope encoding failed", e); }
        String delayId = delayId(envelope);
        withJedis(jedis -> {
            jedis.zadd(delayedKey(), dueAt.toEpochMilli(), delayId);
            jedis.hset(delayedDataKey(), delayId, fieldsJson);
            return null;
        });
    }

    private static final String PROMOTE_LUA = """
            local ids = redis.call('ZRANGEBYSCORE', KEYS[1], '-inf', ARGV[1], 'LIMIT', 0, 50)
            local promoted = 0
            for _, id in ipairs(ids) do
              local raw = redis.call('HGET', KEYS[2], id)
              if raw then
                local env = cjson.decode(raw)
                local fields = env.fields or env
                local stream = KEYS[4]
                if fields.priority == 'HIGH' then stream = KEYS[3]
                elseif fields.priority == 'LOW' then stream = KEYS[5] end
                local args = {}
                for k, v in pairs(fields) do table.insert(args, k); table.insert(args, v) end
                redis.call('XADD', stream, '*', unpack(args))
                redis.call('HDEL', KEYS[2], id)
                promoted = promoted + 1
              end
              redis.call('ZREM', KEYS[1], id)
            end
            return promoted
            """;

    private void startPromotionLoop() {
        promotionThread = Thread.ofVirtual().name("taskengine-redis-promoter-" + config.queue()).start(() -> {
            while (!closed.get()) {
                try {
                    long promoted = withJedis(jedis -> {
                        Object r = jedis.eval(PROMOTE_LUA,
                                List.of(delayedKey(), delayedDataKey(), streamKey(Priority.HIGH),
                                        streamKey(Priority.NORMAL), streamKey(Priority.LOW)),
                                List.of(Long.toString(System.currentTimeMillis())));
                        long promotedCount = r instanceof Number n ? n.longValue() : 0L;
                        return promotedCount;
                    });
                    if (promoted == 0) Thread.sleep(Math.max(10, config.promotionInterval().toMillis()));
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                    break;
                } catch (RuntimeException e) {
                    if (!closed.get()) {
                        try { Thread.sleep(200); } catch (InterruptedException ie) { Thread.currentThread().interrupt(); break; }
                    }
                }
            }
        });
    }

    // --- apply: one generated Lua script per plan (atomic, version-guarded) ---
    @Override
    public ApplyResult apply(TransitionPlan plan) {
        return withJedis(jedis -> {
            List<String> keys = List.of(forkHash(plan.fork()), tasksKey(plan.fork()), resultsKey(plan.fork()),
                    childrenKey(plan.fork()), streamKey(Priority.HIGH), streamKey(Priority.NORMAL),
                    streamKey(Priority.LOW), delayedKey(), delayedDataKey(), dlqKey(), metaKey(), outboxKey());
            List<String> args = new ArrayList<>();
            args.add(Long.toString(plan.expectedVersion()));                       // ARGV[1]
            args.add(plan.guard() == VersionGuard.REQUIRED ? "1" : "0"); // ARGV[2]
            long nowMs = System.currentTimeMillis();
            args.add(Long.toString(nowMs));                                        // ARGV[3]
            long retentionSec = retentionSeconds(jedis, plan);
            args.add(Long.toString(retentionSec));                                 // ARGV[4]
            args.add(base() + ":fork:" + plan.fork().value());                     // ARGV[5] channel prefix
            args.add(Long.toString(plan.sequence()));                              // ARGV[6]

            StringBuilder script = new StringBuilder();
            script.append("""
                    local cur = tonumber(redis.call('HGET', KEYS[1], 'version') or '0')
                    if ARGV[2] == '1' and cur ~= tonumber(ARGV[1]) then return redis.error_reply('CONFLICT') end
                    local becameTerminal = 0
                    """);
            // Pre-read prev task record (for merge + checks)
            TaskRecord prevRecord = null;
            for (var m : plan.mutations()) {
                if (m instanceof TransitionPlan.Mutation.SetTask st) {
                    String raw = jedis.hget(tasksKey(plan.fork()), st.task().value());
                    if (raw != null) prevRecord = decodeTaskRecord(st.task().value(), raw);
                    break;
                }
            }
            // Prechecks (before any mutation)
            for (var mutation : plan.mutations()) {
                if (mutation instanceof TransitionPlan.Mutation.SetTask st) {
                    int prevAttempt = prevRecord != null ? prevRecord.attempt() : -1;
                    String prevState = prevRecord != null ? prevRecord.state().name() : "";
                    int i1 = args.size() + 1;
                    args.add(st.task().value());
                    args.add(Integer.toString(prevAttempt));
                    args.add(prevState);
                    script.append("do local _r = redis.call('HGET', KEYS[2], ARGV[").append(i1).append("])\n")
                          .append("if ARGV[").append(i1 + 2).append("] ~= '' then\n")
                          .append("  if not _r then return redis.error_reply('CONFLICT') end\n")
                          .append("  local _d = cjson.decode(_r)\n")
                          .append("  if tonumber(_d.attempt or -1) ~= tonumber(ARGV[").append(i1 + 1).append("]) then return redis.error_reply('CONFLICT') end\n")
                          .append("  if tostring(_d.state) ~= ARGV[").append(i1 + 2).append("] then return redis.error_reply('CONFLICT') end\n")
                          .append("end end\n");
                }
            }
            List<TaskRecord> cancelCandidates = List.of();
            boolean hasCancel = plan.mutations().stream()
                    .anyMatch(m -> m instanceof TransitionPlan.Mutation.CancelSubtree);
            if (hasCancel) {
                cancelCandidates = jedis.hgetAll(tasksKey(plan.fork())).entrySet().stream()
                        .filter(e -> !e.getKey().startsWith("_idem:"))
                        .map(e -> decodeTaskRecord(e.getKey(), e.getValue()))
                        .toList();
            }
            for (var mutation : plan.mutations()) {
                appendMutationScript(script, args, plan, mutation, prevRecord, nowMs, cancelCandidates);
            }
            script.append("""
                    local st = redis.call('HGET', KEYS[1], 'state')
                    local pend = tonumber(redis.call('HGET', KEYS[1], 'pending') or '0')
                    if st == 'SEALED' and pend == 0 then
                      redis.call('HSET', KEYS[1], 'state', 'DONE')
                      redis.call('HSET', KEYS[1], 'settledAtMs', ARGV[3])
                      st = 'DONE'
                      becameTerminal = 1
                    end
                    local nv = redis.call('HINCRBY', KEYS[1], 'version', 1)
                    if becameTerminal == 1 or st == 'DONE' or st == 'CANCELLED' then
                      redis.call('EXPIRE', KEYS[1], ARGV[4])
                      redis.call('EXPIRE', KEYS[2], ARGV[4])
                      redis.call('EXPIRE', KEYS[3], ARGV[4])
                      redis.call('EXPIRE', KEYS[4], ARGV[4])
                      redis.call('SET', KEYS[1] .. ':expired', '1', 'EX', tonumber(ARGV[4]) * 4)
                      redis.call('PUBLISH', ARGV[5] .. ':settled', 'settled')
                    end
                    return {nv, ARGV[6]}
                    """);
            Object result;
            try {
                result = jedis.eval(script.toString(), keys, args);
            } catch (JedisDataException e) {
                if (e.getMessage() != null && e.getMessage().contains("CONFLICT")) {
                    throw new ConflictException("fork " + plan.fork().value() + " version conflict");
                }
                throw e;
            }
            long newVersion = result instanceof List<?> list && !list.isEmpty() && list.get(0) instanceof Number n
                    ? n.longValue() : plan.expectedVersion() + 1;
            if (plan.criticalWrite() && config.waitReplicas() > 0) {
                Object acked = jedis.sendCommand(Protocol.Command.WAIT,
                        String.valueOf(config.waitReplicas()), String.valueOf(config.waitTimeoutMs()));
                long ackCount = acked instanceof Number n ? n.longValue() : 0;
                if (ackCount < config.waitReplicas()) {
                    throw new IllegalStateException("replication WAIT timeout: acked=" + ackCount);
                }
            }
            return new ApplyResult(newVersion, plan.sequence());
        });
    }

    private long retentionSeconds(Jedis jedis, TransitionPlan plan) {
        for (var m : plan.mutations()) {
            if (m instanceof TransitionPlan.Mutation.CreateFork c && c.spec().retention() != null) {
                return Math.max(1, c.spec().retention().toSeconds());
            }
        }
        // Non-create plans (submit/complete/…) must reuse the fork's own
        // retention recorded at creation; falling back to the 24h default here
        // would reset the TTL on every terminal apply and ignore short
        // per-fork retentions.
        String stored = jedis.hget(forkHash(plan.fork()), "retentionSec");
        if (stored != null) {
            try { return Math.max(1, Long.parseLong(stored)); } catch (NumberFormatException ignored) {}
        }
        return 24 * 3600;
    }

    private void appendMutationScript(StringBuilder script, List<String> args, TransitionPlan plan,
                                      TransitionPlan.Mutation mutation, TaskRecord prevRecord, long nowMs,
                                      List<TaskRecord> cancelCandidates) {
        if (mutation instanceof TransitionPlan.Mutation.CreateFork c) {
            Map<String, Object> fields = new LinkedHashMap<>();
            fields.put("state", "OPEN"); fields.put("version", 0);
            fields.put("submitted", 0); fields.put("pending", 0); fields.put("succeeded", 0);
            fields.put("failed", 0); fields.put("cancelled", 0); fields.put("links", 0);
            fields.put("nextSequence", 0); fields.put("maxTasks", c.spec().maxTasks());
            fields.put("resultMode", c.spec().resultMode().name());
            fields.put("retentionSec", c.spec().retention() != null
                    ? Math.max(1, c.spec().retention().toSeconds()) : 24 * 3600);
            fields.put("createdAtMs", nowMs);
            fields.put("name", c.spec().name());
            int i = args.size() + 1;
            args.add(toJson(fields));
            script.append("do local f = cjson.decode(ARGV[").append(i).append("])\n")
                  .append("for k,v in pairs(f) do redis.call('HSET', KEYS[1], k, v) end end\n");
        } else if (mutation instanceof TransitionPlan.Mutation.SetTask st) {
            TaskRecord merged = mergedRecord(st, prevRecord, plan);
            int i = args.size() + 1;
            args.add(st.task().value());
            args.add(encodeTaskRecord(merged));
            args.add(merged.state().name());
            script.append("redis.call('HSET', KEYS[2], ARGV[").append(i).append("], ARGV[").append(i + 1).append("])\n");
            if (st.state() == TaskState.SUCCEEDED || st.state() == TaskState.FAILED
                    || st.state() == TaskState.CANCELLED || st.state() == TaskState.DEAD_LETTERED) {
                script.append("redis.call('PUBLISH', ARGV[5] .. ':task:' .. ARGV[").append(i)
                      .append("] .. ':settled', ARGV[").append(i + 2).append("])\n");
            }
            if (st.state() == TaskState.QUEUED && prevRecord == null) {
                // idempotency secondary field, filled by Enqueue patch below if present
            }
        } else if (mutation instanceof TransitionPlan.Mutation.AppendResult a) {
            int i = args.size() + 1;
            args.add(resultWrapperJson(a, prevRecord));
            script.append("redis.call('RPUSH', KEYS[3], ARGV[").append(i).append("])\n");
        } else if (mutation instanceof TransitionPlan.Mutation.UpdateFork u) {
            appendUpdateFork(script, args, u);
        } else if (mutation instanceof TransitionPlan.Mutation.Enqueue e) {
            appendXadd(script, args, laneKeyIndex(e.envelope()), toFields(e.envelope()));
            int seqIdx = args.size() + 1;
            args.add(Long.toString(e.envelope().sequence()));
            script.append("redis.call('HSET', KEYS[1], 'nextSequence', ARGV[").append(seqIdx).append("])\n");
            if (e.envelope().idempotencyKey() != null) {
                int i = args.size() + 1;
                args.add("_idem:" + e.envelope().idempotencyKey());
                args.add(e.envelope().taskId().value());
                script.append("redis.call('HSET', KEYS[2], ARGV[").append(i).append("], ARGV[").append(i + 1).append("])\n");
            }
        } else if (mutation instanceof TransitionPlan.Mutation.WriteDeadLetter w) {
            Map<String, String> fields = toFields(w.envelope());
            fields.put("errorCode", w.error() == null ? "" : String.valueOf(w.error().code()));
            fields.put("errorType", w.error() == null ? "" : String.valueOf(w.error().type()));
            fields.put("errorMessage", w.error() == null ? "" : String.valueOf(w.error().message()));
            fields.put("deadAtMs", Long.toString(nowMs));
            appendXadd(script, args, 10, fields);
        } else if (mutation instanceof TransitionPlan.Mutation.AppendOutbox a) {
            int i = args.size() + 1;
            args.add(encodeOutboxEntry(a.entry()));
            script.append("redis.call('RPUSH', KEYS[12], ARGV[").append(i).append("])\n");
        } else if (mutation instanceof TransitionPlan.Mutation.ScheduleDelayed sd) {
            int i = args.size() + 1;
            args.add(delayId(sd.envelope()));
            args.add(Long.toString(sd.dueAt().toEpochMilli()));
            String fieldsJson = toJson(new LinkedHashMap<>(toFields(sd.envelope())));
            args.add(fieldsJson);
            script.append("redis.call('ZADD', KEYS[8], ARGV[").append(i + 1).append("], ARGV[").append(i).append("])\n")
                  .append("redis.call('HSET', KEYS[9], ARGV[").append(i).append("], ARGV[").append(i + 2).append("])\n");
        } else if (mutation instanceof TransitionPlan.Mutation.LinkChild l) {
            int i = args.size() + 1;
            args.add(l.child().value());
            script.append("redis.call('SADD', KEYS[4], ARGV[").append(i).append("])\n");
        } else if (mutation instanceof TransitionPlan.Mutation.CancelSubtree) {
            for (TaskRecord rec : cancelCandidates) {
                if (rec.state() == TaskState.QUEUED || rec.state() == TaskState.READY) {
                    TaskRecord updated = new TaskRecord(rec.taskId(), TaskState.CANCELLED, rec.attempt(),
                            rec.sequence(), rec.typeId(), rec.idempotencyKey(), rec.error(), null, rec.owner(),
                            rec.startedAt(), Instant.ofEpochMilli(nowMs), true, rec.route());
                    int i = args.size() + 1;
                    args.add(rec.taskId().value());
                    args.add(encodeTaskRecord(updated));
                    script.append("redis.call('HSET', KEYS[2], ARGV[").append(i).append("], ARGV[").append(i + 1).append("])\n")
                          .append("redis.call('HINCRBY', KEYS[1], 'pending', -1)\n")
                          .append("redis.call('HINCRBY', KEYS[1], 'cancelled', 1)\n");
                } else if (rec.state() == TaskState.RUNNING) {
                    TaskRecord updated = new TaskRecord(rec.taskId(), TaskState.RUNNING, rec.attempt(),
                            rec.sequence(), rec.typeId(), rec.idempotencyKey(), rec.error(), rec.visibleAt(),
                            rec.owner(), rec.startedAt(), null, true, rec.route());
                    int i = args.size() + 1;
                    args.add(rec.taskId().value());
                    args.add(encodeTaskRecord(updated));
                    script.append("redis.call('HSET', KEYS[2], ARGV[").append(i).append("], ARGV[").append(i + 1).append("])\n");
                }
            }
        }
    }

    private int laneKeyIndex(Envelope env) {
        Priority p = env.priority() == null ? Priority.NORMAL : env.priority();
        return switch (p) { case HIGH -> 5; case NORMAL -> 6; case LOW -> 7; };
    }

    private void appendXadd(StringBuilder script, List<String> args, int keyIndex, Map<String, String> fields) {
        script.append("redis.call('XADD', KEYS[").append(keyIndex).append("], '*'");
        for (Map.Entry<String, String> e : fields.entrySet()) {
            args.add(e.getKey());
            args.add(e.getValue());
            script.append(", ARGV[").append(args.size() - 1).append("], ARGV[").append(args.size()).append("]");
        }
        script.append(")\n");
    }

    private void appendUpdateFork(StringBuilder script, List<String> args, TransitionPlan.Mutation.UpdateFork u) {
        if (u.state() != null) {
            int i = args.size() + 1;
            args.add(u.state().name());
            script.append("redis.call('HSET', KEYS[1], 'state', ARGV[").append(i).append("])\n");
            if (u.state() == ForkState.DONE || u.state() == ForkState.CANCELLED) {
                script.append("becameTerminal = 1\n");
                if (u.settledAt() != null) {
                    int j = args.size() + 1;
                    args.add(Long.toString(u.settledAt().toEpochMilli()));
                    script.append("redis.call('HSET', KEYS[1], 'settledAtMs', ARGV[").append(j).append("])\n");
                }
            }
        }
        appendIncr(script, "pending", u.pendingDelta());
        appendIncr(script, "succeeded", u.succeededDelta());
        appendIncr(script, "failed", u.failedDelta());
        appendIncr(script, "cancelled", u.cancelledDelta());
        appendIncr(script, "submitted", u.submittedDelta());
        appendIncr(script, "links", u.linksDelta());
    }

    private void appendIncr(StringBuilder script, String field, long delta) {
        if (delta != 0) {
            script.append("redis.call('HINCRBY', KEYS[1], '").append(field).append("', ").append(delta).append(")\n");
        }
    }

    private TaskRecord mergedRecord(TransitionPlan.Mutation.SetTask st, TaskRecord prev, TransitionPlan plan) {
        Envelope enqueueEnv = null;
        for (var m : plan.mutations()) {
            if (m instanceof TransitionPlan.Mutation.Enqueue e) enqueueEnv = e.envelope();
        }
        long sequence = prev != null ? prev.sequence() : (enqueueEnv != null ? enqueueEnv.sequence() : 0);
        String typeId = prev != null ? prev.typeId() : (enqueueEnv != null ? enqueueEnv.typeId() : "?");
        String idem = prev != null ? prev.idempotencyKey() : (enqueueEnv != null ? enqueueEnv.idempotencyKey() : null);
        return new TaskRecord(st.task(), st.state(), st.attempt(), sequence, typeId, idem,
                st.error(), st.visibleAt(), st.owner(),
                st.startedAt() != null ? st.startedAt() : (prev != null ? prev.startedAt() : null),
                st.finishedAt(), st.cancelRequested(),
                prev != null ? prev.route() : (enqueueEnv != null ? enqueueEnv.route() : null));
    }

    private String resultWrapperJson(TransitionPlan.Mutation.AppendResult a, TaskRecord prev) {
        Class<?> resultType = prev != null ? resultTypes.get(prev.typeId()) : null;
        if (resultType == null) throw new IllegalStateException("unknown result type for task " + a.task());
        byte[] bytes = codec.encode(a.result(), (Class) resultType);
        Map<String, Object> wrapper = new LinkedHashMap<>();
        wrapper.put("seq", a.sequence());
        wrapper.put("taskId", a.task().value());
        wrapper.put("typeId", prev.typeId());
        wrapper.put("payloadB64", Base64.getEncoder().encodeToString(bytes));
        return toJson(wrapper);
    }

    private String toJson(Object value) {
        try { return json.writeValueAsString(value); }
        catch (RuntimeException e) { throw new IllegalStateException("internal json encoding failed", e); }
    }

    private String encodeOutboxEntry(OutboxEntry e) {
        Map<String, Object> m = new LinkedHashMap<>();
        m.put("entryId", e.entryId());
        m.put("sourceTask", e.sourceTask().value());
        m.put("sourceFork", e.sourceFork().value());
        m.put("typeId", e.typeId());
        Class<?> inType = inputTypes.get(e.typeId());
        String b64 = "";
        if (e.payload() != null) {
            // Cross-engine entries: the notify type may not be registered on the
            // SOURCE engine — fall back to the payload's runtime class.
            inType = inType != null ? inType : e.payload().getClass();
            b64 = Base64.getEncoder().encodeToString(codec.encode(e.payload(), (Class) inType));
            m.put("payloadClass", e.payload().getClass().getName());
        }
        m.put("payloadB64", b64);
        m.put("createdAtMs", e.createdAt().toEpochMilli());
        m.put("chainId", e.chainId() == null ? "" : e.chainId());
        return toJson(m);
    }

    @SuppressWarnings("unchecked")
    private OutboxEntry decodeOutboxEntry(String raw) {
        Map<String, Object> m = json.readValue(raw, Map.class);
        String typeId = String.valueOf(m.get("typeId"));
        Class<?> inType = inputTypes.get(typeId);
        Object payload = null;
        String b64 = String.valueOf(m.getOrDefault("payloadB64", ""));
        if (!b64.isEmpty()) {
            if (inType == null && m.containsKey("payloadClass")) {
                try { inType = Class.forName(String.valueOf(m.get("payloadClass"))); }
                catch (ClassNotFoundException ignored) {}
            }
            if (inType != null) {
                payload = codec.decode(Base64.getDecoder().decode(b64), (Class) inType);
            }
        }
        return new OutboxEntry(
                String.valueOf(m.get("entryId")),
                TaskId.of(String.valueOf(m.get("sourceTask"))),
                ForkId.of(String.valueOf(m.get("sourceFork"))),
                typeId, payload,
                Instant.ofEpochMilli(((Number) m.getOrDefault("createdAtMs", 0)).longValue()),
                emptyToNull(String.valueOf(m.getOrDefault("chainId", ""))));
    }

    @Override
    public List<OutboxEntry> pollOutbox(int limit) {
        if (limit <= 0) return List.of();
        return withJedis(jedis -> jedis.lrange(outboxKey(), 0, limit - 1L).stream()
                .map(this::decodeOutboxEntry).toList());
    }

    @Override
    public void markOutboxSent(Collection<String> entryIds) {
        withJedis(jedis -> {
            for (String id : entryIds) {
                for (String raw : jedis.lrange(outboxKey(), 0, -1)) {
                    // Exact entryId match: a substring scan can hit another
                    // entry whose fields (e.g. chainId) merely quote this id.
                    if (id.equals(decodeOutboxEntry(raw).entryId())) {
                        jedis.lrem(outboxKey(), 1, raw);
                        break;
                    }
                }
            }
            return null;
        });
    }

    @Override
    public List<DeadLetterEntry> listDeadLetters(int limit) {
        if (limit <= 0) return List.of();
        return withJedis(jedis -> jedis.xrange(dlqKey(), StreamEntryID.MINIMUM_ID, StreamEntryID.MAXIMUM_ID, limit)
                .stream()
                .map(entry -> {
                    var f = entry.getFields();
                    var error = new TaskError(
                            emptyToNull(f.getOrDefault("errorCode", "")),
                            emptyToNull(f.getOrDefault("errorType", "")),
                            emptyToNull(f.getOrDefault("errorMessage", "")),
                            false, null);
                    long deadMs = f.containsKey("deadAtMs") ? Long.parseLong(f.get("deadAtMs")) : System.currentTimeMillis();
                    Envelope env;
                    try {
                        env = fromFields(f);
                    } catch (RuntimeException undecodable) {
                        // Poison entries (deadLetterRaw) carry undecodable payloads by
                        // definition; listing must still surface them, with null payload.
                        var copy = new LinkedHashMap<>(f);
                        copy.put("payloadB64", "");
                        env = fromFields(copy);
                    }
                    return new DeadLetterEntry(
                            env, error, Instant.ofEpochMilli(deadMs));
                })
                .toList());
    }

    /** Finds the DLQ stream entry carrying {@code taskId} (scans in batches), or null. */
    private StreamEntry findDlqEntry(Jedis jedis, String taskId) {
        String lastId = "0";
        while (true) {
            var batch = jedis.xrange(dlqKey(), lastId, "+", 200);
            if (batch == null || batch.isEmpty()) return null;
            for (var entry : batch) {
                if (taskId.equals(entry.getFields().get("taskId"))) return entry;
            }
            if (batch.size() < 200) return null;
            lastId = "(" + batch.get(batch.size() - 1).getID().toString();
        }
    }

    @Override
    public boolean removeDeadLetter(io.github.invince.taskengine.model.TaskId taskId) {
        return withJedis(jedis -> {
            var found = findDlqEntry(jedis, taskId.value());
            if (found == null) return false;
            jedis.xdel(dlqKey(), found.getID());
            return true;
        });
    }

    @Override
    public boolean discardDeadLetter(DeadLetterEntry entry, String reason) {
        return withJedis(jedis -> {
            var found = findDlqEntry(jedis, entry.envelope().taskId().value());
            if (found == null) return false;
            var fields = new LinkedHashMap<>(found.getFields());
            fields.put("discardReason", reason == null ? "" : reason);
            fields.put("discardedAtMs", Long.toString(System.currentTimeMillis()));
            jedis.xadd(discardedDlqKey(), StreamEntryID.NEW_ENTRY, fields);
            jedis.xdel(dlqKey(), found.getID());
            return true;
        });
    }

    @Override
    public List<io.github.invince.taskengine.model.DiscardedDeadLetter> listDiscardedDeadLetters(int limit) {
        if (limit <= 0) return List.of();
        return withJedis(jedis -> jedis.xrange(discardedDlqKey(), StreamEntryID.MINIMUM_ID, StreamEntryID.MAXIMUM_ID, limit)
                .stream()
                .map(entry -> {
                    var f = entry.getFields();
                    var error = new TaskError(
                            emptyToNull(f.getOrDefault("errorCode", "")),
                            emptyToNull(f.getOrDefault("errorType", "")),
                            emptyToNull(f.getOrDefault("errorMessage", "")),
                            false, null);
                    long deadMs = f.containsKey("deadAtMs") ? Long.parseLong(f.get("deadAtMs")) : System.currentTimeMillis();
                    long discardedMs = f.containsKey("discardedAtMs") ? Long.parseLong(f.get("discardedAtMs")) : deadMs;
                    Envelope env;
                    try {
                        env = fromFields(f);
                    } catch (RuntimeException undecodable) {
                        var copy = new LinkedHashMap<>(f);
                        copy.put("payloadB64", "");
                        env = fromFields(copy);
                    }
                    return new io.github.invince.taskengine.model.DiscardedDeadLetter(
                            new DeadLetterEntry(env, error, Instant.ofEpochMilli(deadMs)),
                            f.getOrDefault("discardReason", ""),
                            Instant.ofEpochMilli(discardedMs));
                })
                .toList());
    }

    private String encodeTaskRecord(TaskRecord r) {
        Map<String, Object> m = new LinkedHashMap<>();
        m.put("state", r.state().name());
        m.put("attempt", r.attempt());
        m.put("sequence", r.sequence());
        m.put("typeId", r.typeId());
        m.put("idemKey", r.idempotencyKey() == null ? "" : r.idempotencyKey());
        m.put("errorCode", r.error() == null || r.error().code() == null ? "" : r.error().code());
        m.put("errorType", r.error() == null || r.error().type() == null ? "" : r.error().type());
        m.put("errorMessage", r.error() == null || r.error().message() == null ? "" : r.error().message());
        m.put("errorRetryable", r.error() != null && r.error().retryable() ? 1 : 0);
        m.put("errorStack", r.error() == null || r.error().stackTrace() == null ? "" : r.error().stackTrace());
        m.put("visibleAtMs", r.visibleAt() == null ? -1 : r.visibleAt().toEpochMilli());
        m.put("owner", r.owner() == null ? "" : r.owner());
        m.put("startedAtMs", r.startedAt() == null ? -1 : r.startedAt().toEpochMilli());
        m.put("finishedAtMs", r.finishedAt() == null ? -1 : r.finishedAt().toEpochMilli());
        m.put("cancelRequested", r.cancelRequested() ? 1 : 0);
        m.put("routeRuleId", r.route() == null ? "" : r.route().ruleId());
        m.put("routeTarget", r.route() == null ? "" : r.route().targetQueue());
        m.put("routeAtMs", r.route() == null ? -1 : r.route().evaluatedAt().toEpochMilli());
        return toJson(m);
    }

    private TaskRecord decodeTaskRecord(String taskIdStr, String jsonStr) {
        try {
            Map<String, Object> m = json.readValue(jsonStr, new TypeReference<Map<String, Object>>() {});
            return new TaskRecord(TaskId.of(taskIdStr),
                    TaskState.valueOf(String.valueOf(m.get("state"))),
                    num(m.get("attempt")).intValue(),
                    num(m.get("sequence")).longValue(),
                    String.valueOf(m.getOrDefault("typeId", "?")),
                    emptyToNull(String.valueOf(m.getOrDefault("idemKey", ""))),
                    decodeTaskError(m),
                    epochOrNull(num(m.get("visibleAtMs"))),
                    emptyToNull(String.valueOf(m.getOrDefault("owner", ""))),
                    epochOrNull(num(m.get("startedAtMs"))),
                    epochOrNull(num(m.get("finishedAtMs"))),
                    num(m.getOrDefault("cancelRequested", 0)).intValue() == 1,
                    decodeRoute(m));
        } catch (RuntimeException e) {
            throw new IllegalStateException("task record decode failed for " + taskIdStr, e);
        }
    }

    private RouteDecision decodeRoute(Map<String, Object> m) {
        String ruleId = emptyToNull(String.valueOf(m.getOrDefault("routeRuleId", "")));
        if (ruleId == null) return null;
        return new RouteDecision(ruleId,
                String.valueOf(m.getOrDefault("routeTarget", "")),
                epochOrNull(num(m.getOrDefault("routeAtMs", -1))));
    }

    private TaskError decodeTaskError(Map<String, Object> m) {
        String type = emptyToNull(String.valueOf(m.getOrDefault("errorType", "")));
        if (type == null) return null;
        return new TaskError(emptyToNull(String.valueOf(m.getOrDefault("errorCode", ""))), type,
                emptyToNull(String.valueOf(m.getOrDefault("errorMessage", ""))),
                num(m.getOrDefault("errorRetryable", 0)).intValue() == 1,
                emptyToNull(String.valueOf(m.getOrDefault("errorStack", ""))));
    }

    private static Number num(Object o) { return o instanceof Number n ? n : java.math.BigInteger.ZERO; }
    private static String emptyToNull(String s) { return s == null || s.isEmpty() ? null : s; }
    private static Instant epochOrNull(Number n) { long v = n == null ? -1 : n.longValue(); return v < 0 ? null : Instant.ofEpochMilli(v); }

    // snapshot / results / fingerprint
    @Override
    public ForkSnapshot snapshot(ForkId fork, SnapshotProjection projection) {
        return withJedis(jedis -> {
            Map<String, String> head = jedis.hgetAll(forkHash(fork));
            if (head.isEmpty()) {
                // Fork hash expired: report EXPIRED (via tombstone) instead of
                // looking like a never-created OPEN fork, so join can return
                // EXPIRED per docs/08 A16 instead of timing out.
                if (jedis.exists(forkHash(fork) + ":expired")) {
                    return new ForkSnapshot(fork, 0, ForkState.EXPIRED, 0, 0, 0, 0, 0, 0, 0,
                            Integer.MAX_VALUE, ResultMode.AGGREGATE, null, null, null, Map.of(), Set.of());
                }
                return ForkSnapshot.empty(fork);
            }
            Map<TaskId, TaskRecord> tasks = readTasks(jedis, fork, projection);
            Set<ForkId> children = projection.includeChildren()
                    ? jedis.smembers(childrenKey(fork)).stream().map(ForkId::of).collect(java.util.stream.Collectors.toSet())
                    : Set.of();
            return new ForkSnapshot(fork,
                    parseLong(head.get("version")), ForkState.valueOf(head.getOrDefault("state", "OPEN")),
                    parseLong(head.get("submitted")), parseLong(head.get("pending")),
                    parseLong(head.get("succeeded")), parseLong(head.get("failed")),
                    parseLong(head.get("cancelled")), parseLong(head.get("links")),
                    parseLong(head.get("nextSequence")),
                    (int) parseLong(head.getOrDefault("maxTasks", String.valueOf(Integer.MAX_VALUE))),
                    ResultMode.valueOf(head.getOrDefault("resultMode", "AGGREGATE")),
                    epochOrNullStr(head.get("createdAtMs")), epochOrNullStr(head.get("settledAtMs")),
                    head.get("parent") == null || head.get("parent").isEmpty() ? null : ForkId.of(head.get("parent")),
                    tasks, children);
        });
    }

    private Map<TaskId, TaskRecord> readTasks(Jedis jedis, ForkId fork, SnapshotProjection projection) {
        Map<TaskId, TaskRecord> out = new HashMap<>();
        if (projection.tasks() == null && projection.idempotencyKeys() == null) {
            for (Map.Entry<String, String> e : jedis.hgetAll(tasksKey(fork)).entrySet()) {
                if (!e.getKey().startsWith("_idem:")) {
                    out.put(TaskId.of(e.getKey()), decodeTaskRecord(e.getKey(), e.getValue()));
                }
            }
            return out;
        }
        List<String> fields = new ArrayList<>();
        if (projection.tasks() != null) for (TaskId id : projection.tasks()) fields.add(id.value());
        if (projection.idempotencyKeys() != null) {
            for (String key : projection.idempotencyKeys()) {
                String taskId = jedis.hget(tasksKey(fork), "_idem:" + key);
                if (taskId != null) fields.add(taskId);
            }
        }
        if (!fields.isEmpty()) {
            List<String> values = jedis.hmget(tasksKey(fork), fields.toArray(new String[0]));
            for (int i = 0; i < fields.size(); i++) {
                String raw = values.get(i);
                if (raw != null) out.put(TaskId.of(fields.get(i)), decodeTaskRecord(fields.get(i), raw));
            }
        }
        return out;
    }

    private static long parseLong(String s) { return s == null ? 0 : Long.parseLong(s); }
    private static Instant epochOrNullStr(String s) {
        if (s == null || s.isEmpty()) return null;
        long v = Long.parseLong(s);
        return v < 0 ? null : Instant.ofEpochMilli(v);
    }

    @Override
    public List<EncodedResult> results(ForkId fork, long afterSequence, int limit) {
        return withJedis(jedis -> {
            List<EncodedResult> out = new ArrayList<>();
            long start = 0;
            while (out.size() < limit) {
                List<String> batch = jedis.lrange(resultsKey(fork), start, start + 999);
                if (batch.isEmpty()) break;
                for (String raw : batch) {
                    Map<String, Object> wrapper;
                    try { wrapper = json.readValue(raw, new TypeReference<Map<String, Object>>() {}); }
                    catch (RuntimeException e) { continue; }
                    long seq = num(wrapper.get("seq")).longValue();
                    if (seq <= afterSequence) continue;
                    String typeId = String.valueOf(wrapper.get("typeId"));
                    Class<?> resultType = resultTypes.get(typeId);
                    Object value = resultType == null ? null
                            : codec.decode(Base64.getDecoder().decode(String.valueOf(wrapper.get("payloadB64"))), (Class) resultType);
                    out.add(new EncodedResult(seq, TaskId.of(String.valueOf(wrapper.get("taskId"))), typeId, value));
                    if (out.size() >= limit) break;
                }
                if (batch.size() < 1000) break;
                start += batch.size();
            }
            out.sort(Comparator.comparingLong(EncodedResult::sequence));
            return out;
        });
    }

    @Override
    public Optional<String> queueFingerprint() {
        return withJedis(jedis -> Optional.ofNullable(jedis.hget(metaKey(), "fingerprint")));
    }

    @Override
    public boolean storeQueueFingerprint(String fingerprint, boolean overwriteIfNewerSchema) {
        return withJedis(jedis -> {
            String existing = jedis.hget(metaKey(), "fingerprint");
            if (existing == null) {
                jedis.hset(metaKey(), "fingerprint", fingerprint);
                return true;
            }
            if (overwriteIfNewerSchema && schemaOf(fingerprint) > schemaOf(existing)) {
                jedis.hset(metaKey(), "fingerprint", fingerprint);
                return true;
            }
            return false;
        });
    }

    private static int schemaOf(String fp) {
        int colon = fp.indexOf(':');
        if (!fp.startsWith("v") || colon < 0) return 0;
        try { return Integer.parseInt(fp.substring(1, colon)); } catch (NumberFormatException e) { return 0; }
    }
    @Override public void close() {
        if (closed.compareAndSet(false, true)) {
            if (promotionThread != null) promotionThread.interrupt();
            if (ownPool) pool.close();
        }
    }
    @Override public TaskBackendCapabilities capabilities() { return new TaskBackendCapabilities(true, true); }

    /**
     * Workers, submitters, the lease renewer, the delay-promotion loop and
     * snapshot readers all borrow from this one Jedis pool. If maxTotal cannot
     * cover the engine's worker slots plus headroom, borrows queue up, leases
     * lapse while the renewer waits for a connection, and reclaim storms /
     * stalled forks follow (observed at concurrency 8 with the Jedis default
     * pool of 8). Warn at startup instead of failing obscurely under load.
     */
    @Override
    public List<String> startupWarnings(int maxSlots) {
        int poolMax;
        if (pool instanceof org.apache.commons.pool2.impl.GenericObjectPool<?> generic) {
            poolMax = generic.getMaxTotal();
        } else {
            return List.of();
        }
        if (poolMax <= 0) return List.of();
        if (maxSlots < 0) {
            return List.of("engine concurrency is unbounded (maxSlots<0) but Redis pool maxTotal=" + poolMax
                    + ": worker/submitter/renewer borrows share this pool and can starve each other;"
                    + " set a bounded maxSlots and a JedisPoolConfig maxTotal >= maxSlots + 8");
        }
        int needed = maxSlots + 8;
        if (poolMax < needed) {
            return List.of("Redis pool maxTotal=" + poolMax + " < engine maxSlots=" + maxSlots
                    + " + headroom 8: workers, submitters, renewer and promotion share this pool;"
                    + " too small causes borrow starvation, lease lapse and reclaim storms."
                    + " Increase JedisPoolConfig maxTotal to at least " + needed);
        }
        return List.of();
    }
}

