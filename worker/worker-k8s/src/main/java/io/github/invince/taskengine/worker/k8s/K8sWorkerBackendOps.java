package io.github.invince.taskengine.worker.k8s;

import io.fabric8.kubernetes.api.model.Container;
import io.fabric8.kubernetes.api.model.ContainerBuilder;
import io.fabric8.kubernetes.api.model.EnvVar;
import io.fabric8.kubernetes.api.model.ObjectMeta;
import io.fabric8.kubernetes.api.model.ObjectMetaBuilder;
import io.fabric8.kubernetes.api.model.PodSpec;
import io.fabric8.kubernetes.api.model.PodSpecBuilder;
import io.fabric8.kubernetes.api.model.PodTemplateSpec;
import io.fabric8.kubernetes.api.model.PodTemplateSpecBuilder;
import io.fabric8.kubernetes.api.model.batch.v1.Job;
import io.fabric8.kubernetes.api.model.batch.v1.JobBuilder;
import io.fabric8.kubernetes.api.model.batch.v1.JobSpecBuilder;
import io.fabric8.kubernetes.client.KubernetesClient;
import io.fabric8.kubernetes.client.KubernetesClientBuilder;
import io.fabric8.kubernetes.client.utils.KubernetesSerialization;
import io.github.invince.taskengine.model.StopMode;
import io.github.invince.taskengine.spi.WorkerBackendCapabilities;
import io.github.invince.taskengine.spi.WorkerBackendOps;
import io.github.invince.taskengine.spi.WorkerHandle;
import io.github.invince.taskengine.spi.WorkerInfo;
import io.github.invince.taskengine.model.WorkerKind;
import io.github.invince.taskengine.spi.WorkerQuery;
import io.github.invince.taskengine.spi.WorkerSpec;
import io.github.invince.taskengine.model.WorkerState;
import io.github.invince.taskengine.spi.WorkerStats;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.time.Instant;
import java.util.ArrayList;
import java.util.HexFormat;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.UUID;

/**
 * Kubernetes worker provisioning: one Job per worker unit for both kinds.
 * PERMANENT workers loop-claim inside their pod; ONESHOT workers drain and
 * exit. stop() deletes the exact Job, so individual workers are precisely
 * controllable (no Deployment replica ambiguity).
 */
public final class K8sWorkerBackendOps implements WorkerBackendOps {

    private final JobApi api;
    private final K8sWorkerConfig config;
    private final boolean ownClient;
    private KubernetesClient ownedClient;

    public K8sWorkerBackendOps(KubernetesClient client, K8sWorkerConfig config) {
        this(new Fabric8JobApi(client, config.namespace()), config, false, null);
    }

    private K8sWorkerBackendOps(JobApi api, K8sWorkerConfig config, boolean ownClient,
                                KubernetesClient owned) {
        this.api = api;
        this.config = config;
        this.ownClient = ownClient;
        this.ownedClient = owned;
    }

    /** Creates a backend with its own fabric8 client (from in-cluster/kubeconfig resolution). */
    public static K8sWorkerBackendOps create(K8sWorkerConfig config) {
        KubernetesClient client = new KubernetesClientBuilder().build();
        return new K8sWorkerBackendOps(new Fabric8JobApi(client, config.namespace()), config, true, client);
    }

    K8sWorkerBackendOps(JobApi api, K8sWorkerConfig config) {
        this(api, config, false, null);
    }

    @Override
    public WorkerHandle spawn(WorkerSpec spec, Runnable workerMain) {
        // workerMain is intentionally ignored in cluster mode: the pod runs the
        // worker program from spec.config / template defaults instead.
        String jobName = jobNameOf(spec);
        Job existing = api.getJob(jobName);
        if (existing != null && !matchesSpec(existing, spec)) {
            // Same idempotency key reused for a different queue/kind: the
            // key-derived name collides with the other queue's Job. Disambiguate
            // deterministically so both workers coexist under their own labels.
            jobName = disambiguatedName(jobName, spec);
            existing = api.getJob(jobName);
        }
        if (existing != null) {
            return new WorkerHandle(jobName, spec.kind(), spec.queue());
        }
        Job created = api.createJob(buildJob(jobName, spec));
        String name = created != null && created.getMetadata() != null
                ? created.getMetadata().getName() : jobName;
        return new WorkerHandle(name, spec.kind(), spec.queue());
    }

    @Override
    public void stop(WorkerHandle handle, StopMode mode) {
        long grace = mode == StopMode.ABORT ? 0 : config.terminationGracePeriodSeconds();
        api.deleteJob(handle.id(), grace);
    }

    @Override
    public List<WorkerInfo> list(WorkerQuery query) {
        Map<String, String> selector = new LinkedHashMap<>();
        if (query.queue() != null) selector.put("iw2-queue", sanitizeLabelValue(query.queue()));
        if (query.kind() != null) selector.put("iw2-kind", query.kind().name().toLowerCase(Locale.ROOT));
        List<WorkerInfo> out = new ArrayList<>();
        for (Job job : api.listJobs(selector)) {
            out.add(toInfo(job));
        }
        return out;
    }

    @Override
    public WorkerStats stats(String queue) {
        List<WorkerInfo> all = list(new WorkerQuery(queue, null));
        long starting = all.stream().filter(i -> i.state() == WorkerState.STARTING).count();
        long running = all.stream().filter(i -> i.state() == WorkerState.RUNNING).count();
        long actual = starting + running;
        return new WorkerStats(queue, actual, actual, starting, running);
    }

    @Override
    public WorkerBackendCapabilities capabilities() {
        return WorkerBackendCapabilities.all();
    }

    @Override
    public void close() {
        if (ownClient && ownedClient != null) ownedClient.close();
    }

    // --- job construction ---

    private static EnvVar envVar(String name, String value) {
        return new EnvVar(name, value, null);
    }

    private Job buildJob(String jobName, WorkerSpec spec) {
        String image = spec.config().getOrDefault("image", config.image());
        List<String> command = config.command().isEmpty() ? null : config.command();
        List<EnvVar> env = new ArrayList<>();
        env.add(envVar("TASKENGINE_QUEUE", spec.queue()));
        env.add(envVar("TASKENGINE_KIND", spec.kind().name()));
        env.add(envVar("TASKENGINE_WORKER_ID", jobName));
        config.env().forEach((k, v) -> env.add(envVar(k, v)));
        spec.config().forEach((k, v) -> {
            if (!k.equals("image") && !k.equals("command")) env.add(envVar(k, v));
        });

        Map<String, String> labels = new LinkedHashMap<>();
        labels.put("iw2-queue", sanitizeLabelValue(spec.queue()));
        labels.put("iw2-kind", spec.kind().name().toLowerCase(Locale.ROOT));
        labels.put("iw2-worker", "true");
        labels.put("app.kubernetes.io/managed-by", "task-engine");
        spec.labels().forEach((k, v) -> labels.put(k, sanitizeLabelValue(v)));

        // Optional custom PodTemplateSpec (v1-style, usually from a ConfigMap):
        // it supplies the pod shape (resources/volumes/affinity/SA/extra
        // containers/template env...); we overlay identity + labels + the
        // resolved worker image/command above. Without it, the template is
        // exactly the historical programmatic one.
        PodTemplateSpec custom = customTemplate();
        Container templateWorker = null;
        List<Container> extraContainers = new ArrayList<>();
        Map<String, String> mergedLabels = new LinkedHashMap<>();
        Map<String, String> mergedAnnotations = new LinkedHashMap<>();
        if (custom != null) {
            if (custom.getMetadata() != null) {
                if (custom.getMetadata().getLabels() != null) mergedLabels.putAll(custom.getMetadata().getLabels());
                if (custom.getMetadata().getAnnotations() != null) mergedAnnotations.putAll(custom.getMetadata().getAnnotations());
            }
            if (custom.getSpec() != null && custom.getSpec().getContainers() != null) {
                for (Container c : custom.getSpec().getContainers()) {
                    if ("worker".equals(c.getName())) templateWorker = c; else extraContainers.add(c);
                }
            }
        }
        mergedLabels.putAll(labels);

        ContainerBuilder workerBuilder = templateWorker != null ? new ContainerBuilder(templateWorker) : new ContainerBuilder();
        workerBuilder.withName("worker").withImage(image);
        if (command != null) workerBuilder.withCommand(command);
        // Env precedence: template env (defaults) < config/spec env (ours, deduped by name, ours last).
        Map<String, EnvVar> envByName = new LinkedHashMap<>();
        if (templateWorker != null && templateWorker.getEnv() != null) {
            templateWorker.getEnv().forEach(e -> envByName.put(e.getName(), e));
        }
        env.forEach(e -> envByName.put(e.getName(), e));
        workerBuilder.withEnv(new ArrayList<>(envByName.values()));
        List<Container> containers = new ArrayList<>();
        containers.add(workerBuilder.build());
        containers.addAll(extraContainers);

        // PERMANENT: pod-level self-healing (OnFailure restarts the container
        // in place; backoffLimit bounds Job-level pod failures). ONESHOT keeps
        // Never/0 so a finished or crashed one-shot is never silently re-run.
        boolean permanent = spec.kind() == WorkerKind.PERMANENT;
        String restartPolicy = permanent ? "OnFailure" : "Never";
        int backoffLimit = permanent ? config.permanentBackoffLimit() : 0;

        PodSpecBuilder podSpecBuilder = custom != null && custom.getSpec() != null
                ? new PodSpecBuilder(custom.getSpec()) : new PodSpecBuilder();
        PodSpec podSpec = podSpecBuilder
                .withRestartPolicy(restartPolicy)
                .withTerminationGracePeriodSeconds(config.terminationGracePeriodSeconds())
                .withContainers(containers)
                .build();
        PodTemplateSpec template = new PodTemplateSpecBuilder()
                .withMetadata(new ObjectMetaBuilder().withLabels(mergedLabels).withAnnotations(mergedAnnotations).build())
                .withSpec(podSpec)
                .build();
        ObjectMeta meta = new ObjectMetaBuilder()
                .withName(jobName)
                .withNamespace(config.namespace())
                .withLabels(mergedLabels)
                .withAnnotations(mergedAnnotations)
                .build();
        return new JobBuilder()
                .withMetadata(meta)
                .withSpec(new JobSpecBuilder()
                        .withParallelism(1)
                        .withCompletions(1)
                        .withBackoffLimit(backoffLimit)
                        .withTtlSecondsAfterFinished((int) Math.min(Integer.MAX_VALUE, config.jobTtlSecondsAfterFinished()))
                        .withTemplate(template)
                        .build())
                .build();
    }

    private volatile boolean templateParsed;
    private volatile PodTemplateSpec parsedTemplate;

    private PodTemplateSpec customTemplate() {
        String yaml = config.templateYaml();
        if (yaml == null || yaml.isBlank()) return null;
        if (!templateParsed) {
            synchronized (this) {
                if (!templateParsed) {
                    parsedTemplate = new KubernetesSerialization().unmarshal(yaml, PodTemplateSpec.class);
                    templateParsed = true;
                }
            }
        }
        return parsedTemplate;
    }

    private WorkerInfo toInfo(Job job) {
        Map<String, String> labels = job.getMetadata() == null ? Map.of()
                : job.getMetadata().getLabels() == null ? Map.of() : job.getMetadata().getLabels();
        String queue = labels.getOrDefault("iw2-queue", "?");
        WorkerKind kind = "oneshot".equals(labels.get("iw2-kind")) ? WorkerKind.ONESHOT : WorkerKind.PERMANENT;
        WorkerState state;
        var status = job.getStatus();
        boolean failed = status != null && status.getConditions() != null && status.getConditions().stream()
                .anyMatch(c -> "Failed".equals(c.getType()) && "True".equals(c.getStatus()));
        if (failed || (status != null && status.getFailed() != null && status.getFailed() > 0
                && (status.getActive() == null || status.getActive() == 0))) {
            state = WorkerState.LOST;
        } else if (status != null && status.getActive() != null && status.getActive() > 0) {
            state = WorkerState.RUNNING;
        } else if (status != null && status.getSucceeded() != null && status.getSucceeded() > 0) {
            state = WorkerState.STOPPED;
        } else {
            state = WorkerState.STARTING;
        }
        Instant started = job.getMetadata() != null && job.getMetadata().getCreationTimestamp() != null
                ? Instant.parse(job.getMetadata().getCreationTimestamp()) : null;
        return new WorkerInfo(job.getMetadata().getName(), kind, queue, state, started, labels);
    }

    static String jobNameOf(WorkerSpec spec) {
        String raw = spec.idempotencyKey() != null && !spec.idempotencyKey().isBlank()
                ? spec.idempotencyKey()
                : spec.queue() + "-" + spec.kind().name().toLowerCase(Locale.ROOT) + "-" + UUID.randomUUID();
        String cleaned = raw.toLowerCase(Locale.ROOT)
                .replaceAll("[^a-z0-9-]", "-")
                .replaceAll("-{2,}", "-")
                .replaceAll("^-+|-+$", "");
        if (cleaned.isEmpty()) cleaned = "worker";
        String name = "te-" + cleaned;
        if (name.length() > 63) {
            String hash = sha256Hex8(raw);
            name = name.substring(0, 54) + "-" + hash;
        }
        return name;
    }

    private static boolean matchesSpec(Job job, WorkerSpec spec) {
        var labels = job.getMetadata() == null ? null : job.getMetadata().getLabels();
        if (labels == null) return false;
        return sanitizeLabelValue(spec.queue()).equals(labels.get("iw2-queue"))
                && spec.kind().name().toLowerCase(Locale.ROOT).equals(labels.get("iw2-kind"));
    }

    private static String disambiguatedName(String base, WorkerSpec spec) {
        String suffix = "-" + sha256Hex8(spec.queue() + "|" + spec.kind().name());
        int keep = 63 - suffix.length();
        return (base.length() > keep ? base.substring(0, keep) : base) + suffix;
    }

    private static String sanitizeLabelValue(String v) {
        String s = v.replaceAll("[^A-Za-z0-9_.-]", "-");
        if (s.length() > 63) s = s.substring(0, 63);
        // K8s label values must start/end alphanumeric: "orders!" -> "orders-"
        // would be rejected by the API server (422). Strip edge punctuation.
        s = s.replaceAll("^[^A-Za-z0-9]+|[^A-Za-z0-9]+$", "");
        return s.isEmpty() ? "unknown" : s;
    }

    private static String sha256Hex8(String input) {
        try {
            byte[] d = MessageDigest.getInstance("SHA-256").digest(input.getBytes(StandardCharsets.UTF_8));
            return HexFormat.of().formatHex(d).substring(0, 8);
        } catch (Exception e) {
            throw new IllegalStateException(e);
        }
    }
}
