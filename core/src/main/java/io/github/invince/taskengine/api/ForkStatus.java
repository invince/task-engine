package io.github.invince.taskengine.api;
import io.github.invince.taskengine.model.ForkId;
import io.github.invince.taskengine.model.ForkState;

/** Head-only fork view (no per-task detail). */
public record ForkStatus(
        ForkId forkId, ForkState state, long submitted, long pending,
        long succeeded, long failed, long cancelled, long links) {}
