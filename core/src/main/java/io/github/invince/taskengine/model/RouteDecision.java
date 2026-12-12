package io.github.invince.taskengine.model;

import java.time.Instant;

/** Persisted routing provenance for one submitted task. */
public record RouteDecision(String ruleId, String targetQueue, Instant evaluatedAt) {}
