package io.github.invince.taskengine;

/**
 * Whether apply() must compare the fork version. Structural transitions use
 * REQUIRED; completion-class transitions use SKIP (atomic deltas + fencing instead).
 */
public enum VersionGuard { REQUIRED, SKIP }
