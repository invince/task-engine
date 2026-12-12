package io.github.invince.taskengine;

/** Declared task-backend properties used for engine startup validation. */
public record TaskBackendCapabilities(boolean persistent, boolean watchSupported) {}
