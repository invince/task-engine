package io.github.invince.taskengine.spi;

/** Declared task-backend properties used for engine startup validation. */
public record TaskBackendCapabilities(boolean persistent, boolean watchSupported) {}
