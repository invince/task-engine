package io.github.invince.taskengine.spi;

/** Result of one successful apply. */
public record ApplyResult(long version, long sequence) {}
