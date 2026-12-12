package io.github.invince.taskengine;

/** Result of one successful apply. */
public record ApplyResult(long version, long sequence) {}
