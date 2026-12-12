package io.github.invince.taskengine.model;

/** Broker-side queue counters (delivery view, not ledger state). */
public record BrokerStatus(String queue, long ready, long inFlight, long delayed, long deadLetters) {}
