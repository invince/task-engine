package io.github.invince.taskengine.model;

/**
 * How a worker should be stopped.
 * <ul>
 *   <li>{@link #GRACEFUL} — let the worker drain/terminate within its
 *       configured termination grace period, then force-kill if needed.</li>
 *   <li>{@link #ABORT} — terminate immediately (grace 0 / interrupt now);
 *       in-flight work is not drained.</li>
 * </ul>
 */
public enum StopMode { GRACEFUL, ABORT }
