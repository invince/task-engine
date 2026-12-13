package io.github.invince.taskengine.chain;

import java.time.Duration;
import java.util.Objects;
import java.util.function.Function;

/**
 * One execution of a {@link ChainedEngine} topology — the chain analogue of
 * a Fork: created by {@code ChainedEngine.start(...)}, owns the chain id and
 * cascade join/cancel for this execution only. The same ChainedEngine can
 * start many independent Chain executions concurrently.
 */
public final class Chain {
    private final ChainedEngine owner;
    private final String chainId;

    Chain(ChainedEngine owner, String chainId) {
        this.owner = Objects.requireNonNull(owner, "owner");
        this.chainId = Objects.requireNonNull(chainId, "chainId");
    }

    /** Correlation id stamped on every task of this execution. */
    public String chainId() { return chainId; }

    /** Cascade join: wait stages in execution order until the whole chain settles or timeout. */
    public ChainedEngine.ChainJoinResult join(Duration timeout) {
        return owner.joinChain(chainId, timeout);
    }

    /** Cascade join + merge stage outcomes with the caller's gather function. */
    public <G> G gather(Duration timeout, Function<ChainedEngine.ChainJoinResult, G> gatherFn) {
        return owner.gatherChain(chainId, timeout, gatherFn);
    }

    /** Cascade cancel: purge pending continuation entries, then cancel recorded stage forks. */
    public boolean cancel() {
        return owner.cancelChain(chainId);
    }
}
