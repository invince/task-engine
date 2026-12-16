package io.github.invince.taskengine.admin;

import static org.junit.jupiter.api.Assertions.assertEquals;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.slf4j.MDC;

/** Audit identity resolution: MDC fallback and anonymous default (no Spring Security here). */
class AuditIdentityTest {

    @AfterEach void clear() { MDC.clear(); }

    @Test
    void fallsBackToMdcUserWhenSet() {
        MDC.put("user", "alice");
        assertEquals("alice", AuditIdentity.current());
    }

    @Test
    void anonymousWhenNothingIsAvailable() {
        assertEquals("anonymous", AuditIdentity.current());
    }

    @Test
    void blankMdcUserIsAnonymous() {
        MDC.put("user", "  ");
        assertEquals("anonymous", AuditIdentity.current());
    }
}
