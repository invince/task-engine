package io.github.invince.taskengine.admin;

import org.slf4j.MDC;

/**
 * Best-effort identity for admin-mutation audit lines. The actuator endpoint
 * has no identity of its own, so it borrows one from the surrounding request:
 * the authenticated Spring Security principal when that library is on the
 * classpath (looked up reflectively so admin keeps no security dependency),
 * else an MDC {@code user} key set by the deployment's filter, else
 * {@code anonymous}. Protect the endpoint itself with your actuator security.
 */
final class AuditIdentity {

    private AuditIdentity() {}

    static String current() {
        String principal = fromSpringSecurity();
        if (principal != null) return principal;
        String mdc = MDC.get("user");
        return mdc == null || mdc.isBlank() ? "anonymous" : mdc;
    }

    private static String fromSpringSecurity() {
        try {
            Class<?> holder = Class.forName("org.springframework.security.core.context.SecurityContextHolder");
            Object context = holder.getMethod("getContext").invoke(null);
            if (context == null) return null;
            Object auth = context.getClass().getMethod("getAuthentication").invoke(context);
            if (auth == null) return null;
            Object name = auth.getClass().getMethod("getName").invoke(auth);
            return name == null ? null : name.toString();
        } catch (ReflectiveOperationException | RuntimeException absentOrOdd) {
            return null;
        }
    }
}
