package io.github.invince.taskengine.demo;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.io.ByteArrayOutputStream;
import java.io.PrintStream;
import java.nio.charset.StandardCharsets;
import org.junit.jupiter.api.Test;

class OutboxDemoTest {
    @Test
    void demoDeliversOutboxNotifications() {
        ByteArrayOutputStream buffer = new ByteArrayOutputStream();
        int delivered = OutboxDemoApp.runDemo(new PrintStream(buffer, true, StandardCharsets.UTF_8));
        assertEquals(2, delivered);
        String out = buffer.toString(StandardCharsets.UTF_8);
        assertTrue(out.contains("orders processed=[processed:A1, processed:B1]"), out);
        assertTrue(out.contains("notifications received=[order-completed:A1, order-completed:B1]"), out);
        assertTrue(out.contains("OUTBOX DEMO OK"), out);
    }
}
