package io.github.invince.taskengine.demo;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.io.ByteArrayOutputStream;
import java.io.PrintStream;
import java.nio.charset.StandardCharsets;
import org.junit.jupiter.api.Test;

class OrderDeliveryOutboxDemoTest {
    @Test
    void orderChainDeliversViaOutboxNotifyEngine() {
        ByteArrayOutputStream buffer = new ByteArrayOutputStream();
        int delivered = OrderDeliveryOutboxDemoApp.runDemo(new PrintStream(buffer, true, StandardCharsets.UTF_8));
        assertEquals(2, delivered);
        String out = buffer.toString(StandardCharsets.UTF_8);
        assertTrue(out.contains("order-1: charged -> packed -> delivered -> notified"), out);
        assertTrue(out.contains("order-2: charged -> packed -> delivered -> notified"), out);
        assertTrue(out.contains("bad-1: FAILED at charge"), out);
        assertTrue(out.contains("DELIVERED delivered(packed(charged:order-1))"), out);
        assertTrue(out.contains("DELIVERED delivered(packed(charged:order-2))"), out);
        assertTrue(out.contains("ORDER DELIVERY OUTBOX DEMO OK"), out);
    }
}
