package io.github.invince.taskengine.demo;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.io.ByteArrayOutputStream;
import java.io.PrintStream;
import java.nio.charset.StandardCharsets;
import org.junit.jupiter.api.Test;

class LocalDemoTest {
    @Test
    void demoRunsLocalTaskAndWorkerEndToEnd() {
        ByteArrayOutputStream buffer = new ByteArrayOutputStream();
        int failures = LocalDemoApp.runDemo(new PrintStream(buffer, true, StandardCharsets.UTF_8));
        String out = buffer.toString(StandardCharsets.UTF_8);
        assertEquals(0, failures, out);
        assertTrue(out.contains("data-O-1"), out);
        assertTrue(out.contains("attempts=2"), out);
        assertTrue(out.contains("DEMO OK"), out);
    }
}
