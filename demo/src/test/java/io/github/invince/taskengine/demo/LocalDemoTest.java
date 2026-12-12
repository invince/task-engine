package io.github.invince.taskengine.demo;

import static org.junit.jupiter.api.Assertions.assertEquals;

import java.io.ByteArrayOutputStream;
import java.io.PrintStream;
import java.nio.charset.StandardCharsets;
import org.junit.jupiter.api.Test;

class LocalDemoTest {
    @Test
    void demoDoublesAndSums() {
        ByteArrayOutputStream buffer = new ByteArrayOutputStream();
        int sum = LocalDemoApp.runDemo(new PrintStream(buffer, true, StandardCharsets.UTF_8));
        assertEquals(30, sum);
        String out = buffer.toString(StandardCharsets.UTF_8);
        assertEquals("inputs=[1, 2, 3, 4, 5] doubled=[2, 4, 6, 8, 10] sum=30\nDEMO OK\n", out);
    }
}
