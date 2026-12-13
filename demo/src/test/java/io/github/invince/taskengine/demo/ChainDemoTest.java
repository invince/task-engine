package io.github.invince.taskengine.demo;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.io.ByteArrayOutputStream;
import java.io.PrintStream;
import java.nio.charset.StandardCharsets;
import org.junit.jupiter.api.Test;

class ChainDemoTest {

    private static String capture(java.util.function.IntSupplier run, int[] result) {
        ByteArrayOutputStream buffer = new ByteArrayOutputStream();
        result[0] = run.getAsInt();
        return buffer.toString(StandardCharsets.UTF_8);
    }

    @Test
    void singleNextOneToOne() {
        ByteArrayOutputStream buffer = new ByteArrayOutputStream();
        int out = ChainDemoApp.runSingleNext(new PrintStream(buffer, true, StandardCharsets.UTF_8));
        assertEquals(11, out);
        assertTrue(buffer.toString(StandardCharsets.UTF_8).contains("stage1=10 stage2=11"));
    }

    @Test
    void singleNextExpandsToList() {
        ByteArrayOutputStream buffer = new ByteArrayOutputStream();
        int sum = ChainDemoApp.runExpandingSingleNext(new PrintStream(buffer, true, StandardCharsets.UTF_8));
        assertEquals(300, sum);
        assertTrue(buffer.toString(StandardCharsets.UTF_8).contains("stage2=[90, 100, 110] sum=300"));
    }

    @Test
    void multiNextMainPlusNotify() {
        ByteArrayOutputStream buffer = new ByteArrayOutputStream();
        int sum = ChainDemoApp.runMultiNext(new PrintStream(buffer, true, StandardCharsets.UTF_8));
        assertEquals(2300, sum);
        String out = buffer.toString(StandardCharsets.UTF_8);
        assertTrue(out.contains("branchA-e2=[100, 200]"), out);
        assertTrue(out.contains("branchA-e4=[1100, 1200]"), out);
        assertTrue(out.contains("branchB-e3=[110]"), out);
    }

    @Test
    void nestedSubChainAsStageEngine() {
        ByteArrayOutputStream buffer = new ByteArrayOutputStream();
        int out = ChainDemoApp.runNestedChain(new PrintStream(buffer, true, StandardCharsets.UTF_8));
        assertEquals(1100, out);
        String text = buffer.toString(StandardCharsets.UTF_8);
        assertTrue(text.contains("stage1=10"), text);
        assertTrue(text.contains("subchain-e2=[100]"), text);
        assertTrue(text.contains("e4=1100"), text);
        assertTrue(text.contains("side-e3=[110]"), text);
    }
}
