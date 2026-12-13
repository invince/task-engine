
package io.github.invince.taskengine.demo;
import static org.junit.jupiter.api.Assertions.*; import java.io.*; import java.util.List; import java.nio.charset.StandardCharsets; import org.junit.jupiter.api.Test;
class DemoAppsExtraTest{
 @Test void localDemoConstants(){assertEquals("demo.double",LocalDemoApp.DOUBLE.id());}
 @Test void localDemoIgnoresArgsViaRunDemo(){var b=new ByteArrayOutputStream();assertEquals(30,LocalDemoApp.runDemo(new PrintStream(b,true,StandardCharsets.UTF_8)));assertTrue(b.toString(StandardCharsets.UTF_8).contains("DEMO OK"));}
 @Test void mainClassesLoad()throws Exception{for(var c:List.of(LocalDemoApp.class,OutboxDemoApp.class,ChainDemoApp.class))assertNotNull(c.getDeclaredMethod("main",String[].class));}
 @Test void outboxDemoRunDemo(){var b=new ByteArrayOutputStream();assertEquals(2,OutboxDemoApp.runDemo(new PrintStream(b,true,StandardCharsets.UTF_8)));}
}
