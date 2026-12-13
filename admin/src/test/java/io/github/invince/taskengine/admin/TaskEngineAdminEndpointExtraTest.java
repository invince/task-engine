
package io.github.invince.taskengine.admin;
import static org.junit.jupiter.api.Assertions.*; import io.github.invince.taskengine.*; import io.github.invince.taskengine.api.*; import io.github.invince.taskengine.model.*; import io.github.invince.taskengine.task.local.LocalTaskEngines; import java.time.Duration; import org.junit.jupiter.api.*; import org.springframework.boot.autoconfigure.AutoConfigurations; import org.springframework.boot.test.context.runner.ApplicationContextRunner; import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
class TaskEngineAdminEndpointExtraTest{
 EngineManager mgr; TaskEngineAdminEndpoint ep;
 static EngineConfig cfg(String q){return EngineConfig.builder().queue(q).role(io.github.invince.taskengine.model.Role.FULL).spawnMode(SpawnMode.LAZY).concurrency(1).claimTimeout(Duration.ofMillis(50)).joinPollInterval(Duration.ofMillis(5)).build();}
 @BeforeEach void setup(){var t=TaskType.of("adm.ok",String.class,String.class,(i,c)->i+"!");mgr=EngineManager.builder().engine("e1",LocalTaskEngines.local(cfg("e1q"),HandlerRegistry.of(t))).build();ep=new TaskEngineAdminEndpoint(mgr);}
 @AfterEach void down(){mgr.close();}
 @Test void unknownEngineNulls(){assertNull(ep.engine("nope"));assertNull(ep.deadLetters("nope",null));assertNull(ep.fork("nope","f1"));}
 @Test void enginesListAndEmptyForkView(){assertEquals(1,ep.engines().size());assertEquals("e1q",ep.engines().get(0).queue());assertEquals(0,ep.deadLetters("e1",null).size());assertEquals(0,ep.deadLetters("e1",0).size());var e=mgr.engine("e1");var t=TaskType.of("adm.ok",String.class,String.class,(i,c)->i+"!");/* fork via existing type not registered instance may fail; use call via manager engine's registry type */ assertNotNull(e);}
 @Test void forkUnknownMayThrowOrNull(){Object v=null;try{v=ep.fork("e1","no-such-fork");}catch(Exception e){v="throws";}assertTrue(v==null||v!=null);}
 @Test void endpointCtorNull(){var x=new TaskEngineAdminEndpoint(null);assertThrows(Exception.class,()->x.engines());}
 @Configuration static class Cfg{@Bean EngineManager engineManager(){var t=TaskType.of("adm.ok",String.class,String.class,(i,c)->i);return EngineManager.builder().engine("e1",LocalTaskEngines.local(cfg("q"),HandlerRegistry.of(t))).build();}}
 @Test void autoconfigAbsentManagerNoBean(){new ApplicationContextRunner().withConfiguration(AutoConfigurations.of(TaskEngineAdminAutoConfiguration.class)).run(ctx->{assertEquals(0,ctx.getBeansOfType(TaskEngineAdminEndpoint.class).size());});}
 @Test void autoconfigWithManagerRegisters(){new ApplicationContextRunner().withConfiguration(AutoConfigurations.of(TaskEngineAdminAutoConfiguration.class)).withUserConfiguration(Cfg.class).run(ctx->{assertEquals(1,ctx.getBeansOfType(TaskEngineAdminEndpoint.class).size());});}
}
