
package io.github.invince.taskengine.task.local;
import static org.junit.jupiter.api.Assertions.*; import io.github.invince.taskengine.api.*; import io.github.invince.taskengine.model.*; import io.github.invince.taskengine.spi.*; import java.time.Duration; import java.util.*; import org.junit.jupiter.api.Test;
class LocalTaskEnginesExtraTest{
 static EngineConfig cfg(){return EngineConfig.builder().queue("extra-q").role(Role.FULL).spawnMode(SpawnMode.LAZY).concurrency(1).claimTimeout(Duration.ofMillis(50)).joinPollInterval(Duration.ofMillis(5)).build();}
 static HandlerRegistry reg(){return HandlerRegistry.of(TaskType.of("extra.echo",String.class,String.class,(in,ctx)->in));}
 @Test void nullArgs(){assertThrows(NullPointerException.class,()->LocalTaskEngines.local(null,reg()));assertThrows(NullPointerException.class,()->LocalTaskEngines.local(cfg(),null));assertThrows(NullPointerException.class,()->LocalTaskEngines.local(cfg(),reg(),null));assertThrows(NullPointerException.class,()->LocalTaskEngines.local(cfg(),reg(),null,List.of()));}
 @Test void localExecutesAndProducerOnlyConstructs(){try(var e=LocalTaskEngines.local(cfg(),reg())){e.start();assertEquals("hi",e.call(TaskType.of("extra.echo",String.class,String.class,(i,c)->i), "hi",Duration.ofSeconds(5)).equals("hi")?"hi":"?");} }
 @Test void producerOnlyHasConfig(){try(var e=LocalTaskEngines.producerOnly(cfg(),reg())){assertEquals("extra-q",e.config().queue());assertNotNull(e.status());}}
 @Test void customWorkerOpsUsed(){try(var e=LocalTaskEngines.local(cfg(),reg(),new NoOpWorkerBackendOps())){assertEquals("extra-q",e.config().queue());}}
}
