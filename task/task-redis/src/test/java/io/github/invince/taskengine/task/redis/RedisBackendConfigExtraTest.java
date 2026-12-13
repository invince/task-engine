
package io.github.invince.taskengine.task.redis;
import static org.junit.jupiter.api.Assertions.*; import java.time.Duration; import org.junit.jupiter.api.Test;
class RedisBackendConfigExtraTest{
 @Test void defaults(){var c=RedisBackendConfig.defaults("q");assertEquals("q",c.queue());assertEquals("iw2:",c.keyPrefix());assertEquals("workers",c.consumerGroup());assertEquals(Duration.ofSeconds(30),c.visibilityTimeout());assertEquals(1,c.waitReplicas());assertEquals(1000,c.waitTimeoutMs());assertTrue(c.schedulerEnabled());assertEquals(Duration.ofMillis(200),c.promotionInterval());assertEquals(5,c.maxDeliveries());}
 @Test void builderDefaultsMatch(){var c=RedisBackendConfig.builder("q2").build();assertEquals(RedisBackendConfig.defaults("q2"),c);}
 @Test void nullsDefaultedInCanonical(){var c=new RedisBackendConfig("q",null,null,null,0,0,false,null,0);assertEquals("iw2:",c.keyPrefix());assertEquals("workers",c.consumerGroup());assertEquals(Duration.ofSeconds(30),c.visibilityTimeout());assertEquals(Duration.ofMillis(200),c.promotionInterval());assertEquals(5,c.maxDeliveries());assertEquals(0,c.waitReplicas());assertFalse(c.schedulerEnabled());}
 @Test void negativeMaxDeliveriesDefaults(){assertEquals(5,RedisBackendConfig.builder("q").maxDeliveries(-3).build().maxDeliveries());}
 @Test void nullQueueRejected(){assertThrows(NullPointerException.class,()->RedisBackendConfig.defaults(null));assertThrows(NullPointerException.class,()->RedisBackendConfig.builder(null).build());}
 @Test void builderOverrides(){var c=RedisBackendConfig.builder("q").keyPrefix("x:").consumerGroup("g").visibilityTimeout(Duration.ofSeconds(9)).waitReplicas(0).waitTimeoutMs(5).schedulerEnabled(false).promotionInterval(Duration.ofMillis(7)).maxDeliveries(2).build();assertEquals("x:",c.keyPrefix());assertEquals("g",c.consumerGroup());assertEquals(Duration.ofSeconds(9),c.visibilityTimeout());assertEquals(0,c.waitReplicas());assertEquals(5,c.waitTimeoutMs());assertFalse(c.schedulerEnabled());assertEquals(Duration.ofMillis(7),c.promotionInterval());assertEquals(2,c.maxDeliveries());}
}
