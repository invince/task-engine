
package io.github.invince.taskengine.task.local;
import static org.junit.jupiter.api.Assertions.*; import java.io.Serializable; import java.util.*; import org.junit.jupiter.api.Test;
class LocalCodecTest implements Serializable{
 @Test void contentType(){assertEquals("local-direct",new LocalCodec().contentType());}

 record P(String s,int n) implements Serializable{}
 @Test void serializableRoundTrip(){var c=new LocalCodec();var in=new P("héllo🚀",42);assertEquals(in,c.decode(c.encode(in,P.class),P.class));assertEquals("x",c.decode(c.encode("x",String.class),String.class));assertNull(c.decode(c.encode(null,String.class),String.class));}
 @Test void nonSerializableFallsBackToOneByte(){var c=new LocalCodec();Object o=new Object();assertEquals(1,c.encode(o,Object.class).length);}
 @Test void decodeGarbageFails(){var c=new LocalCodec();assertThrows(IllegalStateException.class,()->c.decode(new byte[]{1,2,3},String.class));assertThrows(IllegalStateException.class,()->c.decode(new byte[0],String.class));}
 @Test void nullBytesFails(){assertThrows(Exception.class,()->new LocalCodec().decode(null,String.class));}

}
