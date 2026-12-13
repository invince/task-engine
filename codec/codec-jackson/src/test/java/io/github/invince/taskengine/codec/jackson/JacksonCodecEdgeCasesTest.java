
package io.github.invince.taskengine.codec.jackson;
import static org.junit.jupiter.api.Assertions.*;
import java.math.BigDecimal; import java.util.*; import org.junit.jupiter.api.Test;
class JacksonCodecEdgeCasesTest{
 record Nested(String name,List<Map<String,Integer>> m,Req inner){}
 record Req(String id,int n){}
 @Test void nullValueAndContentTypes(){for(var c:List.of(JacksonCodec.json(),JacksonCodec.cbor())){assertNull(c.decode(c.encode(null,String.class),String.class));assertEquals(c==JacksonCodec.json()?"":c.contentType(),c.contentType());}}
 @Test void ofAndFormat(){assertEquals("application/json",JacksonCodec.Format.JSON.contentType());assertEquals("application/cbor",JacksonCodec.Format.CBOR.contentType());assertEquals("application/json",JacksonCodec.of(JacksonCodec.Format.JSON).contentType());assertEquals("application/cbor",JacksonCodec.of(JacksonCodec.Format.CBOR).contentType());}
 @Test void ctorNulls(){assertThrows(NullPointerException.class,()->new JacksonCodec(null,JacksonCodec.Format.JSON));assertThrows(NullPointerException.class,()->new JacksonCodec(new tools.jackson.databind.json.JsonMapper(),null));}
 @Test void nullTypeAndBytes(){var c=JacksonCodec.json();assertThrows(NullPointerException.class,()->c.encode("x",null));assertThrows(NullPointerException.class,()->c.decode(null,String.class));assertThrows(NullPointerException.class,()->c.decode(new byte[0],null));}
 @Test void emptyAndUnicodeAndNested(){var in=new Nested("héllo→🚀\n\t\"\\",List.of(Map.of("a",1,"b",2)),new Req("x",-5));for(var c:List.of(JacksonCodec.json(),JacksonCodec.cbor()))assertEquals(in,c.decode(c.encode(in,Nested.class),Nested.class));}
 @Test void primitivesCollectionsBig(){for(var c:List.of(JacksonCodec.json(),JacksonCodec.cbor())){assertEquals("",c.decode(c.encode("",String.class),String.class));assertEquals(List.of(),c.decode(c.encode(List.of(),List.class),List.class));assertEquals(new BigDecimal("123.4500"),c.decode(c.encode(new BigDecimal("123.4500"),BigDecimal.class),BigDecimal.class));assertEquals(Integer.MIN_VALUE,c.decode(c.encode(Integer.MIN_VALUE,Integer.class),Integer.class));}}
 @Test void wrongTypeAndMalformed(){var c=JacksonCodec.json();assertThrows(IllegalArgumentException.class,()->c.decode(c.encode("not-int",String.class),Integer.class));assertThrows(IllegalArgumentException.class,()->c.decode("{\"unclosed\":".getBytes(java.nio.charset.StandardCharsets.UTF_8),Map.class));assertThrows(IllegalArgumentException.class,()->c.decode(new byte[0],String.class));assertThrows(IllegalArgumentException.class,()->JacksonCodec.cbor().decode(new byte[]{0x00,0x01},String.class));}
 @Test void mapRoundTrip(){var in=Map.of("k","值", "emoji","🚀");var c=JacksonCodec.cbor();assertEquals(in,c.decode(c.encode(in,Map.class),Map.class));}
}
