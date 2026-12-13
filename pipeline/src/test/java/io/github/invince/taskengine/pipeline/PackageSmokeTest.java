
package io.github.invince.taskengine.pipeline;
import static org.junit.jupiter.api.Assertions.*; import org.junit.jupiter.api.Test;
class PackageSmokeTest{@Test void packageLoads(){assertNotNull(PackageSmokeTest.class.getPackage().getName());assertEquals("io.github.invince.taskengine.pipeline",PackageSmokeTest.class.getPackageName());}}
