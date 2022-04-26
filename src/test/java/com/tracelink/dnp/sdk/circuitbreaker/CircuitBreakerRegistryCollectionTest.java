package com.tracelink.dnp.sdk.circuitbreaker;

import com.tracelink.dnp.sdk.context.ModuleContext;
import com.tracelink.dnp.sdk.context.ModuleType;
import org.junit.After;
import org.junit.AfterClass;
import org.junit.Before;
import org.junit.BeforeClass;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.junit.runners.BlockJUnit4ClassRunner;
import org.powermock.core.classloader.annotations.PowerMockIgnore;
import org.powermock.modules.junit4.PowerMockRunner;
import org.powermock.modules.junit4.PowerMockRunnerDelegate;

import static com.tracelink.dnp.utils.DnpUtils.uuid;
import static org.hamcrest.Matchers.is;
import static org.hamcrest.Matchers.notNullValue;
import static org.hamcrest.Matchers.nullValue;
import static org.junit.Assert.assertThat;

@RunWith(PowerMockRunner.class)
@PowerMockRunnerDelegate(BlockJUnit4ClassRunner.class)
@PowerMockIgnore({"javax.management.*", "javax.net.ssl.*", "com.sun.org.apache.xerces.*", "javax.xml.*", "org.xml.*"})
public class CircuitBreakerRegistryCollectionTest {

    private ModuleContext moduleContext;

    @BeforeClass
    public static void beforeAll() {
        System.out.println("*************************************************************");
        System.out.println("**** Begin Test " + CircuitBreakerRegistryCollectionTest.class.getSimpleName());
        System.out.println("**** Any warning and errors after this point are expected");
        System.out.println("*************************************************************");
    }

    @AfterClass
    public static void afterAll() {
        System.out.println("*************************************************************");
        System.out.println("**** End Test " + CircuitBreakerRegistryCollectionTest.class.getSimpleName());
        System.out.println("*************************************************************");
    }

    @Before
    public void beforeEach() {
        moduleContext = ModuleContext.builder()
                .withModuleName(getClass().getSimpleName())
                .withModuleType(ModuleType.JAVA.name())
                .withAppName(getClass().getName())
                .withApplicationId(uuid())
                .withManifestId(uuid())
                .build();
    }

    @After
    public void afterEach() {
        CircuitBreakerRegistryCollection.remove(moduleContext);
    }

    @Test
    public void testAdd() {
        CircuitBreakerRegistry registry = new CircuitBreakerRegistry(moduleContext);
        CircuitBreakerRegistryCollection.add(moduleContext, registry);

        CircuitBreakerRegistry cbr = CircuitBreakerRegistryCollection.get(moduleContext);
        assertThat(cbr, is(notNullValue()));
        assertThat(cbr, is(registry));
    }

    @Test
    public void testRemove() {
        CircuitBreakerRegistry registry = new CircuitBreakerRegistry(moduleContext);
        CircuitBreakerRegistryCollection.add(moduleContext, registry);

        CircuitBreakerRegistry cbr = CircuitBreakerRegistryCollection.get(moduleContext);
        assertThat(cbr, is(notNullValue()));
        assertThat(cbr, is(registry));

        CircuitBreakerRegistryCollection.remove(moduleContext);
        cbr = CircuitBreakerRegistryCollection.get(moduleContext);
        assertThat(cbr, is(nullValue()));
    }
}
