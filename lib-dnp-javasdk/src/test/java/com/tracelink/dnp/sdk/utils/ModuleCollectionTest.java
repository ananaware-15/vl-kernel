package com.tracelink.dnp.sdk.utils;

import com.tracelink.dnp.api.context.configuration.ConfigurationClient;
import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.common.pubsub.VerticleMessenger;
import com.tracelink.dnp.refcount.ReferenceCountedEnvelope;
import com.tracelink.dnp.sdk.cache.ContextCacheRepo;
import com.tracelink.dnp.sdk.context.ModuleContext;
import com.tracelink.dnp.sdk.context.ModuleType;
import com.tracelink.dnp.sdk.polyglot.DnpGuestContext;
import com.tracelink.dnp.sdk.polyglot.PolyglotContext;
import com.tracelink.dnp.testutils.UnitTestUtils;
import org.junit.After;
import org.junit.AfterClass;
import org.junit.Before;
import org.junit.BeforeClass;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.junit.runners.BlockJUnit4ClassRunner;
import org.mockito.Mockito;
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
@PowerMockIgnore({"com.sun.org.apache.xerces.*", "javax.xml.*", "org.xml.*", "javax.management.*"})
public class ModuleCollectionTest {

    private ModuleContext moduleContext;
    private VerticleMessenger verticleMessenger;

    @BeforeClass
    public static void before() {
        System.out.println("*************************************************************");
        System.out.println("**** Begin Test " + ModuleCollectionTest.class.getSimpleName());
        System.out.println("**** Any warning and errors after this point are expected");
        System.out.println("*************************************************************");
    }

    @AfterClass
    public static void after() {
        VertxHelper.close();

        System.out.println("*************************************************************");
        System.out.println("**** End Test " + ModuleCollectionTest.class.getSimpleName());
        System.out.println("*************************************************************");
    }

    @Before
    public void beforeEach() {
        moduleContext = ModuleContext.builder()
                .withApplicationId(uuid())
                .withAppName(getClass().getName())
                .withModuleType(ModuleType.JAVA.name())
                .withModuleName(getClass().getSimpleName())
                .withManifestId(uuid())
                .build();

        verticleMessenger = Mockito.spy(VerticleMessengerBuilder.builder()
                .withModuleContext(moduleContext).build(getClass()));
    }

    @After
    public void afterEach() {
        ModuleCollection.removeAll(moduleContext);
    }

    @Test
    public void testGetItem() {
        // Add a few items to the collection
        ModuleCollection.addItems(moduleContext, verticleMessenger, new ContextCacheRepo());

        // Get from collection
        VerticleMessenger messenger = ModuleCollection.getItem(moduleContext, VerticleMessenger.class);
        assertThat(messenger, is(notNullValue()));

        ContextCacheRepo repo = ModuleCollection.getItem(moduleContext, ContextCacheRepo.class);
        assertThat(repo, is(notNullValue()));
    }

    @Test
    public void testGetItemByInterface() {
        DnpGuestContext guestContext = new MyTestContext();
        ModuleCollection.addItems(moduleContext, guestContext);

        // Get from collection
        DnpGuestContext dnpGuestContext = ModuleCollection.getItem(moduleContext, DnpGuestContext.class);
        assertThat(dnpGuestContext, is(notNullValue()));
        assertThat(dnpGuestContext.log(), is(guestContext.log()));
    }

    @Test
    public void testRemoveAll() {
        // Add a few items to the collection
        ModuleCollection.addItems(moduleContext, verticleMessenger, new ContextCacheRepo());

        // Get from collection
        VerticleMessenger messenger = ModuleCollection.getItem(moduleContext, VerticleMessenger.class);
        assertThat(messenger, is(notNullValue()));

        // Remove all
        ModuleCollection.removeAll(moduleContext);

        // Verify close() method was called
        Mockito.verify(verticleMessenger).close();

        // Try get again
        messenger = ModuleCollection.getItem(moduleContext, VerticleMessenger.class);
        assertThat(messenger, is(nullValue()));
    }

    private static class MyTestContext implements DnpGuestContext {
        private final ContextLogger logger;

        MyTestContext() {
            this.logger = UnitTestUtils.createUnitTestLogger(getClass());
        }

        @Override
        public DnpGuestContext initialize(ReferenceCountedEnvelope<? extends PolyglotContext> contextRef) {
            return this;
        }

        @Override
        public ConfigurationClient config() {
            return null;
        }

        @Override
        public ContextLogger log() {
            return logger;
        }
    }
}
