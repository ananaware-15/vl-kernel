package com.tracelink.dnp.sdk.graal;

import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.sdk.context.js.DnpContextJs;
import com.tracelink.dnp.sdk.pool.GenericReferencedObjectPool;
import com.tracelink.dnp.sdk.pubsub.VerticleMessenger;
import com.tracelink.dnp.sdk.pubsub.VerticleTopic;
import com.tracelink.dnp.sdk.pubsub.messages.ContextPoolCreatedMessage;
import com.tracelink.dnp.sdk.pubsub.messages.MessageHelper;
import com.tracelink.dnp.sdk.utils.CountDownLatchHelper;
import com.tracelink.dnp.sdk.utils.TestUtils;
import com.tracelink.dnp.sdk.utils.VerticleMessengerBuilder;
import com.tracelink.dnp.sdk.utils.VertxHelper;
import com.tracelink.dnp.testutils.UnitTestUtils;
import com.tracelink.dnp.utils.parser.JsonObject;
import io.reactivex.Completable;
import io.reactivex.schedulers.Schedulers;
import org.apache.commons.pool2.impl.GenericObjectPoolConfig;
import org.junit.After;
import org.junit.AfterClass;
import org.junit.Before;
import org.junit.BeforeClass;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.junit.runners.BlockJUnit4ClassRunner;
import org.mockito.ArgumentCaptor;
import org.mockito.Mockito;
import org.powermock.core.classloader.annotations.PowerMockIgnore;
import org.powermock.core.classloader.annotations.PrepareForTest;
import org.powermock.modules.junit4.PowerMockRunner;
import org.powermock.modules.junit4.PowerMockRunnerDelegate;

import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.concurrent.atomic.AtomicBoolean;

import static org.hamcrest.Matchers.containsString;
import static org.hamcrest.Matchers.is;
import static org.hamcrest.Matchers.notNullValue;
import static org.junit.Assert.assertThat;
import static org.junit.Assert.assertTrue;

@RunWith(PowerMockRunner.class)
@PowerMockRunnerDelegate(BlockJUnit4ClassRunner.class)
@PowerMockIgnore({"com.sun.org.apache.xerces.*", "javax.xml.*", "org.xml.*", "javax.management.*"})
@PrepareForTest({Schedulers.class})
public class DebugControllerImplTest {

    private static final CountDownLatchHelper LATCH_HELPER = new CountDownLatchHelper(2);
    private static VerticleMessenger messenger;
    private static JsonObject debugConfigData;

    private ContextLogger logger;
    private List<JsEntity> jsEntities;
    private DebugControllerImpl debugController;

    @BeforeClass
    public static void beforeAll() {
        messenger = VerticleMessengerBuilder.builder()
                .withSubCompleteCallback(LATCH_HELPER::countDown)
                .build(DebugControllerImplTest.class);
        messenger.subscribe(VerticleTopic.REMOTE_DEBUG_CONFIG_CHANGE, DebugControllerImplTest::onDebugConfigChange);
    }

    @AfterClass
    public static void afterAll() {
        messenger.close();
        VertxHelper.close();
    }

    @Before
    public void beforeEach() {
        debugConfigData = null;
        LATCH_HELPER.reset();
        TestUtils.setupThreading();

        logger = Mockito.spy(UnitTestUtils.createUnitTestLogger(getClass()));
        DnpContextJs context = Mockito.mock(DnpContextJs.class);
        Mockito.when(context.log()).thenReturn(logger);
        jsEntities = JsEntitySet.newInstance();

        debugController = DebugControllerImpl.builder()
                .withConfig(new JsonObject())
                .withContext(context)
                .withJsEntities(jsEntities)
                .withMessenger(messenger)
                .withPoolSupplier(name -> null)
                .build().get();
    }

    @After
    public void afterEach() {
        debugController.shutdown();
    }

    @Test
    public void testOnConfigChange() {
        JsContextOptions jsContextOptions = new JsContextOptions()
                .withInspect("localhost:9229")
                .withDebuggingSource("test-handler-v1");
        JsonObject contextOptions = JsonObject.mapFrom(jsContextOptions).get();
        JsonObject config = new JsonObject().put("jsContextOptions", contextOptions);
        messenger.publish(VerticleTopic.APP_CONFIG_CHANGE, config);
        assertTrue(LATCH_HELPER.await());

        assertThat(debugConfigData, is(notNullValue()));
        assertThat(debugConfigData, is(contextOptions));

        ArgumentCaptor<String> warnMsg = ArgumentCaptor.forClass(String.class);
        Mockito.verify(logger).warn(warnMsg.capture());
        assertThat(warnMsg.getValue(), containsString("JAVASCRIPT DEBUGGING ENABLED"));
    }

    @Test
    public void testOnPoolCreate() {
        AtomicBoolean noopExecuted = new AtomicBoolean(false);
        TestJsEntity entity = new TestJsEntity(noopExecuted);
        jsEntities.add(entity);

        // Update config to turn on debugging
        JsContextOptions jsContextOptions = new JsContextOptions()
                .withInspect("localhost:1234")
                .withDebuggingSource(entity.getName());
        JsonObject config = new JsonObject().put("jsContextOptions", JsonObject.mapFrom(jsContextOptions).get());
        messenger.publish(VerticleTopic.APP_CONFIG_CHANGE, config);
        assertTrue(LATCH_HELPER.await());

        // Notify of new pool created
        LATCH_HELPER.reset();
        ContextPoolCreatedMessage message =
                new ContextPoolCreatedMessage("testPool", ContextPoolType.DEBUG, new GenericObjectPoolConfig<>(), Map.of());
        messenger.publish(VerticleTopic.CONTEXT_POOL_CREATED, message);
        assertTrue(LATCH_HELPER.await());

        assertTrue(noopExecuted.get());
    }

    private static Completable onDebugConfigChange(JsonObject data) {
        return Completable.fromAction(() -> {
            System.out.println("**** onDebugConfigChange " + data);
            debugConfigData = MessageHelper.removePublishTimestamp(data);
        });
    }

    private static class TestJsEntity extends JsEntity {
        private static final String scriptLocation = "src/test/resources/js/context/configuration/configClientTest.js";
        private final AtomicBoolean noopExecuted;

        TestJsEntity(AtomicBoolean noopExecuted) {
            super(scriptLocation, Collections.singletonList("handleEvent"));
            this.noopExecuted = noopExecuted;
            this.name = getClass().getSimpleName();
        }

        @Override
        public Completable performNOOP(GenericReferencedObjectPool<GraalContext> contextPool,
                                       DnpContextJs dnpContextJs) {
            return Completable.fromAction(() -> noopExecuted.set(true));
        }
    }
}
