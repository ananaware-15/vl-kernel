package com.tracelink.dnp.sdk.graal;

import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.common.pubsub.CommonTopics;
import com.tracelink.dnp.common.pubsub.MessageHelper;
import com.tracelink.dnp.common.pubsub.VerticleMessenger;
import com.tracelink.dnp.sdk.context.ModuleContext;
import com.tracelink.dnp.sdk.context.js.DnpContextJs;
import com.tracelink.dnp.sdk.context.js.rx.JavaScriptSnippetEntity;
import com.tracelink.dnp.sdk.metrics.MetricRegistry;
import com.tracelink.dnp.sdk.polyglot.ApplicationCoordinator;
import com.tracelink.dnp.sdk.polyglot.ApplicationEntitySet;
import com.tracelink.dnp.sdk.polyglot.CachedFileSystem;
import com.tracelink.dnp.sdk.polyglot.ContextPoolType;
import com.tracelink.dnp.sdk.polyglot.Language;
import com.tracelink.dnp.sdk.polyglot.PolyglotSource;
import com.tracelink.dnp.sdk.polyglot.RestrictedFileSystem;
import com.tracelink.dnp.sdk.pubsub.SdkTopics;
import com.tracelink.dnp.sdk.pubsub.messages.ContextPoolCreatedMessage;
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

import java.io.IOException;
import java.nio.file.Path;
import java.util.List;
import java.util.Map;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;

import static com.tracelink.dnp.utils.DnpUtils.uuid;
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

    private static final Path BASE_ROOT_DIRECTORY = Path.of("target/test-classes").toAbsolutePath();
    private static final Path NPM_DIRECTORY = BASE_ROOT_DIRECTORY.resolve("node_modules");

    private static final CountDownLatchHelper LATCH_HELPER = new CountDownLatchHelper(3);
    private static final AtomicReference<JsonObject> DEBUG_CONFIG_DATA = new AtomicReference<>();
    private static final CountDownLatchHelper DEBUG_CONFIG_CHANGE_LATCH = new CountDownLatchHelper(1);
    private static ModuleContext moduleContext;
    private static VerticleMessenger messenger;

    private ContextLogger logger;
    private ApplicationEntitySet appEntities;
    private ApplicationCoordinator applicationCoordinator;
    private DebugControllerImpl debugController;

    @BeforeClass
    public static void beforeAll() {
        moduleContext = ModuleContext.builder()
                .withApplicationId(uuid())
                .withManifestId(uuid())
                .withModuleName(DebugControllerImplTest.class.getSimpleName())
                .build();

        messenger = VerticleMessengerBuilder.builder()
                .withModuleContext(moduleContext)
                .withSubCompleteCallback(LATCH_HELPER::countDown)
                .build(DebugControllerImplTest.class);
        messenger.subscribe(SdkTopics.REMOTE_DEBUG_CONFIG_CHANGE, DebugControllerImplTest::onDebugConfigChange);
    }

    @AfterClass
    public static void afterAll() {
        messenger.close();
        VertxHelper.close();
    }

    @Before
    public void beforeEach() {
        DEBUG_CONFIG_DATA.set(null);
        LATCH_HELPER.reset();
        DEBUG_CONFIG_CHANGE_LATCH.reset();
        TestUtils.setupMicrometerMetrics();

        logger = Mockito.spy(UnitTestUtils.createUnitTestLogger(getClass()));
        DnpContextJs context = Mockito.mock(DnpContextJs.class);
        Mockito.when(context.log()).thenReturn(logger);
        appEntities = new ApplicationEntitySet();

        CachedFileSystem fileSystem = new RestrictedFileSystem(logger, BASE_ROOT_DIRECTORY, NPM_DIRECTORY);
        applicationCoordinator = ApplicationCoordinator.builder()
                .withVertx(VertxHelper.getVertx())
                .withMessenger(messenger)
                .withMetricRegistry(new MetricRegistry(moduleContext))
                .withModuleContext(moduleContext)
                .withFileSystem(fileSystem)
                .withLogger(logger)
                .build()
                .get();

        debugController = DebugControllerImpl.builder()
                .withAppEntities(appEntities)
                .withCoordinator(applicationCoordinator)
                .withConfig(new JsonObject())
                .withContext(context)
                .withMessenger(messenger)
                .build()
                .get();

        // Let the initial DebugConfig message be received
        DEBUG_CONFIG_CHANGE_LATCH.await();
        DEBUG_CONFIG_CHANGE_LATCH.reset();
    }

    @After
    public void afterEach() throws IOException {
        debugController.shutdown();
        applicationCoordinator.close();
    }

    @Test
    public void testOnConfigChange() {
        JsContextOptions jsContextOptions = new JsContextOptions()
                .withInspect("localhost:9999")
                .withDebuggingSource("test-handler-v1");
        JsonObject contextOptions = JsonObject.mapFrom(jsContextOptions).get();
        JsonObject config = new JsonObject().put("jsContextOptions", contextOptions);

        messenger.publish(CommonTopics.APP_CONFIG_CHANGE, config);
        assertTrue(DEBUG_CONFIG_CHANGE_LATCH.await());

        assertThat(DEBUG_CONFIG_DATA.get(), is(notNullValue()));
        assertThat(DEBUG_CONFIG_DATA.get(), is(contextOptions));

        ArgumentCaptor<String> warnMsg = ArgumentCaptor.forClass(String.class);
        Mockito.verify(logger, Mockito.atLeast(2)).warn(warnMsg.capture());

        String expected = "JAVASCRIPT DEBUGGING ENABLED";
        String msg = warnMsg.getAllValues().stream()
                .filter(str -> str.contains(expected))
                .findFirst()
                .orElse("STRING NOT FOUND");

        assertThat(msg, containsString(expected));
    }

    @Test
    public void testOnPoolCreate() {
        AtomicBoolean noopExecuted = new AtomicBoolean(false);
        var appEntity = new TestJavaScriptSnippetEntity(noopExecuted);

        appEntities.add(appEntity);

        // Update config to turn on debugging
        LATCH_HELPER.reset(3);
        JsContextOptions jsContextOptions = new JsContextOptions()
                .withInspect("localhost:1234")
                .withDebugHandlers(List.of(appEntity.getName(), appEntity.getName()));
        JsonObject config = new JsonObject().put("jsContextOptions", JsonObject.mapFrom(jsContextOptions).get());
        messenger.publish(CommonTopics.APP_CONFIG_CHANGE, config);
        assertTrue(LATCH_HELPER.await());

        // Notify of new pool created
        LATCH_HELPER.reset(3);
        ContextPoolCreatedMessage message =
                new ContextPoolCreatedMessage("testPool", ContextPoolType.DEBUG, new GenericObjectPoolConfig<>(), Map.of());
        messenger.publish(SdkTopics.CONTEXT_POOL_CREATED, message);
        assertTrue(LATCH_HELPER.await());

        assertTrue(noopExecuted.get());
    }

    private static Completable onDebugConfigChange(JsonObject data) {
        return Completable.fromAction(() -> {
            System.out.println("**** onDebugConfigChange " + data);
            DEBUG_CONFIG_DATA.set(MessageHelper.removeSequenceNumber(data));
            DEBUG_CONFIG_CHANGE_LATCH.countDown();
        });
    }

    private static class TestJavaScriptSnippetEntity extends JavaScriptSnippetEntity {

        private static final String JAVASCRIPT = "function handleEvent() { return {}; }";
        private static final String FUNCTION = "handleEvent";
        private final AtomicBoolean noopExecuted;

        public TestJavaScriptSnippetEntity(AtomicBoolean noopExecuted) {
            super(JAVASCRIPT, FUNCTION);
            this.noopExecuted = noopExecuted;
        }

        @Override
        public String getName() {
            return getClass().getSimpleName();
        }

        @Override
        public PolyglotSource buildSource(CachedFileSystem fileSystem) {
            noopExecuted.set(true);
            return PolyglotSource.builder()
                    .withLanguage(Language.JavaScript)
                    .withCharacters(JAVASCRIPT)
                    .withExports(List.of(FUNCTION))
                    .build();
        }
    }
}
