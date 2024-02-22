package com.tracelink.dnp.sdk.graal;

import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.sdk.context.ModuleContext;
import com.tracelink.dnp.sdk.context.js.DnpContextJs;
import com.tracelink.dnp.sdk.context.js.rx.JavaScriptSnippetEntity;
import com.tracelink.dnp.sdk.metrics.MetricRegistry;
import com.tracelink.dnp.sdk.polyglot.ApplicationCoordinator;
import com.tracelink.dnp.sdk.polyglot.ApplicationEntitySet;
import com.tracelink.dnp.sdk.polyglot.CachedFileSystem;
import com.tracelink.dnp.sdk.polyglot.Language;
import com.tracelink.dnp.sdk.polyglot.PolyglotSource;
import com.tracelink.dnp.sdk.polyglot.RestrictedFileSystem;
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

import java.nio.file.Path;
import java.util.Collections;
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

    private static final CountDownLatchHelper LATCH_HELPER = new CountDownLatchHelper(2);
    private static final AtomicReference<JsonObject> DEBUG_CONFIG_DATA = new AtomicReference<>();
    private static ModuleContext moduleContext;
    private static VerticleMessenger messenger;

    private ContextLogger logger;
    private List<JsEntity> jsEntities;
    private ApplicationEntitySet appEntities;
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
        messenger.subscribe(VerticleTopic.REMOTE_DEBUG_CONFIG_CHANGE, DebugControllerImplTest::onDebugConfigChange);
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
        TestUtils.setupThreading();
        TestUtils.setupMicrometerMetrics();

        logger = Mockito.spy(UnitTestUtils.createUnitTestLogger(getClass()));
        DnpContextJs context = Mockito.mock(DnpContextJs.class);
        Mockito.when(context.log()).thenReturn(logger);
        jsEntities = JsEntitySet.newInstance();
        appEntities = new ApplicationEntitySet();

        CachedFileSystem fileSystem = new RestrictedFileSystem(logger, BASE_ROOT_DIRECTORY, NPM_DIRECTORY);
        ApplicationCoordinator applicationCoordinator = ApplicationCoordinator.builder()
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
                .withJsEntities(jsEntities)
                .withMessenger(messenger)
                .withPoolSupplier(name -> null)
                .build()
                .get();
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

        LATCH_HELPER.reset(7);
        messenger.publish(VerticleTopic.APP_CONFIG_CHANGE, config);
        assertTrue(LATCH_HELPER.await());

        assertThat(DEBUG_CONFIG_DATA.get(), is(notNullValue()));
        assertThat(DEBUG_CONFIG_DATA.get(), is(contextOptions));

        ArgumentCaptor<String> warnMsg = ArgumentCaptor.forClass(String.class);
        Mockito.verify(logger, Mockito.atLeast(3)).warn(warnMsg.capture());
        assertThat(warnMsg.getAllValues().get(2), containsString("JAVASCRIPT DEBUGGING ENABLED"));
    }

    @Test
    public void testOnPoolCreate() {
        AtomicBoolean noopExecuted = new AtomicBoolean(false);
        var jsEntity = new TestJsEntity(noopExecuted);
        var appEntity = new TestJavaScriptSnippetEntity(noopExecuted);

        jsEntities.add(jsEntity);
        appEntities.add(appEntity);

        // Update config to turn on debugging
        LATCH_HELPER.reset(3);
        JsContextOptions jsContextOptions = new JsContextOptions()
                .withInspect("localhost:1234")
                .withDebugHandlers(List.of(jsEntity.getName(), appEntity.getName()));
        JsonObject config = new JsonObject().put("jsContextOptions", JsonObject.mapFrom(jsContextOptions).get());
        messenger.publish(VerticleTopic.APP_CONFIG_CHANGE, config);
        assertTrue(LATCH_HELPER.await());

        // Notify of new pool created
        LATCH_HELPER.reset(3);
        ContextPoolCreatedMessage message =
                new ContextPoolCreatedMessage("testPool", ContextPoolType.DEBUG, new GenericObjectPoolConfig<>(), Map.of());
        messenger.publish(VerticleTopic.CONTEXT_POOL_CREATED, message);
        assertTrue(LATCH_HELPER.await());

        assertTrue(noopExecuted.get());
    }

    private static Completable onDebugConfigChange(JsonObject data) {
        return Completable.fromAction(() -> {
            System.out.println("**** onDebugConfigChange " + data);
            DEBUG_CONFIG_DATA.set(MessageHelper.removeSequenceNumber(data));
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
