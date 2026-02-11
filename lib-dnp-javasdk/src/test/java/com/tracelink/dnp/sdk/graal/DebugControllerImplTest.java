package com.tracelink.dnp.sdk.graal;

import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.api.exceptions.BadRequestException;
import com.tracelink.dnp.common.pubsub.CommonTopics;
import com.tracelink.dnp.common.pubsub.MessageHelper;
import com.tracelink.dnp.common.pubsub.VerticleMessenger;
import com.tracelink.dnp.polyglot.ApplicationCoordinator;
import com.tracelink.dnp.polyglot.ApplicationEntitySet;
import com.tracelink.dnp.polyglot.CachedFileSystem;
import com.tracelink.dnp.polyglot.ContextPoolType;
import com.tracelink.dnp.polyglot.EngineDebugOptions;
import com.tracelink.dnp.polyglot.Language;
import com.tracelink.dnp.polyglot.ObjectPoolOptions;
import com.tracelink.dnp.polyglot.PolyglotSource;
import com.tracelink.dnp.polyglot.RestrictedFileSystem;
import com.tracelink.dnp.polyglot.pubsub.PolyglotTopics;
import com.tracelink.dnp.polyglot.pubsub.messages.ContextPoolCreatedMessage;
import com.tracelink.dnp.sdk.appregister.ConditionEventScanRecord;
import com.tracelink.dnp.sdk.appregister.EventScanRecord;
import com.tracelink.dnp.sdk.appregister.MessageScanRecord;
import com.tracelink.dnp.sdk.appregister.TLAppScannerResults;
import com.tracelink.dnp.sdk.appregister.TransitionEventScanRecord;
import com.tracelink.dnp.sdk.context.ModuleContext;
import com.tracelink.dnp.sdk.context.js.DnpContextJs;
import com.tracelink.dnp.sdk.context.js.rx.JavaScriptSnippetEntity;
import com.tracelink.dnp.sdk.metrics.MetricRegistry;
import com.tracelink.dnp.sdk.models.moduledef.ConditionEventHandlerInfo;
import com.tracelink.dnp.sdk.models.moduledef.EventHandler;
import com.tracelink.dnp.sdk.models.moduledef.MessageHandler;
import com.tracelink.dnp.sdk.models.moduledef.TransitionEventHandlerInfo;
import com.tracelink.dnp.sdk.utils.CountDownLatchHelper;
import com.tracelink.dnp.sdk.utils.TestUtils;
import com.tracelink.dnp.sdk.utils.VerticleMessengerBuilder;
import com.tracelink.dnp.sdk.utils.VertxHelper;
import com.tracelink.dnp.systemdebug.js.remotedebug.RemoteDebugConfig;
import com.tracelink.dnp.systemdebug.js.remotedebug.RemoteDebugInfo;
import com.tracelink.dnp.testutils.UnitTestUtils;
import com.tracelink.dnp.utils.parser.JsonObject;
import io.reactivex.Completable;
import io.reactivex.exceptions.CompositeException;
import io.reactivex.schedulers.Schedulers;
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
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;
import java.util.stream.Collectors;

import static com.tracelink.dnp.sdk.graal.DebugControllerImpl.INITIAL_DEBUG_PORT;
import static com.tracelink.dnp.utils.DnpUtils.uuid;
import static org.hamcrest.MatcherAssert.assertThat;
import static org.hamcrest.Matchers.blankOrNullString;
import static org.hamcrest.Matchers.contains;
import static org.hamcrest.Matchers.containsString;
import static org.hamcrest.Matchers.hasItem;
import static org.hamcrest.Matchers.instanceOf;
import static org.hamcrest.Matchers.is;
import static org.hamcrest.Matchers.not;
import static org.hamcrest.Matchers.notNullValue;
import static org.hamcrest.Matchers.startsWith;
import static org.junit.Assert.assertTrue;

@RunWith(PowerMockRunner.class)
@PowerMockRunnerDelegate(BlockJUnit4ClassRunner.class)
@PowerMockIgnore({"com.sun.org.apache.xerces.*", "javax.xml.*", "org.xml.*", "javax.management.*"})
@PrepareForTest({Schedulers.class})
public class DebugControllerImplTest {

    private static final Path BASE_ROOT_DIRECTORY = Path.of("target/test-classes").toAbsolutePath();
    private static final Path NPM_DIRECTORY = BASE_ROOT_DIRECTORY.resolve("node_modules");

    private static final String TEST_EVENT = "app:test-event:v1";
    private static final String PATH_TO_TEST_EVENT_FILE = "path/to/test-event-file";
    private static final String TEST_MESSAGE_TYPE = "app:test-message-type:v1";
    private static final String TEST_MESSAGE_SERVICE = "app:test-message-service";
    private static final String PATH_TO_TEST_MESSAGE_FILE = "path/to/test-message-file";
    private static final String TEST_CONDITION_FROM = "fromStateCon";
    private static final String TEST_CONDITION_TO = "toStateCon";
    private static final String TEST_CONDITION_OBJECT_TYPE = "objectTypeCon";
    private static final String PATH_TO_TEST_CONDITION_FILE = "path/to/test-condition-file";
    private static final String TEST_TRANSITION_FROM = "fromStateTra";
    private static final String TEST_TRANSITION_TO = "toStateTra";
    private static final String TEST_TRANSITION_OBJECT_TYPE = "objectTypeTra";
    private static final String PATH_TO_TEST_TRANSITION_FILE = "path/to/test-transition-file";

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
        messenger.subscribe(PolyglotTopics.REMOTE_DEBUG_CONFIG_CHANGE, DebugControllerImplTest::onDebugConfigChange);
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
                .withModuleInfo(moduleContext)
                .withFileSystem(fileSystem)
                .withLogger(logger)
                .build()
                .get();

        // Add an event handler and a message handler to the scanner results
        EventHandler eventHandlerInfo = new EventHandler()
                .withInput(TEST_EVENT).withHandler(PATH_TO_TEST_EVENT_FILE);

        MessageHandler messageHandlerInfo = new MessageHandler()
                .withMessageType(TEST_MESSAGE_TYPE).withMessageService(TEST_MESSAGE_SERVICE)
                .withHandler(PATH_TO_TEST_MESSAGE_FILE);

        ConditionEventHandlerInfo conditionHandlerInfo = new ConditionEventHandlerInfo()
                .withFromState(TEST_CONDITION_FROM).withToState(TEST_CONDITION_TO)
                .withObjectType(TEST_CONDITION_OBJECT_TYPE).withHandler(PATH_TO_TEST_CONDITION_FILE);

        TransitionEventHandlerInfo transitionHandlerInfo = new TransitionEventHandlerInfo()
                .withFromState(TEST_TRANSITION_FROM).withToState(TEST_TRANSITION_TO)
                .withObjectType(TEST_TRANSITION_OBJECT_TYPE).withHandler(PATH_TO_TEST_TRANSITION_FILE);

        TLAppScannerResults scannerResults = new TLAppScannerResults()
                .withEventHandlers(Collections.singletonList(new EventScanRecord(eventHandlerInfo)))
                .withMessageHandlers(Collections.singletonList(new MessageScanRecord(messageHandlerInfo)))
                .withConditionHandlers(Collections.singletonList(new ConditionEventScanRecord(conditionHandlerInfo)))
                .withTransitionHandlers(Collections.singletonList(new TransitionEventScanRecord(transitionHandlerInfo)));

        debugController = DebugControllerImpl.builder()
                .withAppEntities(appEntities)
                .withCoordinator(applicationCoordinator)
                .withConfig(new JsonObject())
                .withContext(context)
                .withMessenger(messenger)
                .withScannerResults(scannerResults)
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
                .withInspect("9999")
                .withDebuggingSource(PATH_TO_TEST_EVENT_FILE);
        JsonObject contextOptions = JsonObject.mapFrom(jsContextOptions).get();
        JsonObject config = new JsonObject().put("jsContextOptions", contextOptions);

        messenger.publish(CommonTopics.APP_CONFIG_CHANGE, config);
        assertTrue(DEBUG_CONFIG_CHANGE_LATCH.await());

        assertThat(DEBUG_CONFIG_DATA.get(), is(notNullValue()));
        assertThat(DEBUG_CONFIG_DATA.get(), is(contextOptions));

        ArgumentCaptor<String> warnMsg = ArgumentCaptor.forClass(String.class);
        Mockito.verify(logger, Mockito.atLeast(1)).warn(warnMsg.capture());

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
                new ContextPoolCreatedMessage("testPool", ContextPoolType.DEBUG, new ObjectPoolOptions(), Map.of());
        messenger.publish(PolyglotTopics.CONTEXT_POOL_CREATED, message);
        assertTrue(LATCH_HELPER.await());

        assertTrue(noopExecuted.get());
    }

    @Test
    public void testUpdateConfigEnableDebugging() throws NoSuchFieldException, IllegalAccessException {
        // Construct remote debug config
        RemoteDebugConfig remoteDebugConfig = new RemoteDebugConfig()
                .withEvent(TEST_EVENT)
                .withMessage(TEST_MESSAGE_TYPE, TEST_MESSAGE_SERVICE)
                .withCondition(TEST_CONDITION_FROM, TEST_CONDITION_TO, TEST_CONDITION_OBJECT_TYPE)
                .withTransition(TEST_TRANSITION_FROM, TEST_TRANSITION_TO, TEST_TRANSITION_OBJECT_TYPE);

        RemoteDebugInfo remoteDebugInfo = debugController.updateConfig(remoteDebugConfig, logger)
                .test()
                .awaitCount(1)
                .assertNoErrors()
                .values().get(0);
        assertThat(remoteDebugInfo, is(notNullValue()));
        assertThat(remoteDebugInfo.getPath(), is(not(blankOrNullString())));
        assertThat(remoteDebugInfo.getPort(), is(INITIAL_DEBUG_PORT));

        JsonObject debugCfgChangeMsg = DEBUG_CONFIG_DATA.get();
        assertThat(debugCfgChangeMsg, is(notNullValue()));
        EngineDebugOptions engineDebugOptions = EngineDebugOptions.fromConfig(debugCfgChangeMsg);
        assertThat(engineDebugOptions.isDebugEnabled(), is(true));
        assertThat(engineDebugOptions.getInspect(), is("0.0.0.0:" + remoteDebugInfo.getPort()));
        assertThat(engineDebugOptions.getPath(), is(remoteDebugInfo.getPath()));
        assertThat(engineDebugOptions.getHandlers(),
                contains(PATH_TO_TEST_EVENT_FILE, PATH_TO_TEST_MESSAGE_FILE, PATH_TO_TEST_CONDITION_FILE, PATH_TO_TEST_TRANSITION_FILE));

        ArgumentCaptor<String> warnMsg = ArgumentCaptor.forClass(String.class);
        Mockito.verify(logger, Mockito.atLeastOnce()).warn(warnMsg.capture());
        assertThat(warnMsg.getValue(), containsString("JAVASCRIPT DEBUGGING ENABLED"));

        // Make sure isDebugEnabled is set to true
        var field = DebugControllerImpl.class.getDeclaredField("isDebugEnabled");
        field.setAccessible(true);
        Boolean value = (Boolean) field.get(debugController);
        assertThat(value, is(true));
    }

    @Test
    public void testUpdateConfigDisableDebugging() throws NoSuchFieldException, IllegalAccessException {
        // Use reflection to set isDebugEnabled to true
        var field = DebugControllerImpl.class.getDeclaredField("isDebugEnabled");
        field.setAccessible(true);
        field.set(debugController, true);

        RemoteDebugConfig remoteDebugConfig = new RemoteDebugConfig();
        RemoteDebugInfo remoteDebugInfo = debugController.updateConfig(remoteDebugConfig, logger)
                .test()
                .awaitCount(1)
                .assertNoErrors()
                .values().get(0);
        assertThat(remoteDebugInfo, is(notNullValue()));
        assertThat(remoteDebugInfo.getPath(), is(blankOrNullString()));
        assertThat(remoteDebugInfo.getPort(), is(0));

        JsonObject debugCfgChangeMsg = DEBUG_CONFIG_DATA.get();
        assertThat(debugCfgChangeMsg, is(notNullValue()));
        EngineDebugOptions engineDebugOptions = EngineDebugOptions.fromConfig(debugCfgChangeMsg);
        assertThat(engineDebugOptions.isDebugEnabled(), is(false));

        ArgumentCaptor<String> warnMsg = ArgumentCaptor.forClass(String.class);
        Mockito.verify(logger, Mockito.atLeastOnce()).warn(warnMsg.capture());
        assertThat(warnMsg.getValue(), containsString("JAVASCRIPT DEBUGGING DISABLED"));
    }

    @Test
    public void testUpdateConfigNoChangeDebugging() throws NoSuchFieldException, IllegalAccessException {
        // Use reflection to set isDebugEnabled to true
        var field = DebugControllerImpl.class.getDeclaredField("isDebugEnabled");
        field.setAccessible(true);
        field.set(debugController, true);

        RemoteDebugConfig remoteDebugConfig = new RemoteDebugConfig().withEvent(TEST_EVENT);
        debugController.updateConfig(remoteDebugConfig, logger)
                .test()
                .awaitCount(1)
                .assertError(BadRequestException.class)
                .assertErrorMessage("JavaScript debugging is already enabled");
    }

    @Test
    public void testUpdateConfigNoChangeNotDebugging() {
        RemoteDebugConfig remoteDebugConfig = new RemoteDebugConfig();
        debugController.updateConfig(remoteDebugConfig, logger)
                .test()
                .awaitCount(1)
                .assertError(BadRequestException.class)
                .assertErrorMessage("JavaScript debugging is not active");
    }

    @Test
    public void testUnresolvedHandler() {
        RemoteDebugConfig remoteDebugConfig = new RemoteDebugConfig().withEvent(TEST_EVENT + "1");
        debugController.updateConfig(remoteDebugConfig, logger)
                .doOnError(Throwable::printStackTrace)
                .test()
                .awaitCount(1)
                .assertError(BadRequestException.class)
                .assertError(ex -> {
                    assertThat(ex.getMessage(), startsWith("No handler found for event"));
                    return true;
                });
    }

    @Test
    public void testUnresolvedHandlers() {
        RemoteDebugConfig remoteDebugConfig = new RemoteDebugConfig()
                .withEvent(TEST_EVENT + "1")
                .withMessage(TEST_MESSAGE_TYPE + "1", TEST_MESSAGE_SERVICE)
                .withCondition(TEST_CONDITION_FROM, TEST_CONDITION_TO, TEST_CONDITION_OBJECT_TYPE + "_foo")
                .withTransition(TEST_TRANSITION_FROM, TEST_TRANSITION_TO, TEST_TRANSITION_OBJECT_TYPE + "_f00");

        debugController.updateConfig(remoteDebugConfig, logger)
                .doOnError(Throwable::printStackTrace)
                .test()
                .awaitCount(1)
                .assertError(BadRequestException.class)
                .assertErrorMessage("Multiple errors occurred while parsing config")
                .assertError(ex -> {
                    var cause = ex.getCause();
                    assertThat(cause, is(instanceOf(CompositeException.class)));

                    CompositeException cex = (CompositeException) cause;
                    assertThat(cex.size(), is(4));

                    List<Throwable> exceptions = cex.getExceptions();
                    exceptions.forEach(t -> assertThat(t, is(instanceOf(BadRequestException.class))));

                    List<String> msgs = exceptions.stream().map(Throwable::getMessage).collect(Collectors.toList());
                    assertThat(msgs, hasItem(startsWith("No handler found for event")));
                    assertThat(msgs, hasItem(startsWith("No handler found for messageType")));
                    assertThat(msgs, hasItem(startsWith("No handler found for condition")));
                    assertThat(msgs, hasItem(startsWith("No handler found for transition")));
                    return true;
                });

    }

    private static Completable onDebugConfigChange(JsonObject data) {
        return Completable.fromAction(() -> {
            System.out.println("**** onDebugConfigChange " + data);
            DEBUG_CONFIG_DATA.set(MessageHelper.removeSequenceNumber(data));
            DEBUG_CONFIG_CHANGE_LATCH.countDown();
        }).andThen(Completable.fromAction(() -> {
            ContextPoolCreatedMessage msg =
                    new ContextPoolCreatedMessage("pool-name", ContextPoolType.DEBUG, new ObjectPoolOptions(), Collections.emptyMap());
            messenger.publish(PolyglotTopics.CONTEXT_POOL_CREATED, msg);
        }));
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
