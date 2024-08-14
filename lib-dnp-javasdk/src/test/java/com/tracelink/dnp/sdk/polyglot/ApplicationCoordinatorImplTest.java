package com.tracelink.dnp.sdk.polyglot;

import com.tracelink.dnp.api.context.configuration.ConfigurationClient;
import com.tracelink.dnp.common.pubsub.CommonTopics;
import com.tracelink.dnp.common.pubsub.VerticleMessenger;
import com.tracelink.dnp.refcount.ReferenceCountedObjectFactory;
import com.tracelink.dnp.sdk.metrics.MetricRegistry;
import com.tracelink.dnp.sdk.models.GenericTLObject;
import com.tracelink.dnp.sdk.pubsub.SdkTopics;
import com.tracelink.dnp.sdk.pubsub.messages.FileContentsChangeMessage;
import com.tracelink.dnp.sdk.utils.CountDownLatchHelper;
import com.tracelink.dnp.sdk.utils.ModuleCollection;
import com.tracelink.dnp.sdk.utils.TestUtils;
import com.tracelink.dnp.sdk.utils.VerticleMessengerBuilder;
import com.tracelink.dnp.utils.parser.JsonObject;
import io.reactivex.Single;
import io.vertx.micrometer.MicrometerMetricsOptions;
import io.vertx.micrometer.VertxPrometheusOptions;
import io.vertx.micrometer.backends.BackendRegistries;
import io.vertx.micrometer.impl.VertxMetricsFactoryImpl;
import org.junit.Before;
import org.junit.BeforeClass;
import org.junit.Test;
import org.mockito.ArgumentCaptor;
import org.mockito.Mockito;
import org.powermock.reflect.Whitebox;

import java.nio.file.Path;
import java.util.Collections;
import java.util.Map;

import static com.tracelink.dnp.utils.DnpUtils.uuid;
import static org.hamcrest.Matchers.is;
import static org.hamcrest.Matchers.not;
import static org.hamcrest.Matchers.notNullValue;
import static org.hamcrest.Matchers.nullValue;
import static org.junit.Assert.assertThat;
import static org.junit.Assert.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.ArgumentMatchers.eq;

public class ApplicationCoordinatorImplTest extends PolyglotTestBase {

    private static final CountDownLatchHelper LATCH_HELPER = new CountDownLatchHelper(1);
    private final String filename = "main.js";
    private VerticleMessenger verticleMessenger;
    private ApplicationCoordinator applicationCoordinator;

    public ApplicationCoordinatorImplTest() {
        super(BASE_ROOT_DIRECTORY.resolve("polyglot/simple"));
    }

    @BeforeClass
    public static void beforeAll() {
        VertxPrometheusOptions vertxPrometheusOptions = new VertxPrometheusOptions().setEnabled(true);

        MicrometerMetricsOptions options = new MicrometerMetricsOptions()
                .setPrometheusOptions(vertxPrometheusOptions)
                .setJvmMetricsEnabled(true)
                .setEnabled(true)
                .setFactory(new VertxMetricsFactoryImpl());

        BackendRegistries.setupBackend(options);
    }

    @Before
    public void beforeEach() {
        super.beforeEach();
        TestUtils.setupMicrometerMetrics();

        verticleMessenger = VerticleMessengerBuilder.builder()
                .withVertx(vertx)
                .withModuleContext(moduleContext)
                .withSubCompleteCallback(LATCH_HELPER::countDown)
                .build(getClass());

        applicationCoordinator = ApplicationCoordinator.builder()
                .withVertx(vertx)
                .withMessenger(verticleMessenger)
                .withMetricRegistry(metricRegistry)
                .withModuleContext(moduleContext)
                .withFileSystem(fileSystem)
                .withLogger(logger)
                .build()
                .get();

        ModuleCollection.addItems(moduleContext, new MetricRegistry(moduleContext));
    }

    @Test
    public void testExecuteEntityGenericTLObject() {
        String data = uuid();
        ApplicationEntity<GenericTLObject> entity = new ApplicationEntity<>(Language.JavaScript, "main",
                rootDirectory.resolve(filename), Collections.singletonList("handleEvent"), GenericTLObject.class);
        testExecuteEntity(entity, data)
                .map(resp -> {
                    assertThat(resp.get("input"), is(data));
                    return resp;
                })
                .test()
                .awaitCount(1)
                .assertNoErrors();
    }

    @Test
    public void testExecuteEntityMainResponse() {
        String data = uuid();
        ApplicationEntity<MainResponse> entity = new ApplicationEntity<>(Language.JavaScript, "main",
                rootDirectory.resolve(filename), Collections.singletonList("handleEvent"), MainResponse.class);
        testExecuteEntity(entity, data)
                .map(resp -> {
                    assertThat(resp.getInput(), is(data));
                    return resp;
                })
                .test()
                .awaitCount(1)
                .assertNoErrors();
    }

    @SuppressWarnings("unchecked")
    @Test
    public void testExecuteNOOP() {
        ConfigurationClient configurationClient = Mockito.mock(ConfigurationClient.class);
        Mockito.when(configurationClient.getValue(eq("jsExecuteTimeoutMs"), anyLong(), any(Class.class))).thenReturn(0L);

        DnpGuestContext dnpContext = Mockito.mock(DnpGuestContext.class);
        Mockito.when(dnpContext.initialize(any())).thenReturn(dnpContext);
        Mockito.when(dnpContext.config()).thenReturn(configurationClient);
        Mockito.when(dnpContext.log()).thenReturn(logger);

        ApplicationEntity<MainResponse> entity = new ApplicationEntity<>(Language.JavaScript, "main",
                rootDirectory.resolve(filename), Collections.singletonList("handleEvent"), MainResponse.class);

        applicationCoordinator.executeNOOP(entity, dnpContext)
                .test()
                .awaitCount(1)
                .assertNoErrors();
    }

    @Test
    public void testAppConfigChange() {
        ReferenceCountedObjectFactory<PolyglotContext> factoryBefore = getFactory("standardFactory");
        assertThat(factoryBefore, is(notNullValue()));

        JsonObject config = JsonObject.of(Map.of("jsPoolOptions", Map.of("maxTotal", 10)));
        publishMessage(CommonTopics.APP_CONFIG_CHANGE, config);

        // Verify the coordinator received the message and recreated the standard pool
        ReferenceCountedObjectFactory<PolyglotContext> poolAfter = getFactory("standardFactory");
        assertThat(poolAfter, is(notNullValue()));
        assertThat(poolAfter, is(not(factoryBefore)));
    }

    @Test
    public void testAppConfigChangeNoPoolChange() {
        ReferenceCountedObjectFactory<PolyglotContext> factoryBefore = getFactory("standardFactory");
        assertThat(factoryBefore, is(notNullValue()));

        JsonObject config = JsonObject.of(Map.of("jsPoolOptions", Map.of("maxTotal", 5)));
        publishMessage(CommonTopics.APP_CONFIG_CHANGE, config);

        // Verify the coordinator did not recreate the standard pool
        ReferenceCountedObjectFactory<PolyglotContext> poolAfter = getFactory("standardFactory");
        assertThat(poolAfter, is(notNullValue()));
        assertThat(poolAfter, is(factoryBefore));
    }

    @Test
    public void testDebugConfigChange() {
        // Enable debugging
        EngineDebugOptions debugOptions = new EngineDebugOptions().withDebugHandlers(Collections.singletonList("main"));
        publishMessage(SdkTopics.REMOTE_DEBUG_CONFIG_CHANGE, JsonObject.mapFrom(debugOptions).get());

        // Verify the coordinator received the message and created the debug pool
        ReferenceCountedObjectFactory<PolyglotContext> factoryBefore = getFactory("debugFactory");
        assertThat(factoryBefore, is(notNullValue()));

        // Disable debugging
        debugOptions.setDebugHandlers(Collections.emptyList());
        publishMessage(SdkTopics.REMOTE_DEBUG_CONFIG_CHANGE, JsonObject.mapFrom(debugOptions).get());

        // Verify the coordinator received the message and deleted the debug pool
        ReferenceCountedObjectFactory<PolyglotContext> factoryAfter = getFactory("debugFactory");
        assertThat(factoryAfter, is(nullValue()));
    }

    @Test
    public void testFileContentsChange() {
        Path file = rootDirectory.resolve(filename);
        FileContentsChangeMessage message = new FileContentsChangeMessage(file.toString());
        publishMessage(SdkTopics.FILE_CONTENTS_CHANGE, message);

        ArgumentCaptor<Path> pathCaptor = ArgumentCaptor.forClass(Path.class);
        Mockito.verify(fileSystem).invalidateCacheFile(pathCaptor.capture());
        assertThat(pathCaptor.getValue(), is(file));
    }

    @SuppressWarnings("unchecked")
    private <T> Single<T> testExecuteEntity(ApplicationEntity<T> entity, String data) {
        ConfigurationClient configurationClient = Mockito.mock(ConfigurationClient.class);
        Mockito.when(configurationClient.getValue(eq("jsExecuteTimeoutMs"), anyLong(), any(Class.class))).thenReturn(0L);

        DnpGuestContext dnpContext = Mockito.mock(DnpGuestContext.class);
        Mockito.when(dnpContext.initialize(any())).thenReturn(dnpContext);
        Mockito.when(dnpContext.config()).thenReturn(configurationClient);
        Mockito.when(dnpContext.log()).thenReturn(logger);

        return applicationCoordinator.executeEntity(entity, dnpContext, 0, "main", data);
    }

    private void publishMessage(String topic, JsonObject data) {
        LATCH_HELPER.reset();
        verticleMessenger.publish(topic, data);
        assertTrue(LATCH_HELPER.await());
    }

    @SuppressWarnings("unchecked")
    private ReferenceCountedObjectFactory<PolyglotContext> getFactory(String name) {
        Map<Language, ApplicationCoordinatorImpl.EntityRunner> runners =
                Whitebox.getInternalState(applicationCoordinator, Map.class);
        ApplicationCoordinatorImpl.EntityRunner runner = runners.get(Language.JavaScript);
        return Whitebox.getInternalState(runner, name);
    }

    private static class MainResponse {
        private String input;

        public String getInput() {
            return input;
        }

        public void setInput(String input) {
            this.input = input;
        }
    }
}
