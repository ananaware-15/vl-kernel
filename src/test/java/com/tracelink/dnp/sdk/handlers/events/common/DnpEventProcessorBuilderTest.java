package com.tracelink.dnp.sdk.handlers.events.common;

import com.tracelink.dnp.api.context.DnpContext;
import com.tracelink.dnp.api.context.rx.DnpContextRx;
import com.tracelink.dnp.api.handlers.events.DnpEventHandler;
import com.tracelink.dnp.api.handlers.events.rx.DnpEventHandlerRx;
import com.tracelink.dnp.sdk.authzclient.VaultKeyLoader;
import com.tracelink.dnp.sdk.authzclient.opa.TLOpaClient;
import com.tracelink.dnp.sdk.context.ModuleContext;
import com.tracelink.dnp.sdk.handlers.events.DnpEventProcessor;
import com.tracelink.dnp.sdk.handlers.events.TLEventProcessor;
import com.tracelink.dnp.sdk.handlers.events.rx.DnpEventProcessorRx;
import com.tracelink.dnp.sdk.metrics.DefaultMetricRegistry;
import com.tracelink.dnp.sdk.metrics.MetricTestUtils;
import com.tracelink.dnp.sdk.models.HelloRequest;
import com.tracelink.dnp.sdk.models.HelloResponse;
import com.tracelink.dnp.utils.functional.Try;
import com.tracelink.dnp.utils.parser.JsonObject;
import io.reactivex.Single;
import io.vertx.micrometer.backends.BackendRegistries;
import io.vertx.reactivex.core.Vertx;
import io.vertx.reactivex.core.eventbus.EventBus;
import org.junit.Before;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.junit.runners.BlockJUnit4ClassRunner;
import org.mockito.Mock;
import org.powermock.core.classloader.annotations.PowerMockIgnore;
import org.powermock.core.classloader.annotations.PrepareForTest;
import org.powermock.modules.junit4.PowerMockRunner;
import org.powermock.modules.junit4.PowerMockRunnerDelegate;

import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.atomic.AtomicReference;

import static org.hamcrest.Matchers.instanceOf;
import static org.hamcrest.Matchers.is;
import static org.hamcrest.Matchers.not;
import static org.hamcrest.Matchers.nullValue;
import static org.junit.Assert.assertThat;
import static org.powermock.api.mockito.PowerMockito.mock;
import static org.powermock.api.mockito.PowerMockito.when;

@SuppressWarnings("rawtypes")
@RunWith(PowerMockRunner.class)
@PowerMockRunnerDelegate(BlockJUnit4ClassRunner.class)
@PowerMockIgnore({"com.sun.org.apache.xerces.*", "javax.xml.*", "org.xml.*", "javax.management.*"})
@PrepareForTest({BackendRegistries.class, DefaultMetricRegistry.class})
public class DnpEventProcessorBuilderTest {
    private MetricTestUtils metricTestUtils;
    private static final ExecutorService threadPool = Executors.newFixedThreadPool(1);
    private VaultKeyLoader vaultKeyLoader;

    @Mock
    private Vertx vertx;
    
    @Mock
    private TLOpaClient opaClient;

    @Before
    public void beforeEach() {
        vertx = mock(Vertx.class);
        opaClient = mock(TLOpaClient.class);
        EventBus eventBus = mock(EventBus.class);
        when(vertx.eventBus()).thenReturn(eventBus);
        vaultKeyLoader = mock(VaultKeyLoader.class);
        metricTestUtils = new MetricTestUtils();
    }

    @Test
    public void testMissing() {
        io.vertx.core.json.JsonObject jsonObject = new io.vertx.core.json.JsonObject();
        jsonObject.put("deploymentName", "dep1");
        jsonObject.put("provider", "tracelink");
        jsonObject.put("moduleName", "module-unit-test");
        jsonObject.put("buildName", "build1");
        jsonObject.put("appName", "app1");
        jsonObject.put("manifestId", "manifest1");

        ModuleContext moduleContext = ModuleContext.fromConfig(jsonObject);

        new DnpEventProcessorBuilder()
                .withVertx(null)
                .withOpaClient(opaClient)
                .withThreadPool(threadPool)
                .withModuleConfig(new JsonObject())
                .withModuleContext(moduleContext)
                .buildNonRx("test")
                .test()
                .assertError(ex -> ex instanceof IllegalArgumentException
                        && ex.getMessage().contains("vertx")
                        && ex.getMessage().contains("eventHandler"));
    }

    @Test
    public void testSuccessSync() {
        AtomicReference<DnpEventProcessor> processorRef = new AtomicReference<>();

        io.vertx.core.json.JsonObject jsonObject = new io.vertx.core.json.JsonObject();
        jsonObject.put("deploymentName", "dep1");
        jsonObject.put("provider", "tracelink");
        jsonObject.put("moduleName", "module-unit-test");
        jsonObject.put("buildName", "build1");
        jsonObject.put("appName", "app1");
        // Test with manifestId
        jsonObject.put("manifestId", "manifest1");

        ModuleContext moduleContext = ModuleContext.fromConfig(jsonObject);
        String prefix = moduleContext.getPrefix();

        DnpEventProcessorBuilder.forHandler(new MyDnpEventHandler())
                .withVertx(vertx)
                .withThreadPool(threadPool)
                .withOpaClient(opaClient)
                .withModuleConfig(new JsonObject())
                .withModuleContext(moduleContext)
                .withLicensePlate("12345")
                .withVaultKeyLoader(vaultKeyLoader)
                .buildNonRx(prefix)
                .doOnSuccess(processorRef::set)
                .test()
                .assertNoErrors();

        DnpEventProcessor processor = processorRef.get();
        assertThat(processor, is(not(nullValue())));
        assertThat(processor.getPrefix(), is("dep1:manifest1:tracelink:module-unit-test:build1:app1:"));
    }

    @Test
    public void testSuccessRx() {
        AtomicReference<DnpEventProcessorRx> processorRef = new AtomicReference<>();

        io.vertx.core.json.JsonObject jsonObject = new io.vertx.core.json.JsonObject();
        jsonObject.put("deploymentName", "dep1");
        jsonObject.put("provider", "tracelink");
        jsonObject.put("moduleName", "module-unit-test");
        jsonObject.put("buildName", "build1");
        jsonObject.put("appName", "app1");
        // Test with appversionId
        jsonObject.put("appversionId", "appversion1");

        ModuleContext moduleContext = ModuleContext.fromConfig(jsonObject);
        String prefix = moduleContext.getPrefix();

        DnpEventProcessorBuilder.forHandler(new MyDnpEventHandlerRx())
                .withVertx(vertx)
                .withThreadPool(threadPool)
                .withOpaClient(opaClient)
                .withModuleConfig(new JsonObject())
                .withModuleContext(moduleContext)
                .withLicensePlate("12345")
                .withVaultKeyLoader(vaultKeyLoader)
                .buildRx(prefix)
                .doOnSuccess(processorRef::set)
                .test()
                .assertNoErrors();

        DnpEventProcessorRx processor = processorRef.get();
        assertThat(processor, is(not(nullValue())));
        assertThat(processor.getPrefix(), is("dep1:appversion1:tracelink:module-unit-test:build1:app1:"));
    }

    @Test
    public void testSuccessGeneric() {
        AtomicReference<TLEventProcessor> processorRef = new AtomicReference<>();

        io.vertx.core.json.JsonObject jsonObject = new io.vertx.core.json.JsonObject();
        jsonObject.put("deploymentName", "dep1");
        jsonObject.put("provider", "tracelink");
        jsonObject.put("moduleName", "module-unit-test");
        jsonObject.put("buildName", "build1");
        jsonObject.put("appName", "app1");
        jsonObject.put("appversionId", "appversion1");

        ModuleContext moduleContext = ModuleContext.fromConfig(jsonObject);
        String prefix = moduleContext.getPrefix();

        DnpEventProcessorBuilder.forHandler(new MyDnpEventHandlerRx())
                .withVertx(vertx)
                .withThreadPool(threadPool)
                .withOpaClient(opaClient)
                .withModuleConfig(new JsonObject())
                .withModuleContext(moduleContext)
                .withLicensePlate("12345")
                .withVaultKeyLoader(vaultKeyLoader)
                .build(prefix)
                .doOnSuccess(processorRef::set)
                .test()
                .assertNoErrors();

        TLEventProcessor processor = processorRef.get();
        assertThat(processor, is(not(nullValue())));
        assertThat(processor, is(instanceOf(DnpEventProcessorRx.class)));
        assertThat(processor.getPrefix(), is("dep1:appversion1:tracelink:module-unit-test:build1:app1:"));
    }

    @Test
    public void testSuccessUnknown() {
        AtomicReference<TLEventProcessor> processorRef = new AtomicReference<>();
        io.vertx.core.json.JsonObject jsonObject = new io.vertx.core.json.JsonObject();
        jsonObject.put("deploymentName", "dep1");
        jsonObject.put("provider", "tracelink");
        jsonObject.put("moduleName", "module-unit-test");
        jsonObject.put("buildName", "build1");
        jsonObject.put("appName", "app1");
        // Test with manifestId
        jsonObject.put("manifestId", "manifest1");

        ModuleContext moduleContext = ModuleContext.fromConfig(jsonObject);
        String prefix = moduleContext.getPrefix();

        Object handler = new MyDnpEventHandlerRx();

        DnpEventProcessorBuilder.forHandler(handler)
                .withVertx(vertx)
                .withThreadPool(threadPool)
                .withOpaClient(opaClient)
                .withModuleConfig(new JsonObject())
                .withModuleContext(moduleContext)
                .withLicensePlate("12345")
                .withVaultKeyLoader(vaultKeyLoader)
                .build(prefix)
                .doOnSuccess(processorRef::set)
                .test()
                .assertNoErrors();

        TLEventProcessor processor = processorRef.get();
        assertThat(processor, is(not(nullValue())));
        assertThat(processor, is(instanceOf(DnpEventProcessorRx.class)));
        assertThat(processor.getPrefix(), is("dep1:manifest1:tracelink:module-unit-test:build1:app1:"));
    }

    public static class MyDnpEventHandler
            extends DnpEventHandler<HelloRequest, HelloResponse> {

        @Override
        public Try<HelloResponse> processEvent(DnpContext context, HelloRequest event) {
            return Try.success(new HelloResponse("Hi"));
        }
    }

    public static class MyDnpEventHandlerRx
            extends DnpEventHandlerRx<HelloRequest, HelloResponse> {

        @Override
        public Single<HelloResponse> processEvent(DnpContextRx context, HelloRequest event) {
            return Single.just(new HelloResponse("Hi"));
        }
    }
}
