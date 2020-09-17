package com.tracelink.dnp.sdk.context;

import com.google.common.collect.Maps;
import com.tracelink.dnp.api.context.DnpContext;
import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.api.context.rx.DnpContextRx;
import com.tracelink.dnp.api.handlers.events.DnpEventHandler;
import com.tracelink.dnp.api.handlers.events.rx.DnpEventHandlerRx;
import com.tracelink.dnp.pojos.headers.HeaderContextV2;
import com.tracelink.dnp.pojos.headers.internalrequestheaderv2.HeadersInternalRequestHeaderV2;
import com.tracelink.dnp.sdk.authzclient.VaultKeyLoader;
import com.tracelink.dnp.sdk.authzclient.opa.TLOpaClient;
import com.tracelink.dnp.sdk.authzclient.policy.TLPolicyLoader;
import com.tracelink.dnp.sdk.config.MPFConfigRetrieverRegistry;
import com.tracelink.dnp.sdk.context.worldview.TLDBDelegator;
import com.tracelink.dnp.sdk.context.worldview.TLDBDelegatorsCache;
import com.tracelink.dnp.sdk.handlers.events.TLEventProcessor;
import com.tracelink.dnp.sdk.handlers.events.common.DnpEventProcessorBuilder;
import com.tracelink.dnp.sdk.models.HelloRequest;
import com.tracelink.dnp.sdk.models.HelloResponse;
import com.tracelink.dnp.sdk.mpf.produce.ProducerRegistry;
import com.tracelink.dnp.utils.functional.Try;
import com.tracelink.dnp.utils.parser.JsonObject;
import com.tracelink.wvcache.WVCacheConfigurationSettings;
import com.tracelink.wvcache.wvcache.MemcachedClientDelegate;

import io.reactivex.Single;
import io.vertx.reactivex.core.Vertx;
import io.vertx.reactivex.core.eventbus.EventBus;
import org.junit.Before;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.junit.runners.BlockJUnit4ClassRunner;
import org.mockito.Mock;
import org.mockito.Spy;
import org.powermock.api.mockito.PowerMockito;
import org.powermock.core.classloader.annotations.PowerMockIgnore;
import org.powermock.core.classloader.annotations.PrepareForTest;
import org.powermock.modules.junit4.PowerMockRunner;
import org.powermock.modules.junit4.PowerMockRunnerDelegate;
import org.powermock.reflect.Whitebox;

import java.util.Map;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;

import static com.tracelink.dnp.sdk.database.worldview.util.TLDBTestUtils.mockTLDBClientRxInit;
import static com.tracelink.dnp.utils.DnpUtils.utcNow;
import static com.tracelink.dnp.utils.DnpUtils.uuid;
import static org.hamcrest.Matchers.instanceOf;
import static org.hamcrest.Matchers.is;
import static org.hamcrest.Matchers.not;
import static org.hamcrest.Matchers.nullValue;
import static org.junit.Assert.assertThat;
import static org.powermock.api.mockito.PowerMockito.mock;

@RunWith(PowerMockRunner.class)
@PowerMockRunnerDelegate(BlockJUnit4ClassRunner.class)
@PrepareForTest({TLDBDelegator.class})
@PowerMockIgnore({"com.sun.org.apache.xerces.*", "javax.xml.*", "org.xml.*", "javax.management.*"})
public class DnpContextBuilderTest extends ContextTestHelper {

    private static final ExecutorService threadPool = Executors.newFixedThreadPool(1);
    private JsonObject defaultConfig;
    private HeadersInternalRequestHeaderV2 header;
    private ModuleContext moduleContext;

    @Mock
    protected ContextLogger contextLogger;

    @Mock
    protected Vertx vertx;

    @Mock
    protected EventBus eventBus;
    
    @Mock
    protected TLOpaClient opaClient;

    @Mock
    protected TLPolicyLoader policyLoader;

    @Spy
    protected Map<WVCacheConfigurationSettings, MemcachedClientDelegate>
        memcachedClientDelegateMap = Maps.newConcurrentMap();

    protected VaultKeyLoader vaultKeyLoader;

    @Before
    public void beforeEach() throws Exception {
        super.beforeEach();
        io.vertx.core.json.JsonObject jsonObject = new io.vertx.core.json.JsonObject();
        jsonObject.put("deploymentName", "dep1");
        jsonObject.put("provider", "tracelink");
        jsonObject.put("moduleName", "module-unit-test");
        jsonObject.put("buildName", "build1");
        jsonObject.put("appName", "app1");

        contextLogger = mock(ContextLogger.class);
        vertx = mock(Vertx.class);
        eventBus = mock(EventBus.class);
        vaultKeyLoader = mock(VaultKeyLoader.class);
        policyLoader = mock(TLPolicyLoader.class);
        opaClient = mock(TLOpaClient.class);
        PowerMockito.when(vertx.eventBus()).thenReturn(eventBus);
        Whitebox.setInternalState(MPFConfigRetrieverRegistry.getInstance(), "initialized", true);
        Whitebox.setInternalState(ProducerRegistry.getInstance(), "initialized", true);

        defaultConfig = new JsonObject();
        defaultConfig.put("initialOwner", "test");
        defaultConfig.put("initialInternalDataSpace", "test");
        defaultConfig.put("initialOutboundDataSpace", "test");

        header = buildHeader();
        mockTLDBClientRxInit();
        TLDBDelegatorsCache.getInstance().init(vertx);

        moduleContext = buildModuleContext();
    }

    @Test
    public void testBuildByTypeRx() {
        DnpContextBuilder builder = fill(DnpContextBuilder.ofType(DnpContextBuilder.BuilderType.RX));
        
        builder.build()
                .doOnSuccess(tlContext -> { 
                    assertThat(tlContext, is(not(nullValue())));
                    assertThat(tlContext, is(instanceOf(DnpContextRx.class)));
                    assertThat(tlContext.log(), is(contextLogger)); 
                })
                .test()
                .awaitDone(5, TimeUnit.SECONDS)
                .assertComplete();
        

        builder.buildRx()
                .doOnSuccess(dnpContextRx -> {
                    assertThat(dnpContextRx, is(not(nullValue())));
                    assertThat(dnpContextRx.log(), is(contextLogger));            
                })
                .test()
                .awaitDone(5, TimeUnit.SECONDS)
                .assertComplete();
        
    }

    @Test
    public void testBuildByTypeNonRx() {
        DnpContextBuilder builder = fill(DnpContextBuilder.ofType(DnpContextBuilder.BuilderType.NON_RX));

        builder.build()
                .doOnSuccess(tlContext -> {
                    assertThat(tlContext, is(not(nullValue())));
                    assertThat(tlContext, is(instanceOf(DnpContext.class)));
                    assertThat(tlContext.log(), is(contextLogger));
                })
                .test()
                .awaitDone(5, TimeUnit.SECONDS)
                .assertComplete();


        builder.buildNonRx()
                .doOnSuccess(dnpContextRx -> {
                    assertThat(dnpContextRx, is(not(nullValue())));
                    assertThat(dnpContextRx.log(), is(contextLogger));
                })
                .test()
                .awaitDone(5, TimeUnit.SECONDS)
                .assertComplete();
    }

    @Test
    public void testBuildByProcessorRx() {
        TLEventProcessor processor = buildProcessor(DnpEventProcessorBuilder.forHandler(new MyDnpEventHandlerRx()));

        DnpContextBuilder builder = fill(DnpContextBuilder.forProcessor(processor));

        builder.build()
                .doOnSuccess(tlContext -> {
                    assertThat(tlContext, is(not(nullValue())));
                    assertThat(tlContext, is(instanceOf(DnpContextRx.class)));
                    assertThat(tlContext.log(), is(contextLogger));
                })
                .test()
                .awaitDone(5, TimeUnit.SECONDS)
                .assertComplete();


        builder.buildRx()
                .doOnSuccess(dnpContextRx -> {
                    assertThat(dnpContextRx, is(not(nullValue())));
                    assertThat(dnpContextRx.log(), is(contextLogger));
                })
                .test()
                .awaitDone(5, TimeUnit.SECONDS)
                .assertComplete();
    }

    @Test
    public void testBuildByProcessorNonRx() {
        TLEventProcessor processor = buildProcessor(DnpEventProcessorBuilder.forHandler(new MyDnpEventHandler()));

        DnpContextBuilder builder = fill(DnpContextBuilder.forProcessor(processor));

        builder.build()
                .doOnSuccess(tlContext -> {
                    assertThat(tlContext, is(not(nullValue())));
                    assertThat(tlContext, is(instanceOf(DnpContext.class)));
                    assertThat(tlContext.log(), is(contextLogger));
                })
                .test()
                .awaitDone(5, TimeUnit.SECONDS)
                .assertComplete();


        builder.buildNonRx()
                .doOnSuccess(dnpContextRx -> {
                    assertThat(dnpContextRx, is(not(nullValue())));
                    assertThat(dnpContextRx.log(), is(contextLogger));
                })
                .test()
                .awaitDone(5, TimeUnit.SECONDS)
                .assertComplete();
    }

    private DnpContextBuilder fill(DnpContextBuilder builder) {
        return builder.withConfig(defaultConfig)
                .withHeader(header)
                .withLogger(contextLogger)
                .withModuleContext(moduleContext)
                .withVertx(vertx)
                .withPolicyLoader(policyLoader)
                .withOpaClient(opaClient)
                .withMemcachedClientDelegateMap(memcachedClientDelegateMap);
    }

    private TLEventProcessor buildProcessor(DnpEventProcessorBuilder builder) {
        return builder.withLicensePlate("12345")
                .withModuleConfig(defaultConfig)
                .withModuleContext(moduleContext)
                .withThreadPool(threadPool)
                .withVertx(vertx)
                .withVaultKeyLoader(vaultKeyLoader)
                .withOpaClient(opaClient)
                .withPolicyLoader(policyLoader)
                .withModuleConfig(defaultConfig)
                .build("test")
                .blockingGet();
    }

    private HeadersInternalRequestHeaderV2 buildHeader() {
        HeaderContextV2 headerContext = new HeaderContextV2()
                .withAuthzToken("Authz")
                .withEventId(uuid())
                .withOwnerId(uuid())
                .withPublisher(uuid())
                .withAppName("APP_NAME")
                .withTimestamp(utcNow());

        return new HeadersInternalRequestHeaderV2()
                .withContext(headerContext)
                .withDataspace("default")
                .withEventName("foo:foo-bar:v1")
                .withLicensePlate("XXYY");
    }

    private ModuleContext buildModuleContext() {
        return ModuleContext.builder().withApplicationId(uuid()).withAppName("test").build();
    }

    static class MyDnpEventHandler
            extends DnpEventHandler<HelloRequest, HelloResponse> {

        @Override
        public Try<HelloResponse> processEvent(DnpContext context, HelloRequest event) {
            return Try.success(new HelloResponse("Hi"));
        }
    }

    static class MyDnpEventHandlerRx
            extends DnpEventHandlerRx<HelloRequest, HelloResponse> {

        @Override
        public Single<HelloResponse> processEvent(DnpContextRx context, HelloRequest event) {
            return Single.just(new HelloResponse("Hi"));
        }
    }
}
