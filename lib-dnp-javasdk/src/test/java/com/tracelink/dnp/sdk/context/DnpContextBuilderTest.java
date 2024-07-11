package com.tracelink.dnp.sdk.context;

import com.tracelink.dnp.api.context.DnpContext;
import com.tracelink.dnp.api.context.configuration.ConfigurationClient;
import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.api.context.metric.MetricClient;
import com.tracelink.dnp.api.context.rx.DnpContextRx;
import com.tracelink.dnp.api.context.transport.rx.EventClientRx;
import com.tracelink.dnp.api.context.transport.rx.TransportClientRx;
import com.tracelink.dnp.api.exceptions.BadRequestException;
import com.tracelink.dnp.api.handlers.events.DnpEventHandler;
import com.tracelink.dnp.api.handlers.events.rx.DnpEventHandlerRx;
import com.tracelink.dnp.sdk.config.MPFConfigRetriever;
import com.tracelink.dnp.sdk.context.worldview.TLDBDelegator;
import com.tracelink.dnp.sdk.context.worldview.TLDBDelegatorsCache;
import com.tracelink.dnp.sdk.context.worldview.rx.NoOpRxCacheAdapter;
import com.tracelink.dnp.sdk.context.worldview.rx.TLDBClientRxCacheAdapter;
import com.tracelink.dnp.sdk.exceptions.DnpContextInitializationException;
import com.tracelink.dnp.sdk.handlers.events.TLEventProcessor;
import com.tracelink.dnp.sdk.handlers.events.common.DnpEventProcessorBuilder;
import com.tracelink.dnp.sdk.models.HelloRequest;
import com.tracelink.dnp.sdk.models.HelloResponse;
import com.tracelink.dnp.sdk.mpf.produce.ProducerRegistry;
import com.tracelink.dnp.sdk.smclient.rx.SMClientRxFactory;
import com.tracelink.dnp.sdk.utils.EnvironmentUtils;
import com.tracelink.dnp.sdk.utils.EventUtils;
import com.tracelink.dnp.sdk.utils.PropertiesUtils;
import com.tracelink.dnp.sm.VaultClient;
import com.tracelink.dnp.utils.functional.Try;
import com.tracelink.wv.client.database.TLDatabaseRxImpl;
import com.tracelink.wv.utils.common.model.tcp.DbConfig;
import com.tracelink.wv.utils.common.schema.ServerSchemaManager;
import io.reactivex.Completable;
import io.reactivex.Maybe;
import io.reactivex.Single;
import io.vertx.reactivex.core.Vertx;
import org.junit.Before;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.junit.runners.BlockJUnit4ClassRunner;
import org.mockito.ArgumentMatchers;
import org.mockito.BDDMockito;
import org.mockito.Mockito;
import org.powermock.api.mockito.PowerMockito;
import org.powermock.core.classloader.annotations.PowerMockIgnore;
import org.powermock.core.classloader.annotations.PrepareForTest;
import org.powermock.modules.junit4.PowerMockRunner;
import org.powermock.modules.junit4.PowerMockRunnerDelegate;
import org.powermock.reflect.Whitebox;

import java.util.concurrent.TimeUnit;

import static com.tracelink.dnp.sdk.database.worldview.util.TLDBTestUtils.mockTLDBClientRxInit;
import static org.hamcrest.Matchers.instanceOf;
import static org.hamcrest.Matchers.is;
import static org.hamcrest.Matchers.not;
import static org.hamcrest.Matchers.nullValue;
import static org.junit.Assert.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.times;
import static org.powermock.api.mockito.PowerMockito.when;

@RunWith(PowerMockRunner.class)
@PowerMockRunnerDelegate(BlockJUnit4ClassRunner.class)
@PrepareForTest({TLDBDelegator.class, TLDBDelegatorsCache.class, EnvironmentUtils.class, PropertiesUtils.class,
        EventUtils.class})
@PowerMockIgnore({"com.sun.org.apache.xerces.*", "javax.xml.*", "org.xml.*", "javax.management.*"})
public class DnpContextBuilderTest extends ContextTestHelper {

    @Before
    public void beforeEach() throws Exception {
        super.beforeEach();

        Whitebox.setInternalState(MPFConfigRetriever.getInstance(), "initialized", true);
        Whitebox.setInternalState(ProducerRegistry.getInstance(), "initialized", true);

        mockTLDBClientRxInit();
        mockFeatureToggleClient();
    }

    @Test
    public void testBuildByTypeRx() {
        PowerMockito.mockStatic(EnvironmentUtils.class);
        BDDMockito.given(EnvironmentUtils.isWvEnabled()).willReturn(true);

        //TLDBDelegatorsCache mocks
        TLDBDelegatorsCache tldbDelegatorsCache = Mockito.mock(TLDBDelegatorsCache.class);
        PowerMockito.mockStatic(TLDBDelegatorsCache.class);
        BDDMockito.given(TLDBDelegatorsCache.getInstance()).willReturn(tldbDelegatorsCache);

        //TLDBDelegator mocks
        TLDBDelegator delegator = PowerMockito.mock(TLDBDelegator.class);
        PowerMockito.when(delegator.initDbInstance(ArgumentMatchers.any(ContextLogger.class))).thenReturn(Single.just(delegator));
        PowerMockito.when(delegator.setCacheAdapter(any(TLDBClientRxCacheAdapter.class))).thenReturn(delegator);
        TLDatabaseRxImpl tlDatabaseRxMock = Mockito.mock(TLDatabaseRxImpl.class);
        PowerMockito.when(delegator.getInternalDatabase()).thenReturn(tlDatabaseRxMock);
        PowerMockito.when(tlDatabaseRxMock.getSchemaManager()).thenReturn(Mockito.mock(ServerSchemaManager.class));


        TLDBDelegator.Builder builder1 = PowerMockito.spy(TLDBDelegator.builder());
        PowerMockito.when(builder1.build()).thenReturn(delegator);
        PowerMockito.mockStatic(TLDBDelegator.class);
        PowerMockito.when(TLDBDelegator.builder()).thenReturn(builder1);

        Mockito.when(tldbDelegatorsCache.getClient(any(Vertx.class), any(ModuleContext.class), any(DbConfig.class)))
                .thenReturn(Maybe.just(delegator));

        DnpContextBuilder builder = fillContextBuilder(DnpContextBuilder.ofType(DnpContextBuilder.BuilderType.RX));

        builder.build()
                .doOnSuccess(tlContext -> {
                    assertThat(tlContext, is(not(nullValue())));
                    assertThat(tlContext, is(instanceOf(DnpContextRx.class)));
                    assertThat(tlContext.log(), is(contextLogger));
                    assertThat(((DnpContextRx) tlContext).worldview(), is(not(nullValue())));
                })
                .test()
                .awaitDone(5, TimeUnit.SECONDS)
                .assertComplete();

        //verify that the delegator was provided with a cacheAdapter
        Mockito.verify(delegator, times(1)).setCacheAdapter(any(TLDBClientRxCacheAdapter.class));
    }

    @Test
    public void testBuildByTypeRxFailSecret() throws Exception {
        PowerMockito.mockStatic(EnvironmentUtils.class);
        BDDMockito.given(EnvironmentUtils.isWvEnabled()).willReturn(false);

        PowerMockito.mockStatic(PropertiesUtils.class);
        BDDMockito.given(PropertiesUtils.enableSecretClient()).willReturn(true);

        PowerMockito.mockStatic(SMClientRxFactory.class);
        PowerMockito.doCallRealMethod().when(SMClientRxFactory.class,
                "getInstance",
                any(DnpContextBuilder.class),
                any(TransportClientRx.class),
                any(ConfigurationClient.class));
        PowerMockito.doCallRealMethod().when(SMClientRxFactory.class,
                "createVaultClient",
                any(DnpContextBuilder.class),
                any(TransportClientRx.class),
                any(ConfigurationClient.class));
        PowerMockito.doCallRealMethod().when(SMClientRxFactory.class,
                "createVaultClient",
                any(Vertx.class),
                any(EventClientRx.class),
                any(ConfigurationClient.class),
                any(ContextLogger.class),
                any(MetricClient.class),
                anyString());

        PowerMockito.whenNew(VaultClient.class).withAnyArguments().thenReturn(vaultClient);
        Exception initEx = new BadRequestException("Test exception");
        when(vaultClient.initialize()).thenReturn(Completable.error(initEx));

        DnpContextBuilder builder = fillContextBuilder(DnpContextBuilder.ofType(DnpContextBuilder.BuilderType.RX));
        builder.buildRx()
                .test()
                .assertError(DnpContextInitializationException.class)
                .assertError(ex -> ex.getCause().equals(initEx));
    }

    @Test
    public void testBuildByTypeNonRx() {
        PowerMockito.mockStatic(EnvironmentUtils.class);
        BDDMockito.given(EnvironmentUtils.isWvEnabled()).willReturn(true);

        //TLDBDelegatorsCache mocks
        TLDBDelegatorsCache tldbDelegatorsCache = Mockito.mock(TLDBDelegatorsCache.class);
        PowerMockito.mockStatic(TLDBDelegatorsCache.class);
        BDDMockito.given(TLDBDelegatorsCache.getInstance()).willReturn(tldbDelegatorsCache);

        //TLDBDelegator mocks
        TLDBDelegator delegator = PowerMockito.mock(TLDBDelegator.class);
        PowerMockito.when(delegator.initDbInstance(ArgumentMatchers.any(ContextLogger.class))).thenReturn(Single.just(delegator));
        PowerMockito.when(delegator.setCacheAdapter(any(NoOpRxCacheAdapter.class))).thenReturn(delegator);
        TLDatabaseRxImpl tlDatabaseRxMock = Mockito.mock(TLDatabaseRxImpl.class);
        PowerMockito.when(delegator.getInternalDatabase()).thenReturn(tlDatabaseRxMock);
        PowerMockito.when(tlDatabaseRxMock.getSchemaManager()).thenReturn(Mockito.mock(ServerSchemaManager.class));

        TLDBDelegator.Builder builder1 = PowerMockito.spy(TLDBDelegator.builder());
        PowerMockito.when(builder1.build()).thenReturn(delegator);
        PowerMockito.mockStatic(TLDBDelegator.class);
        PowerMockito.when(TLDBDelegator.builder()).thenReturn(builder1);

        Mockito.when(tldbDelegatorsCache.getClient(any(Vertx.class), any(ModuleContext.class), any(DbConfig.class)))
                .thenReturn(Maybe.just(delegator));

        DnpContextBuilder builder = fillContextBuilder(DnpContextBuilder.ofType(DnpContextBuilder.BuilderType.NON_RX));

        builder.buildNonRx()
                .doOnSuccess(dnpContext -> {
                    assertThat(dnpContext, is(not(nullValue())));
                    assertThat(dnpContext.log(), is(contextLogger));
                    assertThat(((DnpContext) dnpContext).worldview(), is(not(nullValue())));
                })
                .test()
                .awaitDone(5, TimeUnit.SECONDS)
                .assertComplete();

        //verify that the delegator was provided with a cacheAdapter
        Mockito.verify(delegator, times(1)).setCacheAdapter(any(NoOpRxCacheAdapter.class));
    }

    @Test
    public void testBuildByProcessorRx() {
        TLEventProcessor processor = buildProcessor(DnpEventProcessorBuilder.forHandler(new MyDnpEventHandlerRx()));

        DnpContextBuilder builder = fillContextBuilder(DnpContextBuilder.forProcessor(processor));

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

        DnpContextBuilder builder = fillContextBuilder(DnpContextBuilder.forProcessor(processor));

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
                .doOnSuccess(dnpContext -> {
                    assertThat(dnpContext, is(not(nullValue())));
                    assertThat(dnpContext.log(), is(contextLogger));
                    assertThat(dnpContext.log(), is(contextLogger));
                })
                .test()
                .awaitDone(5, TimeUnit.SECONDS)
                .assertComplete();
    }

    private TLEventProcessor buildProcessor(DnpEventProcessorBuilder builder) {
        return builder.withLicensePlate("12345")
                .withModuleConfig(defaultConfig)
                .withModuleContext(moduleContext)
                .withVertx(vertx)
                .withVaultKeyLoader(vaultKeyLoader)
                .build("test")
                .blockingGet();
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
