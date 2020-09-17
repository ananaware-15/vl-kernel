package com.tracelink.dnp.sdk.context;

import com.tracelink.dnp.api.context.DnpContext;
import com.tracelink.dnp.api.context.rx.DnpContextRx;
import com.tracelink.dnp.api.handlers.events.DnpEventHandler;
import com.tracelink.dnp.api.handlers.events.rx.DnpEventHandlerRx;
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
import io.reactivex.Single;
import org.junit.Before;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.junit.runners.BlockJUnit4ClassRunner;
import org.powermock.core.classloader.annotations.PowerMockIgnore;
import org.powermock.core.classloader.annotations.PrepareForTest;
import org.powermock.modules.junit4.PowerMockRunner;
import org.powermock.modules.junit4.PowerMockRunnerDelegate;
import org.powermock.reflect.Whitebox;

import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;

import static com.tracelink.dnp.sdk.database.worldview.util.TLDBTestUtils.mockTLDBClientRxInit;
import static org.hamcrest.Matchers.instanceOf;
import static org.hamcrest.Matchers.is;
import static org.hamcrest.Matchers.not;
import static org.hamcrest.Matchers.nullValue;
import static org.junit.Assert.assertThat;

@RunWith(PowerMockRunner.class)
@PowerMockRunnerDelegate(BlockJUnit4ClassRunner.class)
@PrepareForTest({TLDBDelegator.class})
@PowerMockIgnore({"com.sun.org.apache.xerces.*", "javax.xml.*", "org.xml.*", "javax.management.*"})
public class DnpContextBuilderTest extends ContextTestHelper {

    private static final ExecutorService threadPool = Executors.newFixedThreadPool(1);

    @Before
    public void beforeEach() throws Exception {
        super.beforeEach();

        Whitebox.setInternalState(MPFConfigRetrieverRegistry.getInstance(), "initialized", true);
        Whitebox.setInternalState(ProducerRegistry.getInstance(), "initialized", true);

        defaultConfig = new JsonObject();
        defaultConfig.put("initialOwner", "test");
        defaultConfig.put("initialInternalDataSpace", "test");
        defaultConfig.put("initialOutboundDataSpace", "test");

        header = createRequestHeader("foo:foo-bar:v1");
        mockTLDBClientRxInit();
        TLDBDelegatorsCache.getInstance().init(vertx);

        moduleContext = buildModuleContext(defaultConfig);
    }

    @Test
    public void testBuildByTypeRx() {
        DnpContextBuilder builder = fillContextBuilder(DnpContextBuilder.ofType(DnpContextBuilder.BuilderType.RX));
        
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
        DnpContextBuilder builder = fillContextBuilder(DnpContextBuilder.ofType(DnpContextBuilder.BuilderType.NON_RX));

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
                .doOnSuccess(dnpContextRx -> {
                    assertThat(dnpContextRx, is(not(nullValue())));
                    assertThat(dnpContextRx.log(), is(contextLogger));
                })
                .test()
                .awaitDone(5, TimeUnit.SECONDS)
                .assertComplete();
    }

    @Test
    public void testCopy() {
        DnpContextBuilder builder = fillContextBuilder(DnpContextBuilder.ofType(DnpContextBuilder.BuilderType.RX));
        DnpContextBuilder copy = builder.copy();
        assertThat(copy, is(builder));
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
