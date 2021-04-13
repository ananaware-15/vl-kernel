package com.tracelink.dnp.sdk.handlers.events.common;

import com.networknt.schema.JsonSchemaException;
import com.tracelink.dnp.api.context.DnpContext;
import com.tracelink.dnp.api.context.headers.EventHeaders;
import com.tracelink.dnp.api.context.headers.Headers;
import com.tracelink.dnp.api.context.rx.DnpContextRx;
import com.tracelink.dnp.api.context.solution.SolutionClient;
import com.tracelink.dnp.api.context.transport.TransportClient;
import com.tracelink.dnp.api.context.transport.rx.TransportClientRx;
import com.tracelink.dnp.api.exceptions.SchemaValidationException;
import com.tracelink.dnp.sdk.config.MPFConfigRetrieverRegistry;
import com.tracelink.dnp.sdk.context.SchemasRepo;
import com.tracelink.dnp.sdk.context.worldview.TLDBDelegator;
import com.tracelink.dnp.sdk.context.worldview.common.AwsHub;
import com.tracelink.dnp.sdk.events.impl.IntermediateRequest;
import com.tracelink.dnp.sdk.exceptions.HandlerException;
import com.tracelink.dnp.sdk.handlers.events.DnpEventProcessor;
import com.tracelink.dnp.sdk.handlers.events.ProcessorTestBase;
import com.tracelink.dnp.sdk.handlers.events.ProcessorTestHelper.TLEventHandlerGood;
import com.tracelink.dnp.sdk.handlers.events.rx.DnpEventProcessorRx;
import com.tracelink.dnp.sdk.mpf.produce.ProducerRegistry;
import com.tracelink.dnp.sdk.context.solution.SolutionIdCache;
import com.tracelink.dnp.utils.functional.Try;
import com.tracelink.dnp.utils.parser.JsonObject;
import io.reactivex.Maybe;
import io.reactivex.Single;
import io.vertx.reactivex.core.Vertx;
import io.vertx.reactivex.core.eventbus.Message;
import org.junit.After;
import org.junit.AfterClass;
import org.junit.Before;
import org.junit.BeforeClass;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.junit.runners.BlockJUnit4ClassRunner;
import org.mockito.Mockito;
import org.powermock.api.mockito.PowerMockito;
import org.powermock.core.classloader.annotations.PowerMockIgnore;
import org.powermock.core.classloader.annotations.PrepareForTest;
import org.powermock.modules.junit4.PowerMockRunner;
import org.powermock.modules.junit4.PowerMockRunnerDelegate;
import org.powermock.reflect.Whitebox;

import java.util.concurrent.TimeUnit;

import static com.tracelink.dnp.sdk.database.worldview.util.TLDBTestUtils.mockTLDBClientRxInit;
import static com.tracelink.dnp.sdk.handlers.events.ProcessorTestHelper.TLEventHandlerRxGood;
import static com.tracelink.dnp.sdk.handlers.events.ProcessorTestHelper.buildProcessor;
import static org.hamcrest.Matchers.containsString;
import static org.hamcrest.Matchers.instanceOf;
import static org.hamcrest.Matchers.is;
import static org.hamcrest.Matchers.not;
import static org.hamcrest.Matchers.nullValue;
import static org.junit.Assert.assertThat;
import static org.mockito.ArgumentMatchers.any;

@SuppressWarnings({"rawtypes"})
@RunWith(PowerMockRunner.class)
@PowerMockRunnerDelegate(BlockJUnit4ClassRunner.class)
@PrepareForTest({TLDBDelegator.class, SolutionIdCache.class, AwsHub.class})
@PowerMockIgnore({"com.sun.org.apache.xerces.*", "javax.xml.*", "org.xml.*", "javax.management.*"})
public class DnpBaseEventProcessorTest extends ProcessorTestBase {

    @BeforeClass
    public static void before() {
        System.out.println("*************************************************************");
        System.out.println("**** Begin Test " + DnpBaseEventProcessorTest.class);
        System.out.println("**** Any warning and errors after this point are expected");
        System.out.println("*************************************************************");
    }

    @AfterClass
    public static void after() {
        System.out.println("*************************************************************");
        System.out.println("**** End Test " + DnpBaseEventProcessorTest.class);
        System.out.println("*************************************************************");
    }

    @Before
    public void init() {
        AwsHub mockAwsHub = Mockito.mock(AwsHub.class);
        PowerMockito.mockStatic(AwsHub.class);
        PowerMockito.when(AwsHub.getInstance(any(),any(),any())).thenReturn(mockAwsHub);

        Whitebox.setInternalState(MPFConfigRetrieverRegistry.getInstance(), "initialized", true);
        Whitebox.setInternalState(ProducerRegistry.getInstance(), "initialized", true);
        mockTLDBClientRxInit();
    }

    @After
    public void clean() {}

    @Test(timeout = TIMEOUT)
    public void testExtractHeadersAndBuildContextSuccess_NonRx() throws InterruptedException {
        DnpEventProcessor processor = buildProcessor(new TLEventHandlerGood());
        assertThat(processor, is(not(nullValue())));

        Vertx actualVertx = Vertx.vertx();
        String eventName = "foo:bar:v1";
        String eventBody = "DEMO PAYLOAD";
        Message<String> event = buildMockEvent(eventName, eventBody);

        SchemasRepo.getInstance(actualVertx, contextLogger).getSchemasFromResource(getClass())
                .flatMapCompletable(m -> SchemasRepo.getInstance(actualVertx, contextLogger).putSchemasForApp("foo", m))
                .test()
                .assertNoErrors()
                .await(5, TimeUnit.SECONDS);

        // Test private method
        Try<Maybe<DnpIntermediateRequest<String>>> whiteBoxResult =
                Try.of(() -> Whitebox.invokeMethod(processor, "extractHeadersAndBuildContext",
                        event, eventName));

        assertThat(whiteBoxResult.isSuccess(), is(true));

        Maybe<DnpIntermediateRequest<String>> result = whiteBoxResult.get();

        result
                .doOnSuccess(r -> {
                    assertThat(r.payload(), is(eventBody));
                    assertThat(r.context(), is(not(nullValue())));
                    assertThat(r.context().log(), is(not(nullValue())));
                    Headers headers = r.context().headers();
                    assertThat(headers, is(not(nullValue())));
                    EventHeaders eventHeaders = headers.event();
                    assertThat(eventHeaders, is(not(nullValue())));
                    assertThat(eventHeaders.processNetworkId(), is(PROCESS_NETWORK_ID));
                    assertThat(eventHeaders.partnerNetworkNodeId(), is(PARTNER_NETWORK_NODE_ID));
                    assertThat(eventHeaders.businessObjectTypeId(), is(BUSINESS_OBJECT_TYPE_ID));
                    assertThat(headers.message(), is(not(nullValue())));

                    DnpContext dnpContext = (DnpContext) r.context();
                    assertThat(dnpContext.configuration(), is(not(nullValue())));
                    assertThat(dnpContext.policy(), is(not(nullValue())));
                    assertThat(dnpContext.timer(), is(not(nullValue())));
                    TransportClient transportClient = dnpContext.transport();
                    assertThat(transportClient, is(not(nullValue())));
                    assertThat(transportClient.events(), is(not(nullValue())));
                    assertThat(transportClient.messages(), is(not(nullValue())));
                    assertThat(dnpContext.instanceCache(), is(not(nullValue())));
                    assertThat(dnpContext.worldview(), is(not(nullValue())));
                    assertThat(dnpContext.metric(), is(not(nullValue())));
                    SolutionClient solutionClient = dnpContext.solution();
                    assertThat(solutionClient, is(not(nullValue())));
                    assertThat(solutionClient.id(), is(SOLUTION_ID));
                })
                .test()
                .awaitDone(5, TimeUnit.SECONDS)
                .assertNoErrors()
                .assertComplete();
    }

    @Test(timeout = TIMEOUT)
    public void testExtractHeadersAndBuildContextSuccess_Rx() throws InterruptedException {
        DnpEventProcessorRx processor = buildProcessor(new TLEventHandlerRxGood());
        assertThat(processor, is(not(nullValue())));

        Vertx actualVertx = Vertx.vertx();
        String eventName = "foo:bar:v1";
        String eventBody = "DEMO PAYLOAD";
        Message<String> event = buildMockEvent(eventName, eventBody);

        SchemasRepo.getInstance(actualVertx, contextLogger).getSchemasFromResource(getClass())
                .flatMapCompletable(m -> SchemasRepo.getInstance(actualVertx, contextLogger).putSchemasForApp("foo", m))
                .test()
                .assertNoErrors()
                .await(5, TimeUnit.SECONDS);

        // Test private method
        Try<Maybe<DnpIntermediateRequest<String>>> whiteBoxResult =
                Try.of(() -> Whitebox.invokeMethod(processor, "extractHeadersAndBuildContext",
                        event, eventName));

        assertThat(whiteBoxResult.isSuccess(), is(true));

        Maybe<DnpIntermediateRequest<String>> result = whiteBoxResult.get();

        result
                .doOnSuccess(r -> {
                    assertThat(r.payload(), is(eventBody));
                    assertThat(r.context(), is(not(nullValue())));
                    assertThat(r.context().log(), is(not(nullValue())));
                    Headers headers = r.context().headers();
                    assertThat(headers, is(not(nullValue())));
                    EventHeaders eventHeaders = headers.event();
                    assertThat(eventHeaders, is(not(nullValue())));
                    assertThat(eventHeaders.processNetworkId(), is(PROCESS_NETWORK_ID));
                    assertThat(eventHeaders.partnerNetworkNodeId(), is(PARTNER_NETWORK_NODE_ID));
                    assertThat(eventHeaders.businessObjectTypeId(), is(BUSINESS_OBJECT_TYPE_ID));
                    assertThat(headers.message(), is(not(nullValue())));

                    DnpContextRx dnpContext = (DnpContextRx) r.context();
                    assertThat(dnpContext.configuration(), is(not(nullValue())));
                    assertThat(dnpContext.policy(), is(not(nullValue())));
                    assertThat(dnpContext.timer(), is(not(nullValue())));
                    TransportClientRx transportClient = dnpContext.transport();
                    assertThat(transportClient, is(not(nullValue())));
                    assertThat(transportClient.events(), is(not(nullValue())));
                    assertThat(transportClient.messages(), is(not(nullValue())));
                    assertThat(dnpContext.instanceCache(), is(not(nullValue())));
                    assertThat(dnpContext.worldview(), is(not(nullValue())));
                    assertThat(dnpContext.metric(), is(not(nullValue())));
                    SolutionClient solutionClient = dnpContext.solution();
                    assertThat(solutionClient, is(not(nullValue())));
                    assertThat(solutionClient.id(), is(SOLUTION_ID));
                })
                .test()
                .awaitDone(5, TimeUnit.SECONDS)
                .assertNoErrors()
                .assertComplete();
    }

    @Test(timeout = TIMEOUT)
    public void testExtractHeadersAndBuildContextFailure() throws InterruptedException {
        DnpEventProcessor processor = buildProcessor(new TLEventHandlerGood());
        assertThat(processor, is(not(nullValue())));

        String eventName = "foo:bar:v1";
        String eventBody = "DEMO PAYLOAD";
        Message<String> event = buildMockEvent(eventName, eventBody);
        Vertx actualVertx = Vertx.vertx();

        SchemasRepo.getInstance(actualVertx, contextLogger).getSchemasFromResource(getClass())
                .flatMapCompletable(m -> SchemasRepo.getInstance(actualVertx, contextLogger).putSchemasForApp("foo", m))
                .test()
                .assertNoErrors()
                .await(5, TimeUnit.SECONDS);

        // Test private method
        String eventName2 = "foo:bar:v2";
        Try<Maybe<DnpIntermediateRequest<String>>> whiteBoxResult =
                Try.of(() -> Whitebox.invokeMethod(processor, "extractHeadersAndBuildContext",
                        event, eventName2));

        assertThat(whiteBoxResult.isSuccess(), is(true));

        Maybe<DnpIntermediateRequest<String>> result = whiteBoxResult.get();

        result
                .doOnError(e -> {
                    assertThat(e, is(instanceOf(HandlerException.class)));
                    HandlerException ex = (HandlerException) e;
                    assertThat(ex, is(not(nullValue())));
                    assertThat(ex.getMessage(), is(not(nullValue())));
                    assertThat(ex.getMessage(), is(ex.getResponseMsg()));
                    assertThat(ex.getResponseMsg(), containsString("Failed to match topic"));
                })
                .test()
                .awaitDone(5, TimeUnit.SECONDS);
    }

    @Test(timeout = TIMEOUT)
    public void testExtractHeadersAndBuildContextNullEventFailure() {
        DnpEventProcessor processor = buildProcessor(new TLEventHandlerGood());
        assertThat(processor, is(not(nullValue())));

        // Test private method
        Try<Single<IntermediateRequest<String>>> whiteBoxResult =
                Try.of(() -> Whitebox.invokeMethod(processor, "extractHeadersAndBuildContext",
                        (Message<String>) null, "foo"));

        assertThat(whiteBoxResult.isSuccess(), is(false));
        assertThat(whiteBoxResult.getCause(), is(instanceOf(NullPointerException.class)));
    }

    @Test(timeout = TIMEOUT)
    public void testExtractHeadersAndBuildContextNoHeaderFailure() {
        DnpEventProcessor processor = buildProcessor(new TLEventHandlerGood());
        assertThat(processor, is(not(nullValue())));

        String eventName = "foo:bar:v1";
        String eventBody = "DEMO PAYLOAD";
        Message<String> event = buildMockEvent(eventName, eventBody, "incorrectJsonFieldName");

        // Test private method
        Try<Maybe<DnpIntermediateRequest<String>>> whiteBoxResult =
                Try.of(() -> Whitebox.invokeMethod(processor, "extractHeadersAndBuildContext",
                        event, eventName));

        assertThat(whiteBoxResult.isSuccess(), is(true));

        Maybe<DnpIntermediateRequest<String>> result = whiteBoxResult.get();

        result
                .doOnError(r -> assertThat(r, is(instanceOf(JsonSchemaException.class))))
                .test()
                .awaitDone(5, TimeUnit.SECONDS)
                .assertError(JsonSchemaException.class);
    }

    @Test
    public void testProcessEventSchemaValidationFailed() {
        DnpEventProcessor processor = buildProcessor(new TLEventHandlerGood());
        assertThat(processor, is(not(nullValue())));

        String eventName = "foo:bar:v1";
        String eventBody = "DEMO PAYLOAD";
        Message<String> event = buildMockEvent(eventName, eventBody, false);

        // Test private method
        Try<Maybe<DnpIntermediateRequest<String>>> whiteBoxResult =
                Try.of(() -> Whitebox.invokeMethod(processor, "extractHeadersAndBuildContext",
                        event, eventName));

        assertThat(whiteBoxResult.isSuccess(), is(true));

        Maybe<DnpIntermediateRequest<String>> result = whiteBoxResult.get();

        result
                .doOnError(r -> {
                    assertThat(r, is(instanceOf(SchemaValidationException.class)));
                    assertThat(r.getMessage(), containsString("validation-failed"));
                })
                .test()
                .awaitDone(5, TimeUnit.SECONDS)
                .assertError(SchemaValidationException.class);
    }

    @Test
    public void testIsEnableHandlerEnforcementStringSuccess() {
        JsonObject config = new JsonObject();
        config.put("enableHandlerEnforcement", "true");

        DnpEventProcessor processor = buildProcessor(new TLEventHandlerGood(), config);
        assertThat(processor, is(not(nullValue())));

        // Test private method
        Try<Boolean> whiteBoxResult =
                Try.of(() -> Whitebox.invokeMethod(processor, "isEnableHandlerEnforcement"));

        assertThat(whiteBoxResult.isSuccess(), is(true));
        assertThat(whiteBoxResult.get(), is(true));
    }

    @Test
    public void testIsEnableHandlerEnforcementStringInvalid() {
        JsonObject config = new JsonObject();
        config.put("enableHandlerEnforcement", "foobar");

        DnpEventProcessor processor = buildProcessor(new TLEventHandlerGood(), config);
        assertThat(processor, is(not(nullValue())));

        // Test private method
        Try<Boolean> whiteBoxResult =
                Try.of(() -> Whitebox.invokeMethod(processor, "isEnableHandlerEnforcement"));

        assertThat(whiteBoxResult.isSuccess(), is(true));
        assertThat(whiteBoxResult.get(), is(false));
    }

    @Test
    public void testIsEnableHandlerEnforcementBooleanSuccess() {
        JsonObject config = new JsonObject();
        config.put("enableHandlerEnforcement", true);

        DnpEventProcessor processor = buildProcessor(new TLEventHandlerGood(), config);
        assertThat(processor, is(not(nullValue())));

        // Test private method
        Try<Boolean> whiteBoxResult =
                Try.of(() -> Whitebox.invokeMethod(processor, "isEnableHandlerEnforcement"));

        assertThat(whiteBoxResult.isSuccess(), is(true));
        assertThat(whiteBoxResult.get(), is(true));
    }

    @Test
    public void testIsEnableHandlerEnforcementBadTypeSuccess() {
        JsonObject config = new JsonObject();
        config.put("enableHandlerEnforcement", new JsonObject());

        DnpEventProcessor processor = buildProcessor(new TLEventHandlerGood(), config);
        assertThat(processor, is(not(nullValue())));

        // Test private method
        Try<Boolean> whiteBoxResult =
                Try.of(() -> Whitebox.invokeMethod(processor, "isEnableHandlerEnforcement"));

        assertThat(whiteBoxResult.isSuccess(), is(true));
        assertThat(whiteBoxResult.get(), is(false));
    }

    @Test
    public void testIsEnableHandlerEnforcementMissingSuccess() {
        JsonObject config = new JsonObject();

        DnpEventProcessor processor = buildProcessor(new TLEventHandlerGood(), config);
        assertThat(processor, is(not(nullValue())));

        // Test private method
        Try<Boolean> whiteBoxResult =
                Try.of(() -> Whitebox.invokeMethod(processor, "isEnableHandlerEnforcement"));

        assertThat(whiteBoxResult.isSuccess(), is(true));
        assertThat(whiteBoxResult.get(), is(false));
    }
}