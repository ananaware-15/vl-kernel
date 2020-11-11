package com.tracelink.dnp.sdk.handlers.events.common;

import com.networknt.schema.JsonSchemaException;
import com.tracelink.dnp.api.context.DnpContext;
import com.tracelink.dnp.api.exceptions.SchemaValidationException;
import com.tracelink.dnp.sdk.config.MPFConfigRetrieverRegistry;
import com.tracelink.dnp.sdk.context.DnpContextBuilder;
import com.tracelink.dnp.sdk.context.SchemasRepo;
import com.tracelink.dnp.sdk.context.worldview.TLDBDelegator;
import com.tracelink.dnp.sdk.events.impl.IntermediateRequest;
import com.tracelink.dnp.sdk.exceptions.HandlerException;
import com.tracelink.dnp.sdk.handlers.events.DnpEventProcessor;
import com.tracelink.dnp.sdk.handlers.events.ProcessorTestBase;
import com.tracelink.dnp.sdk.handlers.events.ProcessorTestHelper.TLEventHandlerGood;
import com.tracelink.dnp.sdk.mpf.produce.ProducerRegistry;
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
import org.powermock.core.classloader.annotations.PowerMockIgnore;
import org.powermock.core.classloader.annotations.PrepareForTest;
import org.powermock.modules.junit4.PowerMockRunner;
import org.powermock.modules.junit4.PowerMockRunnerDelegate;
import org.powermock.reflect.Whitebox;

import java.util.concurrent.TimeUnit;

import static com.tracelink.dnp.sdk.database.worldview.util.TLDBTestUtils.mockTLDBClientRxInit;
import static com.tracelink.dnp.sdk.handlers.events.ProcessorTestHelper.buildProcessor;
import static org.hamcrest.Matchers.containsString;
import static org.hamcrest.Matchers.instanceOf;
import static org.hamcrest.Matchers.is;
import static org.hamcrest.Matchers.not;
import static org.hamcrest.Matchers.nullValue;
import static org.junit.Assert.assertThat;

@SuppressWarnings({"rawtypes"})
@RunWith(PowerMockRunner.class)
@PowerMockRunnerDelegate(BlockJUnit4ClassRunner.class)
@PrepareForTest({TLDBDelegator.class})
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
        Whitebox.setInternalState(MPFConfigRetrieverRegistry.getInstance(), "initialized", true);
        Whitebox.setInternalState(ProducerRegistry.getInstance(), "initialized", true);
        mockTLDBClientRxInit();
    }

    @After
    public void clean() {}

    @Test(timeout = TIMEOUT)
    public void testExtractHeadersAndBuildContextSuccess() throws InterruptedException {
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
                    assertThat(r.context(), is(not(nullValue())));
                    assertThat(r.payload(), is(eventBody));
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
    public void testSchemaValidationFailed2() throws Throwable {
        DnpEventProcessor processor = buildProcessor(new TLEventHandlerGood());
        assertThat(processor, is(not(nullValue())));

        String eventName = "foo:bar:v1";
        String eventBody = "DEMO PAYLOAD";
        Message<String> event = buildMockEvent(eventName, eventBody, false);

        String configJson = "{"
                + "\"s3bucket\":\"my-bucket\","
                + "\"logging\":{"
                + "  \"businessContext\":{"
                + "    \"HelloRequest\":["
                + "      {\"name\":\"msg\",\"expression\":\"$.message\"}"
                + "    ]"
                + "  }"
                + "}," +
                "\"initialOwner\":\"me\"}";
        JsonObject configObj = JsonObject.fromJson(configJson).orElseThrow(RuntimeException::new);

        DnpContext context = DnpContextBuilder.forProcessor(processor)
                .withHeader(header)
                .withConfig(configObj)
                .withLogger(contextLogger)
                .withModuleContext(moduleContext)
                .withVertx(vertx)
                .withOpaClient(opaClient)
                .withPolicyLoader(policyLoader)
                .withMemcachedClientDelegateMap(memcachedClientDelegateMap)
                .buildNonRx()
                .map(DnpContext.class::cast)
                .blockingGet();

        DnpIntermediateRequest intermediateRequest =
                DnpIntermediateRequest.builder().withPayload(eventBody).withHandlerContext(context).build();

        Try<Single<DnpIntermediateRequest<String>>> whiteBoxResult =
                Try.of(() -> Whitebox.invokeMethod(processor, "validateRequest", intermediateRequest, eventName));

        whiteBoxResult.orElseThrow(ex -> {
            if (ex instanceof NullPointerException) {
                System.out.println("EXCEPTION IS NPE");
            } else if (ex instanceof SchemaValidationException) {
                System.out.println("EXCEPTION IS SVE");
            } else {
                System.out.println("EXCEPTION IS IDK");
            }
            return ex;
        });
        assertThat(whiteBoxResult.isSuccess(), is(true));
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