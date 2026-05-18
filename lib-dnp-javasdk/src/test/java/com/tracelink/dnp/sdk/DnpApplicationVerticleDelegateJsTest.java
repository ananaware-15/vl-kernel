/*
 * Copyright (C) 2024. TraceLink Inc.
 * All rights reserved.
 * www.tracelink.com
 */
package com.tracelink.dnp.sdk;

import com.google.common.collect.Lists;
import com.tracelink.dnp.adminutils.mpf.message.Message;
import com.tracelink.dnp.adminutils.mpf.message.MessageStackEntry;
import com.tracelink.dnp.api.context.TLContext;
import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.api.context.transport.EventClient;
import com.tracelink.dnp.api.context.worldview.tldb.context.WriteContext;
import com.tracelink.dnp.api.context.worldview.tldb.result.WriteResult;
import com.tracelink.dnp.api.context.worldview.tldb.result.WriteResultEntry;
import com.tracelink.dnp.api.exceptions.SchemaValidationException;
import com.tracelink.dnp.api.messages.v2.payload.MessageError;
import com.tracelink.dnp.api.messages.v2.payload.MessageRetrialConfiguration;
import com.tracelink.dnp.api.messages.v2.payload.PartitionGroupConfiguration;
import com.tracelink.dnp.sdk.appregister.TLAppScanner;
import com.tracelink.dnp.sdk.context.ApplicationContext;
import com.tracelink.dnp.sdk.context.js.DnpContextJs;
import com.tracelink.dnp.sdk.context.worldview.TLDBDelegator;
import com.tracelink.dnp.sdk.handlers.messages.TLMessageProcessor;
import com.tracelink.dnp.sdk.handlers.messages.v2.js.DnpActivityProcessorJsV2;
import com.tracelink.dnp.sdk.handlers.messages.v2.js.DnpDeciderErrorMessageMessageProcessorJsV2;
import com.tracelink.dnp.sdk.handlers.messages.v2.js.DnpDeciderProcessorJsV2;
import com.tracelink.dnp.sdk.handlers.messages.v2.js.DnpNotificationProcessorJsV2;
import com.tracelink.dnp.sdk.models.GenericTLObject;
import com.tracelink.dnp.sdk.module.common.TLApplicationModuleHolder;
import com.tracelink.dnp.sdk.mpf.message.v2.MPFIntermediateMessageV2;
import com.tracelink.dnp.sdk.mpf.message.v2.MessageKeyUtils;
import com.tracelink.dnp.sdk.mpf.utils.MPFBaseUtil;
import com.tracelink.dnp.sdk.utils.ApplicationCollection;
import com.tracelink.dnp.sdk.utils.JsonSchemaManager;
import com.tracelink.dnp.sdk.utils.PojoSchemaUtils;
import com.tracelink.dnp.sdk.utils.TestUtils;
import com.tracelink.dnp.sdk.utils.Utils;
import com.tracelink.dnp.utils.functional.Try;
import io.reactivex.Completable;
import io.reactivex.Maybe;
import io.reactivex.Single;
import io.reactivex.schedulers.Schedulers;
import io.vertx.core.json.Json;
import io.vertx.core.json.JsonObject;
import org.apache.commons.collections4.CollectionUtils;
import org.apache.commons.lang3.StringUtils;
import org.junit.After;
import org.junit.Before;
import org.junit.Ignore;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.junit.runners.BlockJUnit4ClassRunner;
import org.mockito.ArgumentCaptor;
import org.mockito.Mockito;
import org.mockito.invocation.InvocationOnMock;
import org.powermock.api.mockito.PowerMockito;
import org.powermock.core.classloader.annotations.PowerMockIgnore;
import org.powermock.core.classloader.annotations.PrepareForTest;
import org.powermock.modules.junit4.PowerMockRunner;
import org.powermock.modules.junit4.PowerMockRunnerDelegate;
import org.powermock.reflect.Whitebox;

import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;
import java.util.stream.Collectors;
import java.util.stream.Stream;

import static com.tracelink.dnp.sdk.mpf.utils.MPFBaseUtil.PARENT_PARTITION_GROUP_NAME;
import static com.tracelink.dnp.sdk.mpf.utils.MPFBaseUtil.PARENT_PARTITION_KEY;
import static com.tracelink.dnp.sdk.mpf.utils.MPFBaseUtil.PARTITION_GROUP_NAME;
import static com.tracelink.dnp.sdk.mpf.utils.MPFBaseUtil.PARTITION_KEY;
import static com.tracelink.dnp.sdk.mpf.utils.MPFBaseUtil.createMockActivityMessage;
import static com.tracelink.dnp.sdk.mpf.utils.MPFBaseUtil.createMockDeciderMessage;
import static com.tracelink.dnp.sdk.mpf.utils.MPFBaseUtil.createMockDeciderResponseMessage;
import static com.tracelink.dnp.utils.DnpUtils.uuid;
import static org.hamcrest.MatcherAssert.assertThat;
import static org.hamcrest.Matchers.contains;
import static org.hamcrest.Matchers.containsInAnyOrder;
import static org.hamcrest.Matchers.greaterThan;
import static org.hamcrest.Matchers.is;
import static org.hamcrest.Matchers.matchesPattern;
import static org.hamcrest.Matchers.notNullValue;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertTrue;
import static org.junit.Assert.fail;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyBoolean;
import static org.mockito.ArgumentMatchers.anyList;
import static org.mockito.ArgumentMatchers.anyMap;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;
import static org.powermock.api.mockito.PowerMockito.mockStatic;

@RunWith(PowerMockRunner.class)
@PowerMockRunnerDelegate(BlockJUnit4ClassRunner.class)
@PowerMockIgnore({"com.sun.org.apache.xerces.*", "javax.xml.*", "org.xml.*", "javax.management.*"})
@PrepareForTest({PojoSchemaUtils.class, Schedulers.class, JsonSchemaManager.class,
        DnpApplicationVerticleDelegateJs.class, Utils.class})
public class DnpApplicationVerticleDelegateJsTest extends JsVertxTestBase {
    private static final String APP_NAME = "qe";
    private static final String MODULE_NAME = "module-qe";

    private boolean isStarted = false;

    public DnpApplicationVerticleDelegateJsTest() {
        super(APP_NAME, MODULE_NAME);
    }

    @Before
    public void beforeEach() throws Exception {
        super.beforeEach();
        when(redisClient.rxGetHashFieldValue(eq("GLOBAL_MESSAGE_FLOW_SERVICES"), anyString()))
                .thenReturn(Single.just("[mockedMessageServiceFQN]"));

        ApplicationContext applicationContext = ApplicationCollection.get(moduleContext);
        Whitebox.setInternalState(parentVerticle, applicationContext, TLBaseVerticle.class);
    }

    @SuppressWarnings("ResultOfMethodCallIgnored")
    @After
    public void afterEach() {
        if (isStarted) {
            Try.run(() -> jsVerticleDelegate.onStop().blockingAwait(10, TimeUnit.SECONDS));
            isStarted = false;
            jsVerticleDelegate = null;

            ArgumentCaptor<String> warnLog = ArgumentCaptor.forClass(String.class);
            Mockito.verify(contextLogger, Mockito.atLeast(1)).warn(warnLog.capture());
            List<String> warnLogs = warnLog.getAllValues();
            warnLogs.stream().filter(log -> log.startsWith("***** Stopping module1"))
                    .findFirst()
                    .ifPresentOrElse(log -> System.out.println("onFinish() successful"),
                            () -> fail("Module finish not detected"));
        }
        super.afterEach();
    }

    @Test
    public void registerApplicationModulesAndHandlers() throws Exception {
        PowerMockito.mockStatic(Utils.class, InvocationOnMock::callRealMethod);
        PowerMockito.doReturn(contextLogger)
                .when(Utils.class, "createLogger", anyString(), anyString(), anyString(), anyString(), any(), any());

        AtomicReference<DnpContextJs> dnpContextJsSpy = new AtomicReference<>();
        Whitebox.setInternalState(jsVerticleDelegate, "defaultLogger", contextLogger);

        TLAppScanner appScanner = new TLAppScanner(moduleContext, contextLogger, null, "");
        appScanner.performScan()
                .map(result -> result.withProxyHandlers(Collections.emptyList()))
                .flatMapCompletable(results -> jsVerticleDelegate.registerHandlersAndAppModules(moduleContext, results))
                .andThen(Completable.fromRunnable(() -> {
                    //wrapping the startupContext of the jsVerticleDelegate into a Spy
                    // so that we can spy on the methods being called on it
                    dnpContextJsSpy.set(Mockito.spy((DnpContextJs) jsVerticleDelegate.startupContext));
                    PowerMockito.when(dnpContextJsSpy.get().log()).thenReturn(contextLogger);
                    jsVerticleDelegate.startupContext = dnpContextJsSpy.get();
                }))
                .test()
                .await()
                .assertNoErrors();

        assertThat(jsVerticleDelegate.appModules.size(), is(1));

        TLApplicationModuleHolder holder = jsVerticleDelegate.appModules.get(0).holder();
        assertThat(holder.dataObjects().size(), is(1));
        assertThat(holder.dataObjects(), contains("demo:world:v1"));
        assertThat(holder.nonPersistentObject().size(), is(0));
        assertThat(holder.linking(), is(true));
        assertThat(holder.linkingOff().size(), is(2));
        assertThat(holder.linkingOff(), containsInAnyOrder("demo:universe:v1", "demo:multiverse:v1"));

        assertThat(jsVerticleDelegate.eventProcessors.size(), is(2));
        assertThat(jsVerticleDelegate.messageProcessors.size(), is(8));
        assertThat(jsVerticleDelegate.errorMessageProcessors.size(), is(2));

        jsVerticleDelegate.onStartup()
                .doOnError(err -> fail(err.getMessage()))
                .test()
                .await();

        // give time for async health‑check initialization
        for (int i = 0; i < 10 &&
                (dnpContextJsSpy.get().instanceCache().getCache().get("onHealthCheck") == null ||
                        dnpContextJsSpy.get().instanceCache().getCache().get("onHealthCheck").asLong() == 0L);
             i++) {
            TestUtils.sleep(200);
        }
        isStarted = true;

        ArgumentCaptor<String> warnLog = ArgumentCaptor.forClass(String.class);
        Mockito.verify(contextLogger, Mockito.atLeast(1)).warn(warnLog.capture());
        List<String> warnLogs = warnLog.getAllValues();
        warnLogs.stream().filter(log -> log.startsWith("***** Starting module1"))
                .findFirst()
                .ifPresentOrElse(log -> System.out.println("onStart() successful"),
                        () -> fail("Module start not detected"));

        // Verify health check has happened at least once
        var cache = dnpContextJsSpy.get().instanceCache().getCache();
        assertThat(cache.get("onHealthCheck"), is(notNullValue()));
        assertThat(cache.get("onHealthCheck").asLong(), is(greaterThan(0L)));

        // Test onConfigChange
        Map<String, Object> config = Map.of(
                "key1", "value1",
                "key2", true
        );
        jsVerticleDelegate.onConfigChange(config)
                .doOnError(err -> fail(err.getMessage()))
                .test()
                .await();

        // module-qe onConfigChange function logs a special message
        ArgumentCaptor<String> logMsg = ArgumentCaptor.forClass(String.class);
        Mockito.verify(contextLogger, Mockito.atLeast(1)).warn(logMsg.capture());
        assertThat(logMsg.getValue(), is("***** New config for module1 key1=" + config.get("key1")));
    }

    @Test
    public void rxUnregisterConsumers() {
        AtomicReference<DnpContextJs> dnpContextJsSpy = new AtomicReference<>();
        Whitebox.setInternalState(jsVerticleDelegate, "defaultLogger", contextLogger);

        TLAppScanner appScanner = new TLAppScanner(moduleContext, contextLogger, null, "");
        appScanner.performScan()
                .map(result -> result.withProxyHandlers(Collections.emptyList()))
                .flatMapCompletable(results -> jsVerticleDelegate.registerHandlersAndAppModules(moduleContext, results))
                .andThen(Completable.fromRunnable(() -> {
                    //wrapping the startupContext of the jsVerticleDelegate into a Spy
                    // so that we can spy on the methods being called on it
                    dnpContextJsSpy.set(Mockito.spy((DnpContextJs) jsVerticleDelegate.startupContext));
                    PowerMockito.when(dnpContextJsSpy.get().log()).thenReturn(contextLogger);
                    jsVerticleDelegate.startupContext = dnpContextJsSpy.get();
                }))
                .test()
                .awaitCount(1);

        // the /src/test/resources/js/module-qe directory is a module with 2 event handlers
        assertEquals(2, jsVerticleDelegate.eventProcessors.size());

        // the /src/test/resources/js/module-qe directory is a module with 5 message handlers
        assertEquals(8, jsVerticleDelegate.messageProcessors.size());

        // the /src/test/resources/js/module-qe directory is a module with 1 error message handler, plus default
        assertEquals(2, jsVerticleDelegate.errorMessageProcessors.size());

        jsVerticleDelegate.rxUnRegisterConsumers()
                .doOnError(err -> fail(err.getMessage()))
                .test()
                .awaitCount(1);

        // after unregister consumers is called the processors should be cleared
        assertEquals(0, jsVerticleDelegate.eventProcessors.size());
        assertEquals(0, jsVerticleDelegate.messageProcessors.size());
        assertEquals(0, jsVerticleDelegate.errorMessageProcessors.size());

        // the jsVerticleDelegate.rxUnRegisterConsumers has to call the preDestroy method of each handler.
        // One of the handlers invokes context.transport() in its preDestroy function, so to verify preDestroy was
        // called we check the context.
        ArgumentCaptor<String> infoLog = ArgumentCaptor.forClass(String.class);
        Mockito.verify(contextLogger, Mockito.atLeastOnce()).info(infoLog.capture());
        List<String> infoLogs = infoLog.getAllValues();
        infoLogs.stream().filter(log -> log.equals("***** Pre-Destroy handler2"))
                .findFirst()
                .ifPresentOrElse(log -> System.out.println("preDestroy() successful"),
                        () -> fail("Handler destroy not detected"));
    }

    @Test
    public void invokeProcessOnRegisteredHandlerSuccess() {
        Whitebox.setInternalState(parentVerticle,
                "internalDelegates",
                Collections.singletonList(jsVerticleDelegate));

        String eventInputName = "qe:hello-request:v1";
        EventClient eventClient = setupForEventProcessingAndGetEventClient(eventInputName);

        //test successful request with all fields
        String message = "Hello from JS";
        JsonObject request1 = new JsonObject()
                .put("message", message);

        Try<GenericTLObject> responseTry = eventClient.send(eventInputName,
                Json.decodeValue(request1.encode(), GenericTLObject.class),
                GenericTLObject.class);

        GenericTLObject response = TestUtils.assertTry(responseTry);
        String expected = "Handler1 '" + message
                + "' \\d{1,3} Work Started \\w{3}, \\d{1,2} \\w{3} \\d{4} \\d{1,2}:\\d{2}:\\d{2} GMT";
        assertThat(response.get("message").toString(), matchesPattern(expected));
    }

    @Test
    public void invokeProcessOnRegisteredHandlerFailedRequest() {
        Whitebox.setInternalState(parentVerticle,
                "internalDelegates",
                Collections.singletonList(jsVerticleDelegate));

        String eventInputName = "qe:hello-request:v1";
        EventClient eventClient = setupForEventProcessingAndGetEventClient(eventInputName);

        //test missing required field message
        JsonObject request1 = new JsonObject()
                .put("message1", "Test")
                .put("hello", "");

        Try<GenericTLObject> responseTry1 = eventClient.send(eventInputName,
                Json.decodeValue(request1.encode(), GenericTLObject.class),
                GenericTLObject.class);

        SchemaValidationException ex = TestUtils.assertTry(responseTry1, SchemaValidationException.class);
        assertTrue(Stream.of(
                "validation-failed",
                "message: is missing but it is required")
                .allMatch(ex.getMessage()::contains));

        //test malformed request
        Try<String> responseTry2 = eventClient.send(eventInputName,
                "bad_string");

        assertTrue(responseTry2.isFailure());
        assertTrue(Stream.of("Unrecognized token 'bad_string'")
                .allMatch(responseTry2.getCause().getCause().getMessage()::contains));
    }

    @Test
    public void invokeProcessOnRegisteredHandlerWithImportSuccess() {
        Whitebox.setInternalState(parentVerticle,
                "internalDelegates",
                Collections.singletonList(jsVerticleDelegate));

        String eventInputName = "qe:hello-request:v1";
        EventClient eventClient = setupForEventProcessingAndGetEventClient(eventInputName);

        //test successful request with all fields
        String message = "Hello from JS";
        JsonObject request1 = new JsonObject()
                .put("message", message);

        Try<GenericTLObject> responseTry = eventClient.send(eventInputName,
                Json.decodeValue(request1.encode(), GenericTLObject.class),
                GenericTLObject.class);

        GenericTLObject response = TestUtils.assertTry(responseTry);

        String expected = "Handler1 '" + message
                + "' \\d{1,3} Work Started \\w{3}, \\d{1,2} \\w{3} \\d{4} \\d{1,2}:\\d{2}:\\d{2} GMT";
        assertThat(response.get("message").toString(), matchesPattern(expected));
    }

    @Test
    @Ignore //ignoring until the response schema is enabled
    public void invokeProcessOnRegisteredHandlerFailedResponse() {
        Whitebox.setInternalState(parentVerticle,
                "internalDelegates",
                Collections.singletonList(jsVerticleDelegate));

        String eventInputName = "qe:hello-request2:v1";
        EventClient eventClient = setupForEventProcessingAndGetEventClient(eventInputName);

        //test missing required field message
        JsonObject request1 = new JsonObject()
                .put("message", "giveMeBadResult");

        Try<String> responseTry1 = eventClient.send(eventInputName, request1.encode());
        SchemaValidationException ex = TestUtils.assertTry(responseTry1, SchemaValidationException.class);
        assertTrue(Stream.of(
                "Bad response",
                "validation-failed",
                "message: is missing but it is required")
                .allMatch(ex.getMessage()::contains));
    }

    @Test
    public void invokeProcessOnRegisteredDefaultHandler() {
        // Mock TLDB results
        String id = uuid();
        WriteResultEntry writeResultEntry = PowerMockito.mock(WriteResultEntry.class);
        PowerMockito.when(writeResultEntry.primaryKey()).thenReturn("demo:world:v1#" + id);

        WriteResult writeResult = PowerMockito.mock(WriteResult.class);
        PowerMockito.when(writeResult.documents()).thenReturn(Collections.singletonList(writeResultEntry));
        PowerMockito.when(tldbClientRx.insertOne(anyString(), any(WriteContext.class))).thenReturn(Single.just(writeResult));
        PowerMockito.when(tldbDelegator.insertOne(anyString(), any(TLDBDelegator.WriteContextPack.class), anyMap())).thenReturn(Single.just(writeResult));

        // Create DnpApplicationVerticleDelegateRx with startup context
        var delegateRx = new DnpApplicationVerticleDelegateRx(parentVerticle);

        Try<Maybe<TLContext>> whiteboxCreateCtx =
                Try.of(() -> Whitebox.invokeMethod(delegateRx, "createStartupContext",
                        moduleContext, new com.tracelink.dnp.utils.parser.JsonObject()));

        assertThat(whiteboxCreateCtx.isSuccess(), is(true));
        whiteboxCreateCtx.get()
                .doOnSuccess(ctx -> Whitebox.setInternalState(delegateRx, "startupContext", ctx))
                .test()
                .awaitCount(1)
                .assertNoErrors();

        Whitebox.setInternalState(parentVerticle,
                "internalDelegates",
                Arrays.asList(delegateRx, jsVerticleDelegate));

        // Setup for JS event processing
        String eventInputName = "demo:create-world:v1";
        EventClient eventClient = setupForEventProcessingAndGetEventClient(eventInputName, false);

        // Setup default CRUDQB event handlers
        Try<Completable> whiteboxTry = Try.of(() ->
                Whitebox.invokeMethod(parentVerticle, "registerDefaultEventHandlers"));
        Completable completable = TestUtils.assertTry(whiteboxTry);
        completable.test().awaitCount(1).assertNoErrors();

        parentVerticle.onStartup().test().awaitCount(1).assertNoErrors();

        JsonObject request = new JsonObject()
                .put("data", new GenericTLObject().with("message", "Hello from the unit test"));
        Try<String> responseTry = eventClient.send(eventInputName, request.encode());

        JsonObject response = new JsonObject(TestUtils.assertTry(responseTry));
        assertThat(response.getString("id"), is(id));
    }

    @Test
    public void invokeProcessOnRegisteredDeciderMessageHandlerV2Success() {
        MPFIntermediateMessageV2 message = registerMessageHandlersAndCreateDeciderV2InputMessage("testName");
        PowerMockito.when(mpfs3Helper.getAndDecodeS3File(anyString(), any(ContextLogger.class)))
                .thenReturn(Single.just(message.getMessage()));
        ArgumentCaptor<Message> captor = ArgumentCaptor.forClass(Message.class);
        PowerMockito.when(mpfs3Helper.saveMPFMessageToS3(captor.capture(), anyString()))
                .thenReturn(Single.just(""));
        TLMessageProcessor processor = jsVerticleDelegate.messageProcessors.stream()
                .filter(p -> p instanceof DnpDeciderProcessorJsV2 && p.getMessageService()
                        .equals("applicationId:name:messagePipelineId:messageServiceType"))
                .collect(Collectors.toList()).get(0);

        processor.processMessage(message, mpfs3Helper)
                .doOnError(err -> fail(err.getMessage()))
                .test()
                .awaitCount(1)
                .assertValue(CollectionUtils::isNotEmpty)
                .assertValue(list -> ((Message) list.get(1)).getPayload().contains("\"name\":\"test-name\""))
                .assertValue(list -> ((Message) list.get(1)).getPayload().contains("\"id\":\"test-ID\""))
                .assertValue(list -> Objects.isNull(((Message) list.get(1)).getPartitionGroupConfiguration()
                        .getPartitionGroupName()))
                .assertValue(list -> Objects.isNull(((Message) list.get(1)).getPartitionGroupConfiguration()
                        .getPartitionKey()))
                .assertValue(list -> StringUtils.equals(((Message) list.get(1)).getPartitionGroupConfiguration()
                                .getResponsePartitionGroupName(),
                        message.getMessage().getPartitionGroupConfiguration().getPartitionGroupName()))
                .assertValue(list -> StringUtils.equals(((Message) list.get(1)).getPartitionGroupConfiguration()
                                .getResponsePartitionKey(),
                        message.getMessage().getPartitionGroupConfiguration().getPartitionKey()))
                .assertValue(list -> !(((Message) list.get(1)).getPartitionGroupConfiguration()
                        .getFailOnInvalidPartitionGroup()))
                .assertValue(list -> PARTITION_GROUP_NAME.equals(((Message) list.get(0))
                                .getPartitionGroupConfiguration().getPartitionGroupName()))
                .assertValue(list -> PARTITION_KEY.equals(((Message) list.get(0))
                        .getPartitionGroupConfiguration().getPartitionKey()))
                .assertValue(list -> ((Message) list.get(0))
                        .getPartitionGroupConfiguration().getFailOnInvalidPartitionGroup())
                .assertValue(list -> {
                    Message savedMessage = captor.getValue();
                    Map<String, String> cvs = savedMessage.getContextVariables();
                    return cvs != null && cvs.isEmpty();
                });
        verify(mpfs3Helper, times(2)).copyPresignedUrlsToMPFS3Location(anyList(),
                anyMap(), anyString(), any(Message.class), any(ContextLogger.class));
        verify(mpfs3Helper, times(1)).generatePresignedUrlsFromMPFS3Location(anyList(),
                anyMap(), anyString(), anyBoolean());
    }

    @Test
    public void invokeProcessOnRegisteredDeciderResponseMessageHandlerV2Success() {
        MPFIntermediateMessageV2 message = registerMessageHandlersAndCreateDeciderV2InputResponseMessage("testName");
        MPFIntermediateMessageV2 parentMessage = registerMessageHandlersAndCreateDeciderV2InputMessage("testName");
        PowerMockito.when(mpfs3Helper.getAndDecodeS3File(anyString(), any(ContextLogger.class)))
                .thenReturn(Single.just(message.getMessage()));
        PowerMockito.when(mpfs3Helper.getAndDecodeS3File(any(MessageStackEntry.class), anyBoolean(), any(ContextLogger.class)))
                .thenReturn(Single.just(parentMessage.getMessage()));
        ArgumentCaptor<Message> captor = ArgumentCaptor.forClass(Message.class);
        PowerMockito.when(mpfs3Helper.saveMPFMessageToS3(captor.capture(), eq(MessageKeyUtils.determineS3MessageKey(parentMessage.getMessage()))))
                .thenReturn(Single.just(""));
        TLMessageProcessor processor = jsVerticleDelegate.messageProcessors.stream()
                .filter(p -> p instanceof DnpDeciderProcessorJsV2 && p.getMessageService()
                        .equals("applicationId:response-handler:messagePipelineId:messageServiceType"))
                .collect(Collectors.toList()).get(0);

        processor.processMessage(message, mpfs3Helper)
                .doOnError(err -> fail(err.getMessage()))
                .test()
                .awaitCount(1)
                .assertValue(CollectionUtils::isNotEmpty)
                .assertValue(list -> ((Message) list.get(1)).getPayload().contains("\"name\":\"test-name\""))
                .assertValue(list -> ((Message) list.get(1)).getPayload().contains("\"id\":\"test-ID\""))
                .assertValue(list -> Objects.isNull(((Message) list.get(1)).getPartitionGroupConfiguration()
                        .getPartitionGroupName()))
                .assertValue(list -> Objects.isNull(((Message) list.get(1)).getPartitionGroupConfiguration()
                        .getPartitionKey()))
                .assertValue(list -> StringUtils.equals(((Message) list.get(1)).getPartitionGroupConfiguration()
                                .getResponsePartitionGroupName(),
                        message.getMessage().getPartitionGroupConfiguration().getPartitionGroupName()))
                .assertValue(list -> StringUtils.equals(((Message) list.get(1)).getPartitionGroupConfiguration()
                                .getResponsePartitionKey(),
                        message.getMessage().getPartitionGroupConfiguration().getPartitionKey()))
                .assertValue(list -> !(((Message) list.get(1)).getPartitionGroupConfiguration()
                        .getFailOnInvalidPartitionGroup()))
                .assertValue(list -> PARTITION_GROUP_NAME.equals(((Message) list.get(0))
                        .getPartitionGroupConfiguration().getPartitionGroupName()))
                .assertValue(list -> PARTITION_KEY.equals(((Message) list.get(0))
                        .getPartitionGroupConfiguration().getPartitionKey()))
                .assertValue(list -> ((Message) list.get(0))
                        .getPartitionGroupConfiguration().getFailOnInvalidPartitionGroup())
                .assertValue(list -> {
                    Message savedMessage = captor.getValue();
                    Map<String, String> cvs = savedMessage.getContextVariables();
                    return cvs != null && !cvs.isEmpty() && cvs.get("var1").equals("val1");
                });
        verify(mpfs3Helper, times(2)).copyPresignedUrlsToMPFS3Location(anyList(),
                anyMap(), anyString(), any(Message.class), any(ContextLogger.class));
        verify(mpfs3Helper, times(1)).generatePresignedUrlsFromMPFS3Location(anyList(),
                anyMap(), anyString(), anyBoolean());
    }

    @Test
    public void invokeProcessOnRegisteredDeciderErrorMessageHandlerV2Success() {
        MPFIntermediateMessageV2 message = registerMessageHandlersAndCreateDeciderV2InputMessage("testName");
        PowerMockito.when(mpfs3Helper.getAndDecodeS3File(anyString(), any(ContextLogger.class)))
                .thenReturn(Single.just(message.getMessage()));
        ArgumentCaptor<Message> captor = ArgumentCaptor.forClass(Message.class);
        PowerMockito.when(mpfs3Helper.saveMPFMessageToS3(captor.capture(), anyString()))
                .thenReturn(Single.just(""));

        message.getMessage().setMessageError(new MessageError().withErrorMessage("Error occurred")
                .withErrorCode("400").withErrorArg("key1", "val1"));
        List<TLMessageProcessor> processors = jsVerticleDelegate.errorMessageProcessors.stream()
                .filter(p -> p instanceof DnpDeciderErrorMessageMessageProcessorJsV2
                        && ((DnpDeciderErrorMessageMessageProcessorJsV2) p).getMessageService().equals("applicationId:name:messagePipelineId:errorMessageServiceType"))
                .collect(Collectors.toList());
        assertThat(processors.size(), is(greaterThan(0)));
        TLMessageProcessor processor = processors.get(0);

        processor.processMessage(message, mpfs3Helper)
                .doOnError(err -> fail(err.getMessage()))
                .test()
                .awaitCount(1)
                .awaitDone(10, TimeUnit.SECONDS)
                .assertNoErrors()
                .assertValue(CollectionUtils::isNotEmpty)
                .assertValue(list -> ((Message) list.get(0)).getPayload().contains("Error occurred"))
                .assertValue(list -> ((Message) list.get(0)).getPayload().contains("400"))
                .assertValue(list -> ((Message) list.get(0)).getPayload().contains("\"errorArg\":\"val1\""));
        verify(mpfs3Helper, times(1)).copyPresignedUrlsToMPFS3Location(anyList(),
                anyMap(), anyString(), any(Message.class), any(ContextLogger.class));
        verify(mpfs3Helper, times(1)).generatePresignedUrlsFromMPFS3Location(anyList(),
                anyMap(), anyString(), anyBoolean());
    }

    @Test
    public void invokeProcessOnRegisteredActivityMessageHandlerV2Success() {
        MPFIntermediateMessageV2 message = registerMessageHandlersAndCreateActivityV2InputMessage();
        message.getMessage().setPartitionGroupConfiguration(new PartitionGroupConfiguration()
                .withResponsePartitionGroupName(PARENT_PARTITION_GROUP_NAME)
                .withResponsePartitionKey(PARENT_PARTITION_KEY));
        jsVerticleDelegate.messageProcessors.stream()
                .filter(processor -> processor instanceof DnpActivityProcessorJsV2)
                .findFirst()
                .orElseThrow()
                .processMessage(message, mpfs3Helper)
                .test()
                .assertNoErrors()
                .awaitCount(1)
                .assertValue(val -> !val.isEmpty())
                .assertValue(list -> ((Message) list.get(0)).getPayload().contains("\"name\":\"test-name\""))
                .assertValue(list -> ((Message) list.get(0)).getPayload().contains("\"id\":\"test-ID\""))
                .assertValue(list -> ((Message) list.get(0)).getPartitionGroupConfiguration().getPartitionGroupName()
                        .equals(PARENT_PARTITION_GROUP_NAME))
                .assertValue(list -> ((Message) list.get(0)).getPartitionGroupConfiguration().getPartitionKey()
                        .equals(PARENT_PARTITION_KEY));
        verify(mpfs3Helper, times(1)).copyPresignedUrlsToMPFS3Location(anyList(),
                anyMap(), anyString(), any(Message.class), any(ContextLogger.class));
        verify(mpfs3Helper, times(1)).generatePresignedUrlsFromMPFS3Location(anyList(),
                anyMap(), anyString(), anyBoolean());
    }

    @Test
    public void invokeProcessOnRegisteredNotificationMessageHandlerV2Success() {
        MPFIntermediateMessageV2 message = registerMessageHandlersAndCreateNotificationV2InputMessage("testName");
        jsVerticleDelegate.messageProcessors.stream()
                .filter(processor -> processor instanceof DnpNotificationProcessorJsV2)
                .findFirst()
                .orElseThrow()
                .processMessage(message, mpfs3Helper)
                .doOnError(err -> fail(err.getMessage()))
                .test()
                .awaitCount(1)
                .assertValue(CollectionUtils::isNotEmpty)
                .assertValue(list -> ((Message) list.get(0)).getPayload().contains("\"name\":\"test-name\""))
                .assertValue(list -> ((Message) list.get(0)).getPayload().contains("\"id\":\"test-ID\""));
        verify(mpfs3Helper, times(1)).copyPresignedUrlsToMPFS3Location(anyList(),
                anyMap(), anyString(), any(Message.class), any(ContextLogger.class));
        verify(mpfs3Helper, times(1)).generatePresignedUrlsFromMPFS3Location(anyList(),
                anyMap(), anyString(), anyBoolean());
    }

    private MPFIntermediateMessageV2 registerMessageHandlersAndCreateNotificationV2InputMessage(String messagePayloadName) {
        registerMessageHandlersForTest();

        JsonSchemaManager jsonSchemaManager = PowerMockito.mock(JsonSchemaManager.class);
        PowerMockito.mockStatic(JsonSchemaManager.class);
        Mockito.when(JsonSchemaManager.getInstance(moduleContext)).thenReturn(jsonSchemaManager);
        Mockito.when(jsonSchemaManager.validateJson(any(), anyString(), anyString(), anyString(), any())).thenReturn(Completable.complete());
        MPFIntermediateMessageV2 message =
                new MPFIntermediateMessageV2(MPFBaseUtil.createMockNotificationMessage(contextLogger))
                        .withContextLogger(contextLogger);
        message.setContextReqs(createMPFContextReqsCarrier());
        message.getMessage().setPayload("{\"id\":\"test-ID\",\"name\":\"test-name\"}");
        return message;
    }

    private MPFIntermediateMessageV2 registerMessageHandlersAndCreateDeciderV2InputMessage(String messagePayloadName) {
        registerMessageHandlersForTest();

        JsonSchemaManager jsonSchemaManager = PowerMockito.mock(JsonSchemaManager.class);
        PowerMockito.mockStatic(JsonSchemaManager.class);
        Mockito.when(JsonSchemaManager.getInstance(moduleContext)).thenReturn(jsonSchemaManager);
        Mockito.when(jsonSchemaManager.validateJson(any(), anyString(), anyString(), anyString(), any())).thenReturn(Completable.complete());
        MPFIntermediateMessageV2 message = new MPFIntermediateMessageV2(createMockDeciderMessage(contextLogger))
                .withContextLogger(contextLogger);
        message.setContextReqs(createMPFContextReqsCarrier());
        message.getMessage().setPayload("{\"id\":\"test-ID\",\"name\":\"test-name\",\"data\":{\"currentRetryCount\":3,\"messageProcessingId\":\"123456789\",\"initiatingMessageType\":\"app-name:decider:v1\",\"contextVariables\":[],\"errorArgs\":[]}}");
        message.getMessage().setRetrialConfiguration(new MessageRetrialConfiguration().withParkBackOffInSeconds(12345L).withMaxRetryCount(4));
        Map<String, String> contextVariables = new HashMap<>();
        contextVariables.put("var1", "val1");
        message.getMessage().setContextVariables(contextVariables);
        return message;
    }

    private MPFIntermediateMessageV2 registerMessageHandlersAndCreateDeciderV2InputResponseMessage(String messagePayloadName) {
        registerMessageHandlersForTest();

        JsonSchemaManager jsonSchemaManager = PowerMockito.mock(JsonSchemaManager.class);
        PowerMockito.mockStatic(JsonSchemaManager.class);
        Mockito.when(JsonSchemaManager.getInstance(moduleContext)).thenReturn(jsonSchemaManager);
        Mockito.when(jsonSchemaManager.validateJson(any(), anyString(), anyString(), anyString(), any())).thenReturn(Completable.complete());
        MPFIntermediateMessageV2 message = new MPFIntermediateMessageV2(createMockDeciderResponseMessage(contextLogger))
                .withContextLogger(contextLogger);
        message.setContextReqs(createMPFContextReqsCarrier());
        message.getMessage().setPayload("{\"id\":\"test-ID\",\"name\":\"test-name\",\"data\":{\"currentRetryCount\":3,\"messageProcessingId\":\"123456789\",\"initiatingMessageType\":\"app-name:decider:v1\",\"contextVariables\":[],\"errorArgs\":[]}}");
        message.getMessage().setRetrialConfiguration(new MessageRetrialConfiguration().withParkBackOffInSeconds(12345L).withMaxRetryCount(4));
        Map<String, String> contextVariables = new HashMap<>();
        contextVariables.put("var1", "val1");
        message.getMessage().setContextVariables(contextVariables);
        return message;
    }

    private MPFIntermediateMessageV2 registerMessageHandlersAndCreateActivityV2InputMessage() {
        registerMessageHandlersForTest();

        JsonSchemaManager jsonSchemaManager = PowerMockito.mock(JsonSchemaManager.class);
        PowerMockito.mockStatic(JsonSchemaManager.class);
        Mockito.when(JsonSchemaManager.getInstance(moduleContext)).thenReturn(jsonSchemaManager);
        Mockito.when(jsonSchemaManager.validateJson(any(), anyString(), anyString(), anyString(), any())).thenReturn(Completable.complete());
        MPFIntermediateMessageV2 message = new MPFIntermediateMessageV2(createMockActivityMessage(contextLogger))
                .withContextLogger(contextLogger);
        message.setContextReqs(createMPFContextReqsCarrier());
        message.getMessage().setPayload("{\"id\":\"test-ID\",\"name\":\"test-name\"}");
        return message;
    }

    private void registerMessageHandlersForTest() {
        mockStatic(PojoSchemaUtils.class);
        when(PojoSchemaUtils.getFullClassName(MPFBaseUtil.PAYLOAD_SCHEMA_NAME)).thenReturn(MPFBaseUtil.MessagePayload.class.getName());

        TLAppScanner appScanner = new TLAppScanner(moduleContext, contextLogger, null, "");
        appScanner.performScan()
                .map(result -> result.withEventHandlers(Lists.newArrayList()))
                .flatMapCompletable(results -> jsVerticleDelegate.registerHandlersAndAppModules(moduleContext, results))
                .test()
                .awaitCount(1)
                .awaitDone(10, TimeUnit.SECONDS)
                .assertNoErrors();
    }

    private MPFContextReqsCarrier createMPFContextReqsCarrier() {
        MPFContextReqsCarrier carrierMock = Mockito.mock(MPFContextReqsCarrier.class);
        when(carrierMock.getVaultKeyLoader()).thenReturn(jsVerticleDelegate.parent.getVaultKeyLoader());
        when(carrierMock.getCoordinator()).thenReturn(jsVerticleDelegate.parent.getApplicationCoordinator());
        when(carrierMock.getPolicyVerifier()).thenReturn(jsVerticleDelegate.parent.getPolicyVerifier());
        return carrierMock;
    }
}
