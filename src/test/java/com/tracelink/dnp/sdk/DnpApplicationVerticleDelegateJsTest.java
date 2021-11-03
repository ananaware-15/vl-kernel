package com.tracelink.dnp.sdk;

import com.google.common.collect.Lists;
import com.tracelink.dnp.adminutils.test.UnitTestUtils;
import com.tracelink.dnp.adminutils.test.annotations.HostExport;
import com.tracelink.dnp.api.context.TLContext;
import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.api.context.messages.MPFContext;
import com.tracelink.dnp.api.context.transport.EventClient;
import com.tracelink.dnp.api.context.worldview.tldb.context.WriteContext;
import com.tracelink.dnp.api.context.worldview.tldb.result.WriteResult;
import com.tracelink.dnp.api.context.worldview.tldb.result.WriteResultEntry;
import com.tracelink.dnp.api.exceptions.MessageProcessException;
import com.tracelink.dnp.api.exceptions.NotFoundException;
import com.tracelink.dnp.api.exceptions.SchemaValidationException;
import com.tracelink.dnp.api.messages.TLMessageErrorType;
import com.tracelink.dnp.pojos.headers.internalrequestheaderv2.HeadersInternalRequestHeaderV2;
import com.tracelink.dnp.sdk.annotations.AnnotationProcessor;
import com.tracelink.dnp.sdk.appregister.TLAppScanner;
import com.tracelink.dnp.sdk.authzclient.VaultKeyLoader;
import com.tracelink.dnp.sdk.authzclient.opa.PolicyVerifier;
import com.tracelink.dnp.sdk.authzclient.token.TLAuthzTokenClient;
import com.tracelink.dnp.sdk.config.MPFConfigRetriever;
import com.tracelink.dnp.sdk.config.MPFConfigRetrieverRegistry;
import com.tracelink.dnp.sdk.context.DnpContextBuilder;
import com.tracelink.dnp.sdk.context.JsTestBase;
import com.tracelink.dnp.sdk.context.ModuleContext;
import com.tracelink.dnp.sdk.context.ModuleHealthCheckConfig;
import com.tracelink.dnp.sdk.context.js.DnpContextJs;
import com.tracelink.dnp.sdk.context.transport.EventClientImplTest;
import com.tracelink.dnp.sdk.context.worldview.TLDBDelegator;
import com.tracelink.dnp.sdk.context.worldview.TLDBDelegatorsCache;
import com.tracelink.dnp.sdk.context.worldview.rx.TLDBClientRxCacheAdapter;
import com.tracelink.dnp.sdk.context.worldview.rx.TLDBClientRxImpl;
import com.tracelink.dnp.sdk.graal.ContextPoolConductor;
import com.tracelink.dnp.sdk.handlers.events.TLEventProcessor;
import com.tracelink.dnp.sdk.handlers.messages.v1.js.DnpActivityProcessorJsV1;
import com.tracelink.dnp.sdk.handlers.messages.v1.js.DnpDeciderProcessorJsV1;
import com.tracelink.dnp.sdk.handlers.messages.v1.js.DnpNotificationProcessorJsV1;
import com.tracelink.dnp.sdk.health.check.ApplicationHealthCheck;
import com.tracelink.dnp.sdk.models.GenericTLObject;
import com.tracelink.dnp.sdk.module.common.TLApplicationModuleHolder;
import com.tracelink.dnp.sdk.mpf.consume.MPFMessagePipelineManagerRegistry;
import com.tracelink.dnp.sdk.mpf.message.MPFContextImpl;
import com.tracelink.dnp.sdk.mpf.message.v1.MPFIntermediateMessage;
import com.tracelink.dnp.sdk.mpf.message.v1.MessageInternal;
import com.tracelink.dnp.sdk.mpf.produce.ProducerRegistry;
import com.tracelink.dnp.sdk.mpf.repo.TLMessageHandlerRegistry;
import com.tracelink.dnp.sdk.mpf.utils.MPFBaseUtil;
import com.tracelink.dnp.sdk.prefixlookup.PrefixLookupManagerVertex;
import com.tracelink.dnp.sdk.utils.ContextPoolHelper;
import com.tracelink.dnp.sdk.utils.EnvironmentUtils;
import com.tracelink.dnp.sdk.utils.GlobalConstants;
import com.tracelink.dnp.sdk.utils.JsUtils;
import com.tracelink.dnp.sdk.utils.JsonSchemaManager;
import com.tracelink.dnp.sdk.utils.PojoSchemaUtils;
import com.tracelink.dnp.sdk.utils.TestUtils;
import com.tracelink.dnp.sdk.utils.Utils;
import com.tracelink.dnp.utils.functional.Try;
import io.reactivex.Completable;
import io.reactivex.Maybe;
import io.reactivex.Single;
import io.reactivex.schedulers.Schedulers;
import io.vertx.core.Context;
import io.vertx.core.Vertx;
import io.vertx.core.json.Json;
import io.vertx.core.json.JsonObject;
import io.vertx.reactivex.kafka.client.producer.KafkaProducer;
import org.apache.commons.collections4.CollectionUtils;
import org.apache.commons.lang3.reflect.FieldUtils;
import org.apache.commons.lang3.tuple.Pair;
import org.junit.After;
import org.junit.Before;
import org.junit.Ignore;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.junit.runners.BlockJUnit4ClassRunner;
import org.mockito.ArgumentCaptor;
import org.mockito.Mock;
import org.mockito.Mockito;
import org.powermock.api.mockito.PowerMockito;
import org.powermock.core.classloader.annotations.PowerMockIgnore;
import org.powermock.core.classloader.annotations.PrepareForTest;
import org.powermock.modules.junit4.PowerMockRunner;
import org.powermock.modules.junit4.PowerMockRunnerDelegate;
import org.powermock.reflect.Whitebox;

import java.lang.annotation.Annotation;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;
import java.util.stream.Stream;

import static com.tracelink.dnp.utils.DnpUtils.uuid;
import static org.hamcrest.Matchers.contains;
import static org.hamcrest.Matchers.containsInAnyOrder;
import static org.hamcrest.Matchers.greaterThan;
import static org.hamcrest.Matchers.instanceOf;
import static org.hamcrest.Matchers.is;
import static org.hamcrest.Matchers.matchesPattern;
import static org.hamcrest.Matchers.notNullValue;
import static org.hamcrest.Matchers.startsWith;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertThat;
import static org.junit.Assert.assertTrue;
import static org.junit.Assert.fail;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyBoolean;
import static org.mockito.ArgumentMatchers.anyInt;
import static org.mockito.ArgumentMatchers.anyMap;
import static org.mockito.ArgumentMatchers.anySet;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.when;
import static org.powermock.api.mockito.PowerMockito.mock;
import static org.powermock.api.mockito.PowerMockito.mockStatic;

@RunWith(PowerMockRunner.class)
@PowerMockRunnerDelegate(BlockJUnit4ClassRunner.class)
@PowerMockIgnore({"com.sun.org.apache.xerces.*", "javax.xml.*", "org.xml.*", "javax.management.*"})
@PrepareForTest({MPFConfigRetrieverRegistry.class, ProducerRegistry.class, KafkaProducer.class,
        ApplicationHealthCheck.class, EnvironmentUtils.class, TLDBDelegatorsCache.class, PojoSchemaUtils.class,
        Schedulers.class, JsonSchemaManager.class, DnpApplicationVerticleDelegateJs.class})
public class DnpApplicationVerticleDelegateJsTest extends JsTestBase {
    private static final String appName = "qe";
    private static final String moduleName = "module-qe";

    @Mock
    private ContextLogger contextLogger;

    @Mock
    private TLDBDelegator tldbDelegator;

    private io.vertx.core.Vertx vertx;
    private ModuleContext moduleContext;
    private TLApplicationVerticle parentVerticle;
    private DnpApplicationVerticleDelegateJs jsVerticleDelegate;
    private com.tracelink.dnp.utils.parser.JsonObject defaultConfig;
    private io.vertx.reactivex.core.Vertx coreVertx;
    private TLDBClientRxImpl tldbClientRx;

    @Before
    public void beforeEach() throws Exception {
        super.beforeEach();

        List<Class<? extends Annotation>> allowAccess = Collections.singletonList(HostExport.class);
        Whitebox.setInternalState(ContextPoolConductor.class, "ALLOW_ACCESS", allowAccess);

        tldbDelegator = prepareMockTLDBClient();
        Mockito.when(tldbDelegator.setCacheAdapter(any(TLDBClientRxCacheAdapter.class))).thenReturn(tldbDelegator);
        tldbClientRx = PowerMockito.mock(TLDBClientRxImpl.class);
        PowerMockito.whenNew(TLDBClientRxImpl.class).withAnyArguments().thenReturn(tldbClientRx);
        PowerMockito.when(tldbClientRx.setContext(any())).thenReturn(tldbClientRx);
        PowerMockito.when(tldbClientRx.setModuleContext(any())).thenReturn(tldbClientRx);
        PowerMockito.when(tldbClientRx.setRedisClient(any())).thenReturn(tldbClientRx);
        PowerMockito.when(tldbClientRx.setWvFactGenerationConfig(any())).thenReturn(tldbClientRx);
        PowerMockito.when(tldbClientRx.setAccessControlContext(any(TLAuthzTokenClient.class), anyBoolean(), anySet())).thenReturn(tldbClientRx);
        PowerMockito.when(tldbClientRx.initProcessorChain()).thenReturn(tldbClientRx);

        MPFConfigRetriever mpfConfigRetriever = Mockito.mock(MPFConfigRetriever.class);
        when(mpfConfigRetriever.getConfigForAppMesssageInfo(anyString()))
                .thenReturn(Single.just(MPFBaseUtil.getMockAppMessageInfo()));

        when(mpfConfigRetriever.getConfigForMessageType(MPFBaseUtil.DECIDER_MESSAGE_TYPE))
                .thenReturn(Single.just(MPFBaseUtil.getDeciderMessageType()));

        when(mpfConfigRetriever.getConfigForMessageType(MPFBaseUtil.ACTIVITY_MESSAGE_TYPE))
                .thenReturn(Single.just(MPFBaseUtil.getActivityMessageType()));

        when(mpfConfigRetriever.getConfigForMessageType(MPFBaseUtil.FACT_MESSAGE_TYPE))
                .thenReturn(Single.just(MPFBaseUtil.getFactMessageType()));

        when(mpfConfigRetriever.getConfigForMessageService(MPFBaseUtil.DECIDER_MESSAGE_SERVICE))
                .thenReturn(Single.just(MPFBaseUtil.getDeciderMessageService()));

        when(mpfConfigRetriever.getConfigForMessageService(MPFBaseUtil.ACTIVITY_MESSAGE_SERVICE))
                .thenReturn(Single.just(MPFBaseUtil.getActivityMessageService()));

        when(mpfConfigRetriever.getConfigForMessageService(MPFBaseUtil.FACT_MESSAGE_SERVICE))
                .thenReturn(Single.just(MPFBaseUtil.getFactMessageService()));
        MPFConfigRetrieverRegistry mpfConfigRetrieverRegistry = mock(MPFConfigRetrieverRegistry.class);
        when(mpfConfigRetrieverRegistry.getTlMpfConfigRetriever()).thenReturn(mpfConfigRetriever);

        mockStatic(MPFConfigRetrieverRegistry.class);
        when(MPFConfigRetrieverRegistry.getInstance()).thenReturn(mpfConfigRetrieverRegistry);

        @SuppressWarnings("unchecked")
        KafkaProducer<Object, Object> kafkaProducer = mock(KafkaProducer.class);
        mockStatic(KafkaProducer.class);
        when(KafkaProducer.create(any(io.vertx.reactivex.core.Vertx.class), anyMap())).thenReturn(kafkaProducer);

        ProducerRegistry producerRegistry = mock(ProducerRegistry.class);
        when(producerRegistry.getKafkaProducer()).thenReturn(Single.just(kafkaProducer));
        mockStatic(ProducerRegistry.class);
        when(ProducerRegistry.getInstance()).thenReturn(producerRegistry);

        defaultConfig = new com.tracelink.dnp.utils.parser.JsonObject();
        defaultConfig.put("initialOwner", "test");
        defaultConfig.put("initialInternalDataSpace", "test");
        defaultConfig.put("initialOutboundDataSpace", "test");
        defaultConfig.put("moduleHealthcheck",
                com.tracelink.dnp.utils.parser.JsonObject.mapFrom(new ModuleHealthCheckConfig().withMilliSecondFrequency(50))
                .orElse(new com.tracelink.dnp.utils.parser.JsonObject()));

        moduleContext = createModuleContext();

        parentVerticle = new TLApplicationVerticle();
        this.vertx = Vertx.vertx();
        parentVerticle.init(this.vertx, Mockito.mock(Context.class));
        parentVerticle.moduleContext = moduleContext;
        parentVerticle.baseLogger = Utils.createStartUpLogger(TLApplicationVerticle.class, moduleContext);
        parentVerticle.config = new JsonObject();
        parentVerticle.vaultKeyLoader = mock(VaultKeyLoader.class);
        parentVerticle.setMessageRegistries(new MPFMessagePipelineManagerRegistry(), new TLMessageHandlerRegistry());

        ContextPoolConductor conductor = PowerMockito.mock(ContextPoolConductor.class);
        PowerMockito.when(conductor.onConfigChange(any())).thenReturn(Completable.complete());
        PowerMockito.when(conductor.getPoolForHandler(anyString())).thenAnswer(inv -> {
            String handler = inv.getArgument(0);
            return ContextPoolHelper.getGraalContextPoolForHandler(handler);
        });
        Whitebox.setInternalState(parentVerticle, conductor, TLApplicationVerticle.class);

        PolicyVerifier policyVerifier = PowerMockito.mock(PolicyVerifier.class);
        Whitebox.setInternalState(parentVerticle, policyVerifier, TLApplicationVerticle.class);

        PrefixLookupManagerVertex prefixLookupManager = PowerMockito.mock(PrefixLookupManagerVertex.class);
        Whitebox.setInternalState(parentVerticle, prefixLookupManager, TLBaseVerticle.class);

        coreVertx = new io.vertx.reactivex.core.Vertx(vertx);
        TLDBDelegatorsCache.getInstance().init(new io.vertx.reactivex.core.Vertx(vertx));
        contextLogger = UnitTestUtils.createUnitTestLogger(getClass());

        jsVerticleDelegate = PowerMockito.spy(new DnpApplicationVerticleDelegateJs(parentVerticle));
        jsVerticleDelegate.initialize(moduleContext)
                .test()
                .assertNoErrors();
        // Clearing the ApplicationHealthCheck INSTANCE in case it was already initialized.
        Try.run(() -> FieldUtils.writeDeclaredStaticField(ApplicationHealthCheck.class, "INSTANCE", null, true));
        ApplicationHealthCheck.init(vertx, contextLogger, 60000L);
    }

    @After
    public void afterEach() {
        jsVerticleDelegate.onStop()
                .test()
                .awaitDone(5, TimeUnit.SECONDS);
        parentVerticle.rxStop()
                .test()
                .awaitDone(5, TimeUnit.SECONDS);
        moduleContext = null;
        jsVerticleDelegate = null;
    }

    @Test
    public void verifyRegisteredEventHandlers() throws Exception {
        AtomicReference<ContextLogger> loggerSpy = new AtomicReference<>();
        ContextLogger childLoggerSpy = Mockito.spy(UnitTestUtils.createUnitTestLogger(getClass()));

        loggerSpy.set(Mockito.spy(jsVerticleDelegate.defaultLogger));
        PowerMockito.when(loggerSpy.get().createChildLogger()).thenReturn(childLoggerSpy);
        Whitebox.setInternalState(jsVerticleDelegate, "defaultLogger", loggerSpy.get());

        var goodEventProcessor = Mockito.mock(TLEventProcessor.class);
        Mockito.when(goodEventProcessor.getEventTopic()).thenReturn("good");
        Mockito.when(goodEventProcessor.isRegistered()).thenReturn(true);
        jsVerticleDelegate.eventProcessors.add(goodEventProcessor);

        var badEventProcessor = Mockito.mock(TLEventProcessor.class);
        Mockito.when(badEventProcessor.getEventTopic()).thenReturn("bad-event");
        Mockito.when(badEventProcessor.isRegistered()).thenReturn(false);
        jsVerticleDelegate.eventProcessors.add(badEventProcessor);

        var badV2EventProcessor = Mockito.mock(TLEventProcessor.class);
        Mockito.when(badV2EventProcessor.getEventTopic()).thenReturn("bad-eventV2");
        Mockito.when(badV2EventProcessor.isRegistered()).thenReturn(false);
        jsVerticleDelegate.eventProcessors.add(badV2EventProcessor);

        var badV2EventProcessor2 = Mockito.mock(TLEventProcessor.class);
        Mockito.when(badV2EventProcessor2.getEventTopic()).thenReturn("bad-eventV2");
        Mockito.when(badV2EventProcessor2.isRegistered()).thenReturn(true);
        jsVerticleDelegate.eventProcessors.add(badV2EventProcessor2);

        var badEventProcessor2 = Mockito.mock(TLEventProcessor.class);
        Mockito.when(badEventProcessor2.getEventTopic()).thenReturn("bad-event");
        Mockito.when(badEventProcessor2.isRegistered()).thenReturn(true);
        jsVerticleDelegate.eventProcessors.add(badEventProcessor2);

        Completable result = Whitebox.invokeMethod(jsVerticleDelegate, "verifyRegisteredEventHandlers");
        result.test()
                .assertNoErrors()
                .awaitDone(10, TimeUnit.SECONDS);

        ArgumentCaptor<String> errorLog = ArgumentCaptor.forClass(String.class);
        Mockito.verify(loggerSpy.get(), Mockito.times(2)).error(errorLog.capture());
        assertThat(errorLog.getAllValues().get(0), is("Event handler [bad-event] is not registered"));
        assertThat(errorLog.getAllValues().get(1), is("Event handler [bad-eventV2] is not registered"));

        ArgumentCaptor<String> debugLog = ArgumentCaptor.forClass(String.class);
        Mockito.verify(loggerSpy.get(), Mockito.times(2)).debug(debugLog.capture());
        assertThat(debugLog.getAllValues().get(0),
                is("Event handler [bad-eventV2] was not registered but is now registered"));
        assertThat(debugLog.getAllValues().get(1),
                is("Event handler [bad-event] was not registered but is now registered"));
    }

    @Test
    public void registerApplicationModulesAndHandlers() {
        AnnotationProcessor annotationProcessor = new AnnotationProcessor(this.getClass().getClassLoader(), moduleContext);
        annotationProcessor.setDeployedAt(moduleContext.getDeployedAt());

        TLAppScanner appScanner =
                new TLAppScanner(coreVertx, moduleContext, annotationProcessor, getBasePackage(), contextLogger);

        AtomicReference<DnpContextJs> dnpContextJsSpy = new AtomicReference<>();
        AtomicReference<ContextLogger> loggerSpy = new AtomicReference<>();
        ContextLogger childLoggerSpy = Mockito.spy(UnitTestUtils.createUnitTestLogger(getClass()));
        appScanner.performScan()
                .flatMapCompletable(results -> jsVerticleDelegate.registerHandlersAndAppModules(moduleContext, results))
                .andThen(Completable.fromRunnable(() -> {
                    //wrapping the startupContext of the jsVerticleDelegate into a Spy
                    // so that we can spy on the methods being called on it
                    dnpContextJsSpy.set(Mockito.spy((DnpContextJs) jsVerticleDelegate.startupContext));
                    jsVerticleDelegate.startupContext = dnpContextJsSpy.get();

                    loggerSpy.set(Mockito.spy(jsVerticleDelegate.defaultLogger));
                    PowerMockito.when(loggerSpy.get().createChildLogger()).thenReturn(childLoggerSpy);
                    Whitebox.setInternalState(jsVerticleDelegate, "defaultLogger", loggerSpy.get());
                }))
                .test()
                .assertNoErrors()
                .awaitDone(10, TimeUnit.SECONDS);

        assertThat(jsVerticleDelegate.appModuleHolders.size(), is(1));

        TLApplicationModuleHolder holder = jsVerticleDelegate.appModuleHolders.get(0);
        assertThat(holder.dataObjects().size(), is(1));
        assertThat(holder.dataObjects(), contains("demo:world:v1"));
        assertThat(holder.nonPersistentObject().size(), is(0));
        assertThat(holder.linking(), is(true));
        assertThat(holder.linkingOff().size(), is(2));
        assertThat(holder.linkingOff(), containsInAnyOrder("demo:universe:v1", "demo:multiverse:v1"));

        assertThat(jsVerticleDelegate.eventProcessors.size(), is(3));
        assertThat(jsVerticleDelegate.messageProcessors.size(), is(3));

        jsVerticleDelegate.onStartup()
                .doOnError(err -> fail(err.getMessage()))
                .test()
                .awaitDone(5, TimeUnit.SECONDS);

        TestUtils.sleep(100);

        // the jsVerticleDelegate.onStartup has to call the onStartup of each module.
        // module-qe onStartup function invokes context.transport(), so to verify onStartup was called we check
        // the context.
        Mockito.verify(dnpContextJsSpy.get(), Mockito.times(1)).transport();

        // Verify health check has happened at least once
        var cache = dnpContextJsSpy.get().instanceCache().getCache();
        assertThat(cache.get("onHealthCheck"), is(notNullValue()));
        assertThat(cache.get("onHealthCheck"), is(instanceOf(Long.class)));
        assertThat((long) cache.get("onHealthCheck"), is(greaterThan(0L)));

        // Test onConfigChange
        Map<String, Object> config = Map.of(
                "key1", "value1",
                "key2", true
        );
        jsVerticleDelegate.onConfigChange(config)
                .doOnError(err -> fail(err.getMessage()))
                .test()
                .awaitDone(5, TimeUnit.SECONDS);

        // module-qe onConfigChange function logs a special message
        ArgumentCaptor<String> infoLog = ArgumentCaptor.forClass(String.class);
        Mockito.verify(childLoggerSpy, Mockito.times(1)).info(infoLog.capture());
        assertThat(infoLog.getValue(), is("***** New config for module1 key1=" + config.get("key1")));
    }

    @Test
    public void rxUnregisterConsumers() {
        AnnotationProcessor annotationProcessor = new AnnotationProcessor(this.getClass().getClassLoader(), moduleContext);
        annotationProcessor.setDeployedAt(moduleContext.getDeployedAt());

        TLAppScanner appScanner =
                new TLAppScanner(coreVertx, moduleContext, annotationProcessor, getBasePackage(), contextLogger);

        AtomicReference<DnpContextJs> dnpContextJsSpy = new AtomicReference<>();
        ContextLogger childLoggerSpy = Mockito.spy(UnitTestUtils.createUnitTestLogger(getClass()));
        ContextLogger logger = Mockito.spy(UnitTestUtils.createUnitTestLogger(getClass()));
        PowerMockito.when(logger.createChildLogger()).thenReturn(childLoggerSpy);

        appScanner.performScan()
                .map(result -> result.withProxyHandlers(Collections.emptyList()))
                .flatMapCompletable(results -> jsVerticleDelegate.registerHandlersAndAppModules(moduleContext, results))
                .andThen(Completable.fromRunnable(() -> {
                    //wrapping the startupContext of the jsVerticleDelegate into a Spy
                    // so that we can spy on the methods being called on it
                    dnpContextJsSpy.set(Mockito.spy((DnpContextJs) jsVerticleDelegate.startupContext));
                    PowerMockito.when(dnpContextJsSpy.get().log()).thenReturn(logger);
                    jsVerticleDelegate.startupContext = dnpContextJsSpy.get();
                }))
                .test()
                .awaitDone(10, TimeUnit.SECONDS);

        // the /src/test/resources/js/module-qe directory is a module with 2 event handlers
        assertEquals(2, jsVerticleDelegate.eventProcessors.size());

        // the /src/test/resources/js/module-qe directory is a module with 3 message handlers
        assertEquals(3, jsVerticleDelegate.messageProcessors.size());

        jsVerticleDelegate.rxUnRegisterConsumers()
                .doOnError(err -> fail(err.getMessage()))
                .test()
                .awaitDone(10, TimeUnit.SECONDS);

        // after unregister consumers is called the processors should be cleared
        assertEquals(0, jsVerticleDelegate.eventProcessors.size());
        assertEquals(0, jsVerticleDelegate.messageProcessors.size());

        // the jsVerticleDelegate.rxUnRegisterConsumers has to call the preDestroy method of each handler.
        // One of the handlers invokes context.transport() in its preDestroy function, so to verify preDestroy was
        // called we check the context.
        ArgumentCaptor<String> infoLog = ArgumentCaptor.forClass(String.class);
        Mockito.verify(childLoggerSpy, Mockito.times(2)).info(infoLog.capture());
        assertThat(infoLog.getAllValues().get(0), is("***** Pre-Destroy handler2"));
        assertThat(infoLog.getAllValues().get(1), startsWith("Transport Instance ="));
    }

    @Test
    public void invokeProcessOnRegisteredHandlerSuccess() {
        String eventInputName = "qe:hello-request:v1";
        EventClient eventClient = setupForEventProcessingAndGetEventClient(eventInputName);

        //test successful request with all fields
        String message = "Hello from JS";
        JsonObject request1 = new JsonObject()
                .put("message", message);

        Try<GenericTLObject> responseTry = eventClient.send(eventInputName,
                Json.decodeValue(request1.encode(), GenericTLObject.class),
                GenericTLObject.class);

        assertTrue(responseTry.isSuccess());
        String expected = "Handler1 '" + message
                + "' \\d{1,3} Work Started \\w{3}, \\d{1,2} \\w{3} \\d{4} \\d{1,2}:\\d{2}:\\d{2} GMT";
        assertThat(responseTry.get().get("message").toString(), matchesPattern(expected));
    }

    @Test
    public void invokeProcessOnRegisteredHandlerFailedRequest() {
        String eventInputName = "qe:hello-request:v1";
        EventClient eventClient = setupForEventProcessingAndGetEventClient(eventInputName);

        //test missing required field message
        JsonObject request1 = new JsonObject()
                .put("message1", "Test")
                .put("hello", "");

        Try<GenericTLObject> responseTry1 = eventClient.send(eventInputName,
                Json.decodeValue(request1.encode(), GenericTLObject.class),
                GenericTLObject.class);

        assertTrue(responseTry1.isFailure());
        assertTrue(responseTry1.getCause() instanceof SchemaValidationException);
        assertTrue(Stream.of(
                "validation-failed",
                "message: is missing but it is required")
                .allMatch(responseTry1.getCause().getMessage()::contains));

        //test malformed request
        Try<String> responseTry2 = eventClient.send(eventInputName,
                "bad_string");

        assertTrue(responseTry2.isFailure());
        assertTrue(Stream.of("Unrecognized token 'bad_string'")
                .allMatch(responseTry2.getCause().getCause().getMessage()::contains));
    }

    @Test
    public void invokeProcessOnRegisteredHandlerWithImportSuccess() {
        String eventInputName = "qe:hello-request:v1";
        EventClient eventClient = setupForEventProcessingAndGetEventClient(eventInputName);

        //test successful request with all fields
        String message = "Hello from JS";
        JsonObject request1 = new JsonObject()
                .put("message", message);

        Try<GenericTLObject> responseTry = eventClient.send(eventInputName,
                Json.decodeValue(request1.encode(), GenericTLObject.class),
                GenericTLObject.class);

        assertTrue(responseTry.isSuccess());

        String expected = "Handler1 '" + message
                + "' \\d{1,3} Work Started \\w{3}, \\d{1,2} \\w{3} \\d{4} \\d{1,2}:\\d{2}:\\d{2} GMT";
        assertThat(responseTry.get().get("message").toString(), matchesPattern(expected));
    }

    @Test
    @Ignore //ignoring until the response schema is enabled
    public void invokeProcessOnRegisteredHandlerFailedResponse() {
        String eventInputName = "qe:hello-request2:v1";
        EventClient eventClient = setupForEventProcessingAndGetEventClient(eventInputName);

        //test missing required field message
        JsonObject request1 = new JsonObject()
                .put("message", "giveMeBadResult");

        Try<String> responseTry1 = eventClient.send(eventInputName, request1.encode());
        assertTrue(responseTry1.isFailure());
        assertTrue(responseTry1.getCause() instanceof SchemaValidationException);
        assertTrue(Stream.of(
                "Bad response",
                "validation-failed",
                "message: is missing but it is required")
                .allMatch(responseTry1.getCause().getMessage()::contains));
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
        PowerMockito.when(tldbDelegator.insertOne(anyString(), any(TLDBDelegator.WriteContextPack.class))).thenReturn(Single.just(writeResult));

        // Create DnpApplicationVerticleDelegateRx with startup context
        var delegateRx = new DnpApplicationVerticleDelegateRx(parentVerticle);

        Try<Maybe<TLContext>> whiteboxCreateCtx =
                Try.of(() -> Whitebox.invokeMethod(delegateRx, "createStartupContext",
                        moduleContext, new com.tracelink.dnp.utils.parser.JsonObject()));

        assertThat(whiteboxCreateCtx.isSuccess(), is(true));
        whiteboxCreateCtx.get()
                .doOnSuccess(ctx -> Whitebox.setInternalState(delegateRx, "startupContext", ctx))
                .test()
                .assertNoErrors();

        Whitebox.setInternalState(parentVerticle,
                "internalDelegates",
                Arrays.asList(delegateRx, jsVerticleDelegate));

        // Setup for JS event processing
        String eventInputName = "demo:create-world:v1";
        EventClient eventClient = setupForEventProcessingAndGetEventClient(eventInputName);

        // Setup default CRUDQB event handlers
        Try<Completable> whiteboxTry = Try.of(() ->
                Whitebox.invokeMethod(parentVerticle, "registerDefaultEventHandlers"));
        assertTrue(whiteboxTry.isSuccess());
        whiteboxTry.get().test().assertNoErrors();

        JsonObject request = new JsonObject()
                .put("data", new GenericTLObject().with("message", "Hello from the unit test"));
        Try<String> responseTry = eventClient.send(eventInputName, request.encode());
        assertTrue(responseTry.isSuccess());

        JsonObject response = new JsonObject(responseTry.get());
        assertThat(response.getString("id"), is(id));
    }

    @Test
    public void invokeProcessOnRegisteredDeciderMessageHandlerSuccess() {
        MPFIntermediateMessage message = registerMessageHandlersAndCreateDeciderInputMessage("testName");
        jsVerticleDelegate.messageProcessors.stream()
                .filter(processor -> processor instanceof DnpDeciderProcessorJsV1)
                .findFirst()
                .orElseThrow()
                .processMessage(message)
                .doOnError(err -> fail(err.getMessage()))
                .test()
                .awaitDone(5, TimeUnit.SECONDS)
                .assertValue(CollectionUtils::isNotEmpty)
                .assertValue(list -> ((MessageInternal) list.get(0)).getPayload().contains("decider-payload"));
    }

    @Test
    public void invokeProcessOnRegisteredDeciderMessageHandlerError() {
        MPFIntermediateMessage message = registerMessageHandlersAndCreateDeciderInputMessage("giveMeBadResult");
        jsVerticleDelegate.messageProcessors.stream()
                .filter(processor -> processor instanceof DnpDeciderProcessorJsV1)
                .findFirst()
                .orElseThrow()
                .processMessage(message)
                .test()
                .awaitDone(5, TimeUnit.SECONDS)
                .assertError(MessageProcessException.class)
                .assertErrorMessage("Here is your bad result")
                .assertError(error -> ((MessageProcessException) error).getErrorType().equals(TLMessageErrorType.TRANSIENT_ERROR))
                .assertError(error -> ((MessageProcessException) error).getErrorCode() == 400);
    }

    private MPFIntermediateMessage registerMessageHandlersAndCreateDeciderInputMessage(String messagePayloadName) {
        registerMessageHandlersForTest();

        JsonSchemaManager jsonSchemaManager = PowerMockito.mock(JsonSchemaManager.class);
        PowerMockito.mockStatic(JsonSchemaManager.class);
        Mockito.when(JsonSchemaManager.getInstance(moduleContext)).thenReturn(jsonSchemaManager);
        Mockito.when(jsonSchemaManager.validateJson(any(), anyString(), anyString(), anyString(), any())).thenReturn(Completable.complete());

        MPFBaseUtil.MessagePayload messagePayload = new MPFBaseUtil.MessagePayload();
        messagePayload.setId("testId");
        messagePayload.setName(messagePayloadName);
        MessageInternal messageInternal = MPFBaseUtil.createMockDeciderMessageInternal(contextLogger,
                messagePayload);
        messageInternal.getMpfHeaderInternal().setPayloadSchemaName(MPFBaseUtil.PAYLOAD_SCHEMA_NAME);

        MPFContext mpfContext = MPFContextImpl.builder()
                .withInputMessageType(MPFBaseUtil.DECIDER_MESSAGE_TYPE)
                .build();
        return new MPFIntermediateMessage(messageInternal,
                Maybe.just(jsVerticleDelegate.startupContext),
                mpfContext);
    }

    @Test
    public void invokeProcessOnRegisteredActivityMessageHandlerSuccess() {
        MPFIntermediateMessage message = registerMessageHandlersAndCreateActivityInputMessage("testName");
        jsVerticleDelegate.messageProcessors.stream()
                .filter(processor -> processor instanceof DnpActivityProcessorJsV1)
                .findFirst()
                .orElseThrow()
                .processMessage(message)
                .doOnError(err -> fail(err.getMessage()))
                .test()
                .awaitDone(5, TimeUnit.SECONDS)
                .assertValue(CollectionUtils::isNotEmpty)
                .assertValue(list -> ((MessageInternal) list.get(0)).getPayload().contains("activity-payload"));
    }

    @Test
    public void invokeProcessOnRegisteredActivityMessageHandlerError() {
        MPFIntermediateMessage message = registerMessageHandlersAndCreateActivityInputMessage("giveMeBadResult");
        jsVerticleDelegate.messageProcessors.stream()
                .filter(processor -> processor instanceof DnpActivityProcessorJsV1)
                .findFirst()
                .orElseThrow()
                .processMessage(message)
                .test()
                .awaitDone(5, TimeUnit.SECONDS)
                .assertError(MessageProcessException.class)
                .assertErrorMessage("Here is your bad result")
                .assertError(error -> ((MessageProcessException) error).getErrorType().equals(TLMessageErrorType.TRANSIENT_ERROR))
                .assertError(error -> ((MessageProcessException) error).getErrorCode() == 400);
    }

    private MPFIntermediateMessage registerMessageHandlersAndCreateActivityInputMessage(String messagePayloadName) {
        registerMessageHandlersForTest();

        JsonSchemaManager jsonSchemaManager = PowerMockito.mock(JsonSchemaManager.class);
        PowerMockito.mockStatic(JsonSchemaManager.class);
        Mockito.when(JsonSchemaManager.getInstance(moduleContext)).thenReturn(jsonSchemaManager);
        Mockito.when(jsonSchemaManager.validateJson(any(), anyString(), anyString(), anyString(), any())).thenReturn(Completable.complete());

        MPFBaseUtil.MessagePayload messagePayload = new MPFBaseUtil.MessagePayload();
        messagePayload.setId("testId");
        messagePayload.setName(messagePayloadName);
        MessageInternal messageInternal = MPFBaseUtil.createMockActivityRequestMessageInternal(contextLogger,
                messagePayload);
        messageInternal.getMpfHeaderInternal().setPayloadSchemaName(MPFBaseUtil.PAYLOAD_SCHEMA_NAME);

        MPFContext mpfContext = MPFContextImpl.builder()
                .withInputMessageType(MPFBaseUtil.ACTIVITY_MESSAGE_TYPE)
                .build();
        return new MPFIntermediateMessage(messageInternal,
                Maybe.just(jsVerticleDelegate.startupContext),
                mpfContext);
    }

    @Test
    public void invokeProcessOnRegisteredNotificationMessageHandlerSuccess() {
        MPFIntermediateMessage message = registerMessageHandlersAndCreateNotificationInputMessage("testName");
        jsVerticleDelegate.messageProcessors.stream()
                .filter(processor -> processor instanceof DnpNotificationProcessorJsV1)
                .findFirst()
                .orElseThrow()
                .processMessage(message)
                .doOnError(err -> fail(err.getMessage()))
                .test()
                .awaitDone(5, TimeUnit.SECONDS)
                .assertValue(CollectionUtils::isNotEmpty)
                .assertValue(list -> ((MessageInternal) list.get(0)).getPayload().contains("notification-payload"));
    }

    @Test
    public void invokeProcessOnRegisteredNotificationMessageHandlerError() {
        MPFIntermediateMessage message = registerMessageHandlersAndCreateNotificationInputMessage("giveMeBadResult");
        jsVerticleDelegate.messageProcessors.stream()
                .filter(processor -> processor instanceof DnpNotificationProcessorJsV1)
                .findFirst()
                .orElseThrow()
                .processMessage(message)
                .doOnError(Throwable::printStackTrace)
                .test()
                .awaitDone(5, TimeUnit.SECONDS)
                .assertError(MessageProcessException.class)
                .assertErrorMessage("Here is your bad result")
                .assertError(error -> ((MessageProcessException) error).getErrorType().equals(TLMessageErrorType.TRANSIENT_ERROR))
                .assertError(error -> ((MessageProcessException) error).getErrorCode() == 400);
    }

    private MPFIntermediateMessage registerMessageHandlersAndCreateNotificationInputMessage(String messagePayloadName) {
        registerMessageHandlersForTest();

        JsonSchemaManager jsonSchemaManager = PowerMockito.mock(JsonSchemaManager.class);
        PowerMockito.mockStatic(JsonSchemaManager.class);
        Mockito.when(JsonSchemaManager.getInstance(moduleContext)).thenReturn(jsonSchemaManager);
        Mockito.when(jsonSchemaManager.validateJson(any(), anyString(), anyString(), anyString(), any())).thenReturn(Completable.complete());

        MPFBaseUtil.MessagePayload messagePayload = new MPFBaseUtil.MessagePayload();
        messagePayload.setId("testId");
        messagePayload.setName(messagePayloadName);
        MessageInternal messageInternal = MPFBaseUtil.createMockFactMessageInternal(contextLogger, messagePayload);
        messageInternal.getMpfHeaderInternal().setPayloadSchemaName(MPFBaseUtil.PAYLOAD_SCHEMA_NAME);

        MPFContext mpfContext = MPFContextImpl.builder()
                .withInputMessageType(MPFBaseUtil.FACT_MESSAGE_TYPE)
                .build();
        return new MPFIntermediateMessage(messageInternal,
                Maybe.just(jsVerticleDelegate.startupContext),
                mpfContext);
    }

    private void registerMessageHandlersForTest() {
        mockStatic(PojoSchemaUtils.class);
        when(PojoSchemaUtils.getFullClassName(MPFBaseUtil.PAYLOAD_SCHEMA_NAME)).thenReturn(MPFBaseUtil.MessagePayload.class.getName());

        AnnotationProcessor annotationProcessor = new AnnotationProcessor(this.getClass().getClassLoader(), moduleContext);
        annotationProcessor.setDeployedAt(moduleContext.getDeployedAt());

        TLAppScanner appScanner = new TLAppScanner(coreVertx, moduleContext, annotationProcessor, getBasePackage(), contextLogger);

        appScanner.performScan()
                .map(result -> result.withEventHandlers(Lists.newArrayList()))
                .flatMapCompletable(results -> jsVerticleDelegate.registerHandlersAndAppModules(moduleContext, results))
                .test()
                .awaitDone(5, TimeUnit.SECONDS)
                .assertNoErrors();
    }

    private EventClient setupForEventProcessingAndGetEventClient(String eventInputName) {
        AnnotationProcessor annotationProcessor = new AnnotationProcessor(this.getClass().getClassLoader(), moduleContext);
        annotationProcessor.setDeployedAt(moduleContext.getDeployedAt());

        TLAppScanner appScanner =
                new TLAppScanner(coreVertx, moduleContext, annotationProcessor, getBasePackage(), contextLogger);

        appScanner.performScan()
                .flatMapCompletable(results ->
                        jsVerticleDelegate.loadSchemasToCacheRepo(moduleContext, Lists.newArrayList())
                                .andThen(jsVerticleDelegate.registerHandlersAndAppModules(moduleContext, results)))
                .test()
                .awaitDone(25, TimeUnit.SECONDS);

        PowerMockito.mockStatic(ApplicationHealthCheck.class);
        PowerMockito.when(ApplicationHealthCheck.isHealthy(anyInt())).thenReturn(true);

        PrefixLookupManagerVertex prefixLookupManager = PowerMockito.mock(PrefixLookupManagerVertex.class);
        PowerMockito.when(prefixLookupManager.resolveTlRegionPrefixViaRedis(any(), any()))
                .thenReturn(Single.error(new NotFoundException("Route for different region not found.")));
        PowerMockito.when(prefixLookupManager.resolvePrefix(any(), any()))
                .thenAnswer(inv -> {
                    HeadersInternalRequestHeaderV2 hdr = inv.getArgument(0);
                    return Single.just(Pair.of(hdr, moduleContext.getPrefix()));
                });

        DnpContextBuilder contextBuilder = DnpContextBuilder.ofType(DnpContextBuilder.BuilderType.JS)
                .withModuleContext(moduleContext)
                .withHeader(createRequestHeader(eventInputName))
                .withLogger(contextLogger)
                .withConfig(defaultConfig)
                .withVertx(jsVerticleDelegate.getVertex())
                .withJsContextPoolSupplier(ContextPoolHelper::getGraalContextPoolForHandler)
                .withPrefixLookupManager(prefixLookupManager)
                .withPolicyVerifier(PowerMockito.mock(PolicyVerifier.class));

        return EventClientImplTest.createClient(contextBuilder);
    }

    private ModuleContext createModuleContext() {
        return ModuleContext.builder()
                .withModuleType("javascript")
                .withApplicationId(uuid())
                .withDeployedAt(JsUtils.getJarResourceFullPath("js/module-qe"))
                .withDeploymentName("testDep")
                .withProvider(GlobalConstants.PROMETHEUS_OWNER_ID)
                .withModuleName(moduleName)
                .withBuildName("testBuild")
                .withAppName(appName)
                .withConfigMap(defaultConfig.getMap())
                .withModuleClassLoader(this.getClass().getClassLoader())
                .build();
    }

    private String getBasePackage() {
        return getClass().getPackageName();
    }
}
