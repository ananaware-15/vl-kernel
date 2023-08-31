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
import com.tracelink.dnp.pojos.headers.internalrequestheaderv2.HeadersInternalRequestHeaderV2;
import com.tracelink.dnp.pojos.resourcemanager.resourcev1.Data;
import com.tracelink.dnp.pojos.resourcemanager.resourcev1.LocalizedValueTypeDefinition;
import com.tracelink.dnp.routemanager.prefixlookup.PrefixLookupManager;
import com.tracelink.dnp.sdk.authzclient.TestVaultKeyLoaderProvider;
import com.tracelink.dnp.sdk.authzclient.opa.PolicyVerifier;
import com.tracelink.dnp.sdk.circuitbreaker.TLCircuitBreaker;
import com.tracelink.dnp.sdk.circuitbreaker.registry.ModuleCircuitBreakerRegistry;
import com.tracelink.dnp.sdk.config.MPFConfigRetriever;
import com.tracelink.dnp.sdk.context.DnpContextBuilder;
import com.tracelink.dnp.sdk.context.SchemasRepo;
import com.tracelink.dnp.sdk.context.solution.SolutionIdCache;
import com.tracelink.dnp.sdk.context.worldview.TLDBDelegator;
import com.tracelink.dnp.sdk.context.worldview.common.AwsHub;
import com.tracelink.dnp.sdk.events.impl.IntermediateRequest;
import com.tracelink.dnp.sdk.exceptions.HandlerException;
import com.tracelink.dnp.sdk.handlers.events.DnpEventProcessor;
import com.tracelink.dnp.sdk.handlers.events.ProcessorTestBase;
import com.tracelink.dnp.sdk.handlers.events.ProcessorTestHelper.TLEventHandlerGood;
import com.tracelink.dnp.sdk.handlers.events.rx.DnpEventProcessorRx;
import com.tracelink.dnp.sdk.models.HelloRequest;
import com.tracelink.dnp.sdk.mpf.produce.ProducerRegistry;
import com.tracelink.dnp.sdk.redis.RedisClientHolder;
import com.tracelink.dnp.sdk.utils.ConfigUtilsForTest;
import com.tracelink.dnp.sdk.utils.ContextPoolHelper;
import com.tracelink.dnp.sdk.utils.EventUtils;
import com.tracelink.dnp.sdk.utils.ModuleCollection;
import com.tracelink.dnp.utils.functional.Try;
import com.tracelink.dnp.utils.parser.JsonObject;
import io.github.resilience4j.circuitbreaker.CircuitBreaker;
import io.reactivex.Maybe;
import io.reactivex.Single;
import io.reactivex.schedulers.Schedulers;
import io.vertx.core.eventbus.DeliveryOptions;
import io.vertx.core.json.Json;
import io.vertx.reactivex.core.Vertx;
import io.vertx.reactivex.core.eventbus.Message;
import io.vertx.reactivex.core.eventbus.MessageConsumer;
import org.apache.commons.lang3.StringUtils;
import org.apache.commons.lang3.tuple.Pair;
import org.hamcrest.junit.MatcherAssert;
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

import java.util.List;
import java.util.Map;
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
import static org.junit.Assert.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyList;
import static org.mockito.ArgumentMatchers.anyString;

@SuppressWarnings({"rawtypes"})
@RunWith(PowerMockRunner.class)
@PowerMockRunnerDelegate(BlockJUnit4ClassRunner.class)
@PrepareForTest({TLDBDelegator.class, SolutionIdCache.class, AwsHub.class, RedisClientHolder.class, Schedulers.class,
        EventUtils.class})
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
    public void beforeEach() throws Exception {
        super.beforeEach();

        AwsHub mockAwsHub = Mockito.mock(AwsHub.class);
        PowerMockito.mockStatic(AwsHub.class);
        PowerMockito.when(AwsHub.getInstance(any(),any(),any())).thenReturn(mockAwsHub);

        Whitebox.setInternalState(MPFConfigRetriever.getInstance(), "initialized", true);
        Whitebox.setInternalState(ProducerRegistry.getInstance(), "initialized", true);
        mockTLDBClientRxInit();
        mockFeatureToggleClient();
    }

    @Test(timeout = TIMEOUT)
    public void testTranslateSuccessV2() {
        PowerMockito.mockStatic(RedisClientHolder.class);
        PowerMockito.when(RedisClientHolder.getInstance(vertx))
                .thenReturn(redisClient);
        String SOLUTION_KEY_FORMAT = "i18n.solution.%s.i18n";
        String APP_KEY_FORMAT = "i18n.app.%s.%s.i18n";
        String k2 = String.format(APP_KEY_FORMAT, "foo" , "currency");
        String k1 = String.format(SOLUTION_KEY_FORMAT, "incident.welcomeMessage");
        String v1 = "hello apt";
        String v2 = "bye apt";

        com.tracelink.dnp.pojos.resourcemanager.resourcev2
                .LocalizedValueTypeDefinition localizedValueTypeDefinitionv1 = new com.tracelink.dnp.pojos.resourcemanager.resourcev2
                .LocalizedValueTypeDefinition()
                .withRequestIdentifier("")
                .withValue(v1)
                .withLanguage("en-US");

        com.tracelink.dnp.pojos.resourcemanager.resourcev2
                .LocalizedValueTypeDefinition localizedValueTypeDefinitionv2 = new com.tracelink.dnp.pojos
                .resourcemanager.resourcev2
                .LocalizedValueTypeDefinition()
                .withRequestIdentifier("")
                .withValue("Hallo apt")
                .withLanguage("de");

        com.tracelink.dnp.pojos.resourcemanager.resourcev2
                .LocalizedValueTypeDefinition localizedValueTypeDefinitionv3 = new com.tracelink.dnp.pojos
                .resourcemanager.resourcev2
                .LocalizedValueTypeDefinition()
                .withRequestIdentifier("")
                .withValue(v2)
                .withLanguage("en-US");

        com.tracelink.dnp.pojos.resourcemanager.resourcev2
                .LocalizedValueTypeDefinition localizedValueTypeDefinitionv4 = new com.tracelink.dnp
                .pojos.resourcemanager.resourcev2
                .LocalizedValueTypeDefinition()
                .withRequestIdentifier("")
                .withValue("Tschüss apt")
                .withLanguage("de");

        List<com.tracelink.dnp.pojos.resourcemanager.resourcev2
                .LocalizedValueTypeDefinition> localizedValueTypeDefinitionsv1 = List.of(localizedValueTypeDefinitionv1,
                localizedValueTypeDefinitionv2);


        List<com.tracelink.dnp.pojos.resourcemanager.resourcev2
                .LocalizedValueTypeDefinition> localizedValueTypeDefinitionsv2 = List.of(localizedValueTypeDefinitionv3,
                localizedValueTypeDefinitionv4);
        com.tracelink.dnp.pojos.resourcemanager.resourcev2
                .Data data1 = new com.tracelink.dnp.pojos.resourcemanager.resourcev2
                .Data().withLocalizedValues(localizedValueTypeDefinitionsv1);
        com.tracelink.dnp.pojos.resourcemanager.resourcev2
                .Data data2 = new com.tracelink.dnp.pojos.resourcemanager.resourcev2
                .Data().withLocalizedValues(localizedValueTypeDefinitionsv2);
        Single<Map<String, String>> allKeysAndValues =
                Single.fromCallable(() -> Map.of("incident.welcomeMessage", Json.encode(data1),
                        "currency", Json.encode(data2)));
        Mockito.doReturn(allKeysAndValues)
                .when(redisClient).rxGetMultiHashFieldValue(anyString(), anyList());
        String eventName = "foo:bar:v1";
        String configJson = ConfigUtilsForTest.getConfigJsonWithBusinessContext(eventName);
        JsonObject configObj = JsonObject.fromJson(configJson).orElseThrow(RuntimeException::new);

        DnpEventProcessorRx processor = buildProcessor(new TLEventHandlerRxGood(), configObj);
        assertThat(processor, is(not(nullValue())));

        HeadersInternalRequestHeaderV2 header = buildHeader(eventName, true);
        header.setLocalizationCode("en");
        DnpContextRx context = DnpContextBuilder.forProcessor(processor)
                .withHeader(header)
                .withConfig(configObj)
                .withLogger(contextLogger)
                .withModuleContext(moduleContext)
                .withVertx(vertx)
                .withMemcachedClientDelegateMap(memcachedClientDelegateMap)
                .withJsContextPoolSupplier(ContextPoolHelper::getGraalContextPoolForHandler)
                .withPrefixLookupManager(PowerMockito.mock(PrefixLookupManager.class))
                .withPolicyVerifier(PowerMockito.mock(PolicyVerifier.class))
                .withVaultKeyLoader(TestVaultKeyLoaderProvider.DEFAULT_KEY_LOADER)
                .buildRx()
                .map(DnpContextRx.class::cast)
                .blockingGet();

        Message<String> event = buildMockEvent(eventName, StringUtils.joinWith(" ",k1, k2));

        DnpIntermediateRequest<String> request = Try.of(() -> Json
                .encode(new HelloRequest(StringUtils.joinWith(" ", k1, k2))))
                .map(payload -> DnpIntermediateRequest.<String>builder()
                        .withEvent(event)
                        .withHandlerContext(context)
                        .withHeaders(header)
                        .withPayload(payload)
                        .build()
                ).orElseThrow(RuntimeException::new);

        // Test response
        Try<Single<Pair<DeliveryOptions, DnpIntermediateRequest<String>>>> whiteBoxResult =
                Try.of(() -> Whitebox.invokeMethod(processor, "createAndValidateResponse",
                        request, header.getEventName()));

        assertThat(whiteBoxResult.isSuccess(), is(true));
        var result = whiteBoxResult.get();
        assertThat(result, is(not(nullValue())));

        // Check response
        Pair<DeliveryOptions, DnpIntermediateRequest<String>> helloResponse = result.blockingGet();
        MatcherAssert.assertThat(helloResponse, is(not(nullValue())));
        MatcherAssert.assertThat(helloResponse.getRight().payload(), is(not(nullValue())));
        HelloRequest resp = Json.decodeValue(helloResponse.getRight().payload(), HelloRequest.class);
        resp = Json.decodeValue(resp.getMessage(), HelloRequest.class);
        MatcherAssert.assertThat(resp.getMessage(), is(StringUtils.joinWith(" ", v1, v2)));
    }

    @Test(timeout = TIMEOUT)
    public void testTranslateSuccess() {
        PowerMockito.mockStatic(RedisClientHolder.class);
        PowerMockito.when(RedisClientHolder.getInstance(vertx))
                .thenReturn(redisClient);
        String SOLUTION_KEY_FORMAT = "i18n.solution.%s.i18n";
        String APP_KEY_FORMAT = "i18n.app.%s.%s.i18n";
        String k2 = String.format(APP_KEY_FORMAT, "foo" , "currency");
        String k1 = String.format(SOLUTION_KEY_FORMAT, "incident.welcomeMessage");
        String v1 = "hello apt";
        String v2 = "bye apt";

        LocalizedValueTypeDefinition localizedValueTypeDefinitionv1 = new LocalizedValueTypeDefinition()
                .withRequestIdentifier("")
                .withIsDefault(true)
                .withValue(v1)
                .withLanguage("en-US")
                .withIsRef(false);

        LocalizedValueTypeDefinition localizedValueTypeDefinitionv2 = new LocalizedValueTypeDefinition()
                .withRequestIdentifier("")
                .withIsDefault(true)
                .withValue("Hallo apt")
                .withLanguage("de")
                .withIsRef(false);

        LocalizedValueTypeDefinition localizedValueTypeDefinitionv3 = new LocalizedValueTypeDefinition()
                .withRequestIdentifier("")
                .withIsDefault(true)
                .withValue(v2)
                .withLanguage("en-US")
                .withIsRef(false);

        LocalizedValueTypeDefinition localizedValueTypeDefinitionv4 = new LocalizedValueTypeDefinition()
                .withRequestIdentifier("")
                .withIsDefault(true)
                .withValue("Tschüss apt")
                .withLanguage("de")
                .withIsRef(false);
        List<LocalizedValueTypeDefinition> localizedValueTypeDefinitionsv1 = List.of(localizedValueTypeDefinitionv1,
                localizedValueTypeDefinitionv2);


        List<LocalizedValueTypeDefinition> localizedValueTypeDefinitionsv2 = List.of(localizedValueTypeDefinitionv3,
                localizedValueTypeDefinitionv4);
        Data data1 = new Data().withLocalizedValues(localizedValueTypeDefinitionsv1);
        Data data2 = new Data().withLocalizedValues(localizedValueTypeDefinitionsv2);
        Single<Map<String, String>> allKeysAndValues =
                Single.fromCallable(() -> Map.of("incident.welcomeMessage", Json.encode(data1),
                        "currency", Json.encode(data2)));
        Mockito.doReturn(allKeysAndValues)
                .when(redisClient).rxGetMultiHashFieldValue(anyString(), anyList());
        String eventName = "foo:bar:v1";
        String configJson = ConfigUtilsForTest.getConfigJsonWithBusinessContext(eventName);
        JsonObject configObj = JsonObject.fromJson(configJson).orElseThrow(RuntimeException::new);

        DnpEventProcessorRx processor = buildProcessor(new TLEventHandlerRxGood(), configObj);
        assertThat(processor, is(not(nullValue())));

        HeadersInternalRequestHeaderV2 header = buildHeader(eventName, true);
        header.setLocalizationCode("en");
        DnpContextRx context = DnpContextBuilder.forProcessor(processor)
                .withHeader(header)
                .withConfig(configObj)
                .withLogger(contextLogger)
                .withModuleContext(moduleContext)
                .withVertx(vertx)
                .withMemcachedClientDelegateMap(memcachedClientDelegateMap)
                .withJsContextPoolSupplier(ContextPoolHelper::getGraalContextPoolForHandler)
                .withPrefixLookupManager(PowerMockito.mock(PrefixLookupManager.class))
                .withPolicyVerifier(PowerMockito.mock(PolicyVerifier.class))
                .withVaultKeyLoader(TestVaultKeyLoaderProvider.DEFAULT_KEY_LOADER)
                .buildRx()
                .map(DnpContextRx.class::cast)
                .blockingGet();

        Message<String> event = buildMockEvent(eventName, StringUtils.joinWith(" ",k1, k2));

        DnpIntermediateRequest<String> request = Try.of(() -> Json
                .encode(new HelloRequest(StringUtils.joinWith(" ", k1, k2))))
                .map(payload -> DnpIntermediateRequest.<String>builder()
                        .withEvent(event)
                        .withHandlerContext(context)
                        .withHeaders(header)
                        .withPayload(payload)
                        .build()
                ).orElseThrow(RuntimeException::new);

        // Test response
        Try<Single<Pair<DeliveryOptions, DnpIntermediateRequest<String>>>> whiteBoxResult =
                Try.of(() -> Whitebox.invokeMethod(processor, "createAndValidateResponse",
                        request, header.getEventName()));

        assertThat(whiteBoxResult.isSuccess(), is(true));
        var result = whiteBoxResult.get();
        assertThat(result, is(not(nullValue())));

        // Check response
        Pair<DeliveryOptions, DnpIntermediateRequest<String>> helloResponse = result.blockingGet();
        MatcherAssert.assertThat(helloResponse, is(not(nullValue())));
        MatcherAssert.assertThat(helloResponse.getRight().payload(), is(not(nullValue())));
        HelloRequest resp = Json.decodeValue(helloResponse.getRight().payload(), HelloRequest.class);
        resp = Json.decodeValue(resp.getMessage(), HelloRequest.class);
        MatcherAssert.assertThat(resp.getMessage(), is(StringUtils.joinWith(" ", v1, v2)));
    }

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

    @Test
    public void testCircuitBreakerUnregisterRegister() {
        JsonObject config = new JsonObject();

        DnpEventProcessorRx processor = buildProcessor(new TLEventHandlerRxGood(), config);
        assertThat(processor, is(not(nullValue())));
        processor.baseRegister(false).test().assertNoErrors();

        Try<MessageConsumer> messageConsumerTry =
                Try.of(() -> Whitebox.getInternalState(processor, MessageConsumer.class, DnpBaseEventProcessor.class));
        assertThat(messageConsumerTry.isSuccess(), is(true));

        // Message consumer should be registered
        MessageConsumer messageConsumer = messageConsumerTry.get();
        assertThat(messageConsumer.isRegistered(), is(true));

        // Cause circuit breaker transition to OPEN
        String topic = "foo:bar:v1";
        ModuleCircuitBreakerRegistry registry =
                ModuleCollection.getItem(moduleContext, ModuleCircuitBreakerRegistry.class);

        TLCircuitBreaker breaker = registry.getCircuitBreaker(topic);
        Try<CircuitBreaker> circuitBreakerTry =
                Try.of(() -> Whitebox.getInternalState(breaker, CircuitBreaker.class, TLCircuitBreaker.class));
        assertThat(circuitBreakerTry.isSuccess(), is(true));

        verticleMessengerCountDown.reset(2);
        CircuitBreaker circuitBreaker = circuitBreakerTry.get();
        circuitBreaker.transitionToOpenState();
        assertTrue(verticleMessengerCountDown.await());
        assertThat(messageConsumer.isRegistered(), is(false));

        // Simulate transition to HALF_OPEN
        verticleMessengerCountDown.reset(2);
        circuitBreaker.transitionToHalfOpenState();
        assertTrue(verticleMessengerCountDown.await());

        messageConsumer = Whitebox.getInternalState(processor, MessageConsumer.class, DnpBaseEventProcessor.class);
        assertThat(messageConsumer.isRegistered(), is(true));
    }
}