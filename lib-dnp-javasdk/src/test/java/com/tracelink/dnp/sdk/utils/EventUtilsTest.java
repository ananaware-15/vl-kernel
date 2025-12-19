package com.tracelink.dnp.sdk.utils;

import com.github.jknack.handlebars.internal.text.StringEscapeUtils;
import com.tracelink.dnp.adminutils.solutionid.SolutionIdUtils;
import com.tracelink.dnp.api.context.translate.TranslateClient;
import com.tracelink.dnp.pojos.headers.HeaderContextV2;
import com.tracelink.dnp.pojos.headers.externalrequestheaderv1.HeadersExternalRequestHeaderV1;
import com.tracelink.dnp.pojos.headers.externalresponseheaderv1.HeadersExternalResponseHeaderV1;
import com.tracelink.dnp.pojos.headers.internalrequestheaderv2.HeadersInternalRequestHeaderV2;
import com.tracelink.dnp.pojos.headers.internalresponseheaderv2.HeadersInternalResponseHeaderV2;
import com.tracelink.dnp.pojos.resourcemanager.resourcev1.Data;
import com.tracelink.dnp.pojos.resourcemanager.resourcev1.LocalizedValueTypeDefinition;
import com.tracelink.dnp.sdk.context.JavaTestBase;
import com.tracelink.dnp.sdk.context.SchemasRepo;
import com.tracelink.dnp.sdk.context.solution.SolutionIdCache;
import com.tracelink.dnp.sdk.context.translate.TranslateClientImpl;
import com.tracelink.dnp.sdk.models.GenericTLObject;
import com.tracelink.dnp.sdk.redis.RedisClientHolder;
import io.reactivex.Single;
import io.vertx.core.json.Json;
import io.vertx.reactivex.core.MultiMap;
import io.vertx.reactivex.core.eventbus.Message;
import org.junit.Before;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.junit.runners.BlockJUnit4ClassRunner;
import org.powermock.api.mockito.PowerMockito;
import org.powermock.core.classloader.annotations.PowerMockIgnore;
import org.powermock.core.classloader.annotations.PrepareForTest;
import org.powermock.modules.junit4.PowerMockRunner;
import org.powermock.modules.junit4.PowerMockRunnerDelegate;
import org.powermock.reflect.Whitebox;

import java.util.Date;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.concurrent.TimeUnit;

import static com.tracelink.dnp.utils.DnpUtils.uuid;
import static org.hamcrest.MatcherAssert.assertThat;
import static org.hamcrest.Matchers.containsString;
import static org.hamcrest.Matchers.emptyOrNullString;
import static org.hamcrest.Matchers.is;
import static org.hamcrest.Matchers.not;
import static org.hamcrest.Matchers.nullValue;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertNotNull;
import static org.junit.Assert.assertTrue;
import static org.mockito.ArgumentMatchers.anyList;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.doReturn;

@SuppressWarnings("unchecked")
@RunWith(PowerMockRunner.class)
@PowerMockRunnerDelegate(BlockJUnit4ClassRunner.class)
@PowerMockIgnore({"com.sun.org.apache.xerces.*", "javax.xml.*", "org.xml.*", "javax.management.*"})
@PrepareForTest({RedisClientHolder.class, EventUtils.class, SolutionIdCache.class, SolutionIdUtils.class})
public class EventUtilsTest extends JavaTestBase {
    private static final String DATASPACE = "default";
    private static final Boolean ignoreSolutionIdLookupException = true;

    @Before
    public void beforeEach() throws Exception {
        super.beforeEach();

        PowerMockito.mockStatic(RedisClientHolder.class);
        PowerMockito.when(RedisClientHolder.getInstance(vertx))
                .thenReturn(redisClient);
        TranslateClient translateClient = new TranslateClientImpl(dnpContextBuilder, "xyz",
                DATASPACE, ignoreSolutionIdLookupException, dnpContext.transport().events(), "en_US", "en-US");
        Whitebox.setInternalState(translateClient, "redisClient", redisClient);
        Whitebox.setInternalState(dnpContext, "translateClient", translateClient);
    }

    @Test
    public void testCreateHeaderV2() {
        String appName = "environment-manager";
        String ownerId = uuid();
        String eventName = "environment-manager:modify-deploymentInformation:v1";
        String dataSpace = "default";
        String apiTokenKey = uuid();
        String apiTokenSecret = uuid();
        String baseObjectType = "deployment-information";
        String businessObject = "deployment-information";
        String businessObjectTypeId = uuid();
        String contextualOwner = uuid();
        String correlationId = uuid();
        boolean enableTracing = true;
        boolean isMock = false;
        String licensePlate = "x7D9Yq-0z73nm";
        String localizationCode = "en-us";
        String operationType = "modify";
        String partnerNetworkNodeId = uuid();
        String processNetworkId = uuid();
        String serviceId = uuid();

        HeaderContextV2 initialHeaderCtx = new HeaderContextV2().withAppName(appName).withOwnerId(ownerId);

        HeadersInternalRequestHeaderV2 initialHeader = new HeadersInternalRequestHeaderV2()
                .withContext(initialHeaderCtx)
                .withEventName(eventName)
                .withDataspace(dataSpace)
                .withApiTokenKey(apiTokenKey)
                .withApiTokenSecret(apiTokenSecret)
                .withBaseObjectType(baseObjectType)
                .withBusinessObject(businessObject)
                .withBusinessObjectTypeId(businessObjectTypeId)
                .withContextualOwner(contextualOwner)
                .withCorrelationId(correlationId)
                .withEnableTracing(enableTracing)
                .withIsMock(isMock)
                .withLicensePlate(licensePlate)
                .withLocalizationCode(localizationCode)
                .withOperationType(operationType)
                .withPartnerNetworkNodeId(partnerNetworkNodeId)
                .withProcessNetworkId(processNetworkId)
                .withServiceId(serviceId);

        EventUtils eventUtils = new EventUtils(dnpContextBuilder);
        HeadersInternalRequestHeaderV2 convertedHeader = eventUtils.createHeaderV2(initialHeader);

        assertThat(convertedHeader.getEventName(), is(eventName));
        assertThat(convertedHeader.getDataspace(), is(dataSpace));
        assertThat(convertedHeader.getApiTokenKey(), is(apiTokenKey));
        assertThat(convertedHeader.getApiTokenSecret(), is(apiTokenSecret));
        assertThat(convertedHeader.getBaseObjectType(), is(baseObjectType));
        assertThat(convertedHeader.getBusinessObject(), is(businessObject));
        assertThat(convertedHeader.getBusinessObjectTypeId(), is(businessObjectTypeId));
        assertThat(convertedHeader.getContextualOwner(), is(contextualOwner));
        assertThat(convertedHeader.getCorrelationId(), is(correlationId));
        assertThat(convertedHeader.getEnableTracing(), is(enableTracing));
        assertThat(convertedHeader.getIsMock(), is(isMock));
        assertThat(convertedHeader.getLicensePlate(), is(licensePlate));
        assertThat(convertedHeader.getLocalizationCode(), is(localizationCode));
        assertThat(convertedHeader.getOperationType(), is(operationType));
        assertThat(convertedHeader.getPartnerNetworkNodeId(), is(partnerNetworkNodeId));
        assertThat(convertedHeader.getProcessNetworkId(), is(processNetworkId));
        assertThat(convertedHeader.getServiceId(), is(serviceId));
    }

    @Test
    public void testConvertHeadersInternalToExternalV1SuccessEmptyErr() {
        EventUtils eventUtils = new EventUtils(dnpContextBuilder);

        HeadersInternalResponseHeaderV2 internalHeader = new HeadersInternalResponseHeaderV2()
                .withIsErr(true)
                .withEventName("Random")
                .withErrCode("");
        String code = "";
        HeadersExternalResponseHeaderV1 extHeader = eventUtils.convertHeadersInternalToExternalV1(internalHeader, code);
        assertThat(extHeader.getErrCode(), is("200_OK"));
    }

    @Test
    public void testConvertHeadersInternalToExternalV1SuccessNullErr() {
        EventUtils eventUtils = new EventUtils(dnpContextBuilder);

        HeadersInternalResponseHeaderV2 internalHeader = new HeadersInternalResponseHeaderV2()
                .withIsErr(true)
                .withEventName("Random")
                .withErrCode(null);
        String code = "";
        HeadersExternalResponseHeaderV1 extHeader = eventUtils.convertHeadersInternalToExternalV1(internalHeader, code);
        assertThat(extHeader.getErrCode(), is("200_OK"));
    }

    @Test
    public void testConvertHeaderExternalToInternalV1() {
        HeadersExternalRequestHeaderV1 externalHeader = new HeadersExternalRequestHeaderV1()
                .withAppName("MyApp")
                .withCorrelationId(uuid())
                .withDataspace("MyDataspace")
                .withEventName("app:event:v1")
                .withIsMock(false)
                .withOwnerId(uuid());

        EventUtils eventUtils = new EventUtils(dnpContextBuilder);
        HeadersInternalRequestHeaderV2 internalHeader =
                eventUtils.convertHeaderExternalToInternalV1(
                        externalHeader,
                        "en-US",
                        "XXYY",
                        "MyAuthToken",
                        "");

        assertThat(internalHeader, is(not(nullValue())));
        assertThat(internalHeader.getEventName(), is(externalHeader.getEventName()));
        assertThat(internalHeader.getDataspace(), is(externalHeader.getDataspace()));
        assertThat(internalHeader.getLicensePlate(), is("XXYY"));
        assertThat(internalHeader.getLocalizationCode(), is("en-US"));
        assertThat(internalHeader.getFromMethod(), is("local:MyApp:app:event:v1"));
        assertThat(internalHeader.getIsMock(), is(false));

        HeaderContextV2 context = internalHeader.getContext();
        assertThat(context, is(not(nullValue())));
        assertThat(context.getAuthzToken(), is("MyAuthToken"));
        assertThat(context.getEventId(), is(not(emptyOrNullString())));
        assertThat(context.getOwnerId(), is(externalHeader.getOwnerId()));
        assertThat(context.getAppName(), is(externalHeader.getAppName()));
        assertThat(context.getPublisher(), is(not(emptyOrNullString())));
    }

    @Test
    public void testParseFromMethod() {
        String fromMethod = "local:MyApp:app:event:v1";
        EventUtils.FromMethodInfo fromMethodInfo = EventUtils.parseFromMethod(fromMethod);
        assertThat(fromMethodInfo, is(not(nullValue())));
        assertThat(fromMethodInfo.getEnvironment(), is("local"));
        assertThat(fromMethodInfo.getAppName(), is("MyApp"));
        assertThat(fromMethodInfo.getEventName(), is("app:event:v1"));
    }

    @Test
    public void testGetHeadersFromEBSuccess() {
        EventUtils eventUtils = new EventUtils(dnpContextBuilder);

        // Create dummy header
        HeadersInternalRequestHeaderV2 header = new HeadersInternalRequestHeaderV2();
        HeaderContextV2 contextV1 = new HeaderContextV2();

        String eventId = uuid();
        contextV1.withAuthzToken("Authz")
                .withEventId(eventId)
                .withOwnerId(uuid())
                .withPublisher(uuid())
                .withTimestamp(new Date().getTime());

        String topic = "demo:hello-request:v1";
        header.withEventName(topic)
                .withLicensePlate("XXYY")
                .withContext(contextV1);

        String headerStr = Json.encode(header);
        MultiMap headerMap = MultiMap.caseInsensitiveMultiMap();
        headerMap.add("headerJson", headerStr);

        Message<String> event = PowerMockito.mock(Message.class);
        PowerMockito.when(event.headers()).thenReturn(headerMap);

        var resultMaybe = eventUtils.getHeadersFromEB(event);

        var result = resultMaybe
                .doOnSuccess(item -> assertTrue(Objects.nonNull(item)))
                .blockingGet();

        assertThat(result.getEventName(), is(topic));
        assertThat(result.getContext().getEventId(), is(eventId));
    }

    @Test
    public void testTranslatePayloadSuccess() {
        EventUtils eventUtils = new EventUtils(dnpContextBuilder);
        String v1 = "resourceValueForEn1";
        String v2 = "resourceValueForEn2";
        initResourceKeys(v1,v2);
        String payload = "\"payload\": {\n" +
                "\t\t\"translatedResult\": [\n" +
                "\t\t\t\"i18n.solution.incident.welcomeMessage.i18n\",\n" +
                "\t\t\t\"i18n.solution.incident.farewellMessage.i18n\"\n" +
                "\t\t]\n" +
                "\t}";

        String expectedResponse = "\"payload\": {\n" +
                "\t\t\"translatedResult\": [\n" +
                "\t\t\t\"resourceValueForEn1\",\n" +
                "\t\t\t\"resourceValueForEn2\"\n" +
                "\t\t]\n" +
                "\t}";
        String resultMaybe = eventUtils.translatePayload(payload,dnpContext);

        assertThat(resultMaybe, is(expectedResponse));

    }

    @Test
    public void testTranslatePayloadSuccessV2() {
        EventUtils eventUtils = new EventUtils(dnpContextBuilder);
        String v1 = "resourceValueForEn1";
        String v2 = "resourceValueForEn2";
        initResourceKeysV2(v1,v2);
        String payload = "\"payload\": {\n" +
                "\t\t\"translatedResult\": [\n" +
                "\t\t\t\"i18n.solution.incident.welcomeMessage.i18n\",\n" +
                "\t\t\t\"i18n.solution.incident.farewellMessage.i18n\"\n" +
                "\t\t]\n" +
                "\t}";

        String expectedResponse = "\"payload\": {\n" +
                "\t\t\"translatedResult\": [\n" +
                "\t\t\t\"resourceValueForEn1\",\n" +
                "\t\t\t\"resourceValueForEn2\"\n" +
                "\t\t]\n" +
                "\t}";
        String resultMaybe = eventUtils.translatePayload(payload,dnpContext);

        assertThat(resultMaybe, is(expectedResponse));

    }


    @Test
    public void testTranslatePayloadEscapeSuccess() {
        EventUtils eventUtils = new EventUtils(dnpContextBuilder);
        String v1 = "No UiScreen(s) found matching Route: {{route}}.";
        String v2 = "An error occurred getting UiScreen(s) matching Route: \"/somewhere\".";
        initResourceKeys(v1,v2);

        String payload = "\"payload\": {\n" +
                "\t\t\"translatedResult\": [\n" +
                "\t\t\t\"i18n.solution.incident.welcomeMessage.i18n\",\n" +
                "\t\t\t\"i18n.solution.incident.farewellMessage.i18n\"\n" +
                "\t\t]\n" +
                "\t}";

        String expectedResponse = "\"payload\": {\n" +
                "\t\t\"translatedResult\": [\n" +
                "\t\t\t\"" + StringEscapeUtils.escapeJson(v1) + "\",\n" +
                "\t\t\t\"" + StringEscapeUtils.escapeJson(v2) + "\"\n" +
                "\t\t]\n" +
                "\t}";

        String resultMaybe = eventUtils.translatePayload(payload,dnpContext);

        assertThat(resultMaybe, is(expectedResponse));

    }

    @Test
    public void testTranslatePayloadEscapeSuccessV2() {
        EventUtils eventUtils = new EventUtils(dnpContextBuilder);
        String v1 = "No UiScreen(s) found matching Route: {{route}}.";
        String v2 = "An error occurred getting UiScreen(s) matching Route: \"/somewhere\".";
        initResourceKeysV2(v1,v2);

        String payload = "\"payload\": {\n" +
                "\t\t\"translatedResult\": [\n" +
                "\t\t\t\"i18n.solution.incident.welcomeMessage.i18n\",\n" +
                "\t\t\t\"i18n.solution.incident.farewellMessage.i18n\"\n" +
                "\t\t]\n" +
                "\t}";

        String expectedResponse = "\"payload\": {\n" +
                "\t\t\"translatedResult\": [\n" +
                "\t\t\t\"" + StringEscapeUtils.escapeJson(v1) + "\",\n" +
                "\t\t\t\"" + StringEscapeUtils.escapeJson(v2) + "\"\n" +
                "\t\t]\n" +
                "\t}";

        String resultMaybe = eventUtils.translatePayload(payload,dnpContext);

        assertThat(resultMaybe, is(expectedResponse));

    }

    private void initResourceKeys(String v1, String v2) {
        String detailedKey1 = "incident.welcomeMessage";
        String detailedKey2 = "incident.farewellMessage";
        LocalizedValueTypeDefinition localizedValueTypeDefinitionv1 = new LocalizedValueTypeDefinition()
                .withRequestIdentifier("")
                .withIsDefault(true)
                .withValue(v1)
                .withLanguage("en-US")
                .withIsRef(false);

        LocalizedValueTypeDefinition localizedValueTypeDefinitionv2 = new LocalizedValueTypeDefinition()
                .withRequestIdentifier("")
                .withIsDefault(true)
                .withValue(v2)
                .withLanguage("en-US")
                .withIsRef(false);

        List<LocalizedValueTypeDefinition> localizedValueTypeDefinitionsv1 = List.of(localizedValueTypeDefinitionv1);
        List<LocalizedValueTypeDefinition> localizedValueTypeDefinitionsv2 = List.of(localizedValueTypeDefinitionv2);

        Data data1 = new Data().withLocalizedValues(localizedValueTypeDefinitionsv1);
        Data data2 = new Data().withLocalizedValues(localizedValueTypeDefinitionsv2);

        Single<Map<String, String>> allKeysAndValues =
                Single.fromCallable(() -> Map.of(detailedKey1, Json.encode(data1),
                        detailedKey2, Json.encode(data2)));
        doReturn(allKeysAndValues)
                .when(redisClient).rxGetMultiHashFieldValue(anyString(), anyList());
    }

    private void initResourceKeysV2(String v1, String v2) {
        String detailedKey1 = "incident.welcomeMessage";
        String detailedKey2 = "incident.farewellMessage";
        com.tracelink.dnp.pojos.resourcemanager.resourcev2
                .LocalizedValueTypeDefinition localizedValueTypeDefinitionv1 = new com.tracelink.dnp.pojos
                .resourcemanager.resourcev2
                .LocalizedValueTypeDefinition()
                .withRequestIdentifier("")
                .withValue(v1)
                .withLanguage("en-US");

        com.tracelink.dnp.pojos.resourcemanager.resourcev2
                .LocalizedValueTypeDefinition localizedValueTypeDefinitionv2 = new com.tracelink.dnp.pojos
                .resourcemanager.resourcev2
                .LocalizedValueTypeDefinition()
                .withRequestIdentifier("")
                .withValue(v2)
                .withLanguage("en-US");

        List<com.tracelink.dnp.pojos.resourcemanager.resourcev2
                .LocalizedValueTypeDefinition> localizedValueTypeDefinitionsv1 = List.of(localizedValueTypeDefinitionv1);
        List<com.tracelink.dnp.pojos.resourcemanager.resourcev2
                .LocalizedValueTypeDefinition> localizedValueTypeDefinitionsv2 = List.of(localizedValueTypeDefinitionv2);

        com.tracelink.dnp.pojos.resourcemanager.resourcev2
                .Data data1 = new com.tracelink.dnp.pojos.resourcemanager.resourcev2
                .Data().withDefaultLanguage("en-US").withLocalizedValues(localizedValueTypeDefinitionsv1);
        com.tracelink.dnp.pojos.resourcemanager.resourcev2
                .Data data2 = new com.tracelink.dnp.pojos.resourcemanager.resourcev2
                .Data().withDefaultLanguage("en-US").withLocalizedValues(localizedValueTypeDefinitionsv2);

        Single<Map<String, String>> allKeysAndValues =
                Single.fromCallable(() -> Map.of(detailedKey1, Json.encode(data1),
                        detailedKey2, Json.encode(data2)));
        doReturn(allKeysAndValues)
                .when(redisClient).rxGetMultiHashFieldValue(anyString(), anyList());
    }


    @Test
    public void testTranslatePayloadFailure() {
        EventUtils eventUtils = new EventUtils(dnpContextBuilder);

        String payload = "\"payload\": {\n" +
                "\t\t\"translatedResult\": [\n" +
                "\t\t\t\"i18n.solution.incident.welcomeMessage.i18n\",\n" +
                "\t\t\t\"i18n.solution.incident.farewellMessage.i18n\"\n" +
                "\t\t]\n" +
                "\t}";
        String resultMaybe = eventUtils.translatePayload(payload,dnpContext);

        assertThat(resultMaybe, is(payload));

    }

    @Test
    public void testGetHeadersMissingHeaderJsonFailure() throws InterruptedException {

        // Create dummy header
        HeadersInternalRequestHeaderV2 header = new HeadersInternalRequestHeaderV2();
        HeaderContextV2 contextV1 = new HeaderContextV2();

        String eventId = uuid();
        contextV1.withAuthzToken("Authz")
                .withEventId(eventId)
                .withOwnerId(uuid())
                .withPublisher(uuid())
                .withTimestamp(new Date().getTime());

        header.withEventName("demo:hello-request:v1")
                .withContext(contextV1);

        String headerStr = Json.encode(header);
        MultiMap headerMap = MultiMap.caseInsensitiveMultiMap();
        headerMap.add("incorrectFieldName", headerStr);

        Message<String> event = PowerMockito.mock(Message.class);
        PowerMockito.when(event.headers()).thenReturn(headerMap);
        SchemasRepo.getInstance(vertx, contextLogger).getSchemasFromResource(getClass())
                .flatMapCompletable(m -> SchemasRepo.getInstance(vertx, contextLogger).putSchemasForApp("foo", m))
                .test()
                .assertNoErrors()
                .await(5, TimeUnit.SECONDS);

        EventUtils eventUtils = new EventUtils(dnpContextBuilder);
        var resultMaybe = eventUtils.getHeadersFromEB(event);

        try {
            var result = resultMaybe.doOnError(e -> assertTrue(Objects.nonNull(e))).blockingGet();
        } catch (Exception e) {
            assertThat(e.getMessage(), containsString("headerJson missing from Header data"));
        }

    }

    @Test
    public void testConvertDataObjectToSchemaId_Positive() {
        String dataObjectPrefix = "app:object";
        String validDataObject = dataObjectPrefix + ":v1";
        String generatedSchemaId = EventUtils.convertDataObjectToSchemaId(validDataObject);
        assertThat(generatedSchemaId, is(dataObjectPrefix));
    }

    @Test
    public void testConvertDataObjectToSchemaId_Negative() {
        String dataObjectPrefix = "app:object";
        String invalidDataObject = dataObjectPrefix + ":xyz";
        String generatedSchemaId = EventUtils.convertDataObjectToSchemaId(invalidDataObject);
        assertThat(generatedSchemaId, is(invalidDataObject));
    }

    @Test
    public void testExtractSchemaVersionFromDataObject_Positive() {
        int version = 2;
        String validDataObject = "app:object:v" + version;
        int generatedVersion = EventUtils.extractSchemaVersionFromDataObject(validDataObject);
        assertThat(generatedVersion, is(version));
    }

    @Test
    public void testExtractSchemaVersionFromDataObject_Negative() {
        int version = 3;
        String invalidDataObject = "app:object:x" + version;
        int generatedVersion = EventUtils.extractSchemaVersionFromDataObject(invalidDataObject);
        assertThat(generatedVersion, is(1));
    }

    @Test
    public void testAppendSchemaVersionToEvent_SchemaVersionIsPresent() {
        int versionInRequest = 2;
        int defaultVersion = 1;
        GenericTLObject originalEvent = new GenericTLObject().with("schemaVersion", versionInRequest);
        GenericTLObject updatedEvent = EventUtils.appendSchemaVersionToEvent(originalEvent, defaultVersion);
        assertThat(updatedEvent.get("schemaVersion"), is(versionInRequest));
    }

    @Test
    public void testAppendSchemaVersionToEvent_SchemaVersionIsNotPresent() {
        int defaultVersion = 1;
        GenericTLObject originalEvent = new GenericTLObject();
        GenericTLObject updatedEvent = EventUtils.appendSchemaVersionToEvent(originalEvent, defaultVersion);
        assertNotNull(updatedEvent.get("schemaVersion"));
        assertThat(updatedEvent.get("schemaVersion"), is(defaultVersion));
    }

    @Test
    public void testOverrideHeadersFields() {
        String beforeProcessNetwork = uuid();
        String afterProcessNetwork = uuid();
        HeadersInternalRequestHeaderV2 before = new HeadersInternalRequestHeaderV2()
                .withEventName("correct")
                .withProcessNetworkId(beforeProcessNetwork)
                .withDataspace("default");
        HeadersInternalRequestHeaderV2 after =
                EventUtils.overrideInternalRequestHeaders(before,
                        Map.of("processNetworkId", afterProcessNetwork));
        assertEquals(afterProcessNetwork, after.getProcessNetworkId());
    }

    @Test
    public void testGetSolutionIdFromProcessNetworkId() {
        dnpContextBuilder.getHeader().setProcessNetworkId("processNetworkId");
        dnpContextBuilder.getHeader().setServiceId("");
        EventUtils.createSolutionClient(dnpContextBuilder, contextLogger, true)
                .test()
                .assertNoErrors();
    }

    @Test
    public void testGetSolutionIdFromAppNameOwnerId() {
        dnpContextBuilder.getHeader().setServiceId("");
        dnpContextBuilder.getHeader().setProcessNetworkId("");
        EventUtils.createSolutionClient(dnpContextBuilder, contextLogger, true)
                .test()
                .assertNoErrors();
    }

    @Test
    public void testGetSolutionIdFromServiceId() {
        dnpContextBuilder.getHeader().setServiceId("serviceId");
        dnpContextBuilder.getHeader().setProcessNetworkId("");
        EventUtils.createSolutionClient(dnpContextBuilder, contextLogger, true)
                .test()
                .assertNoErrors();
    }

    @Test
    public void dataObjectFromEventName() {
        String[] eventTypes = {"app:create-foo:v1", "app:browse-foo:v1", "app:bulkread-foo:v1", "app:delete-foo:v1",
                "app:identity-foo:v1", "app:query-foo:v1", "app:read-foo:v1", "app:update-foo:v1",
                "app:foo-export:v1", "app:foo-import:v1", "app:download-attachment-foo:v1", "app:add-attachment-foo:v1"};
        for (var eventFqn : eventTypes) {
            assertTrue(EventUtils.dataObjectFromEventName(eventFqn)
                    .onSuccess(dataObjectName -> contextLogger.debug("EventName {}, type: {}",
                            eventFqn, dataObjectName))
                    .onFailure(ex -> contextLogger.error("Error getting objectType for: {}", eventFqn))
                    .onSuccess(dataObjectName -> assertEquals("app:foo:v1", dataObjectName))
                    .isSuccess());
        }
        var eventType = "app:INVALID";
        assertTrue(EventUtils.dataObjectFromEventName(eventType).isFailure());
        eventType = "app:other-foo:v1";
        assertTrue(EventUtils.dataObjectFromEventName(eventType).isFailure());
    }

    @Test
    public void testGetEventType() {
        assertTrue(EventUtils.getEventType("app:create-foo:v1")
                .onSuccess(eventType -> assertEquals(EventUtils.DataObjectEventType.CREATE, eventType))
                .isSuccess());
        assertTrue(EventUtils.getEventType("app:add-attachment-foo:v1")
                .onSuccess(eventType -> assertEquals(EventUtils.DataObjectEventType.ADD_ATTACHMENT, eventType))
                .isSuccess());
        assertTrue(EventUtils.getEventType("app:foo-export:v1")
                .onSuccess(eventType -> assertEquals(EventUtils.DataObjectEventType.EXPORT, eventType))
                .isSuccess());
        assertTrue( EventUtils.getEventType("app:other-foo:v1")
                .isFailure());
    }
}