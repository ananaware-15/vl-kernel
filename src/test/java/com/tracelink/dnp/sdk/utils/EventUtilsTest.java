package com.tracelink.dnp.sdk.utils;

import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.pojos.headers.HeaderContextV2;
import com.tracelink.dnp.pojos.headers.externalrequestheaderv1.HeadersExternalRequestHeaderV1;
import com.tracelink.dnp.pojos.headers.externalresponseheaderv1.HeadersExternalResponseHeaderV1;
import com.tracelink.dnp.pojos.headers.internalrequestheaderv2.HeadersInternalRequestHeaderV2;
import com.tracelink.dnp.pojos.headers.internalresponseheaderv2.HeadersInternalResponseHeaderV2;
import com.tracelink.dnp.sdk.authzclient.VaultKeyLoader;
import com.tracelink.dnp.sdk.authzclient.opa.TLOpaClient;
import com.tracelink.dnp.sdk.authzclient.policy.TLPolicyLoader;
import com.tracelink.dnp.sdk.context.DnpContextBuilder;
import com.tracelink.dnp.sdk.context.ModuleContext;
import com.tracelink.dnp.sdk.context.SchemasRepo;
import com.tracelink.dnp.sdk.models.GenericTLObject;
import io.vertx.core.json.Json;
import io.vertx.reactivex.core.MultiMap;
import io.vertx.reactivex.core.Vertx;
import io.vertx.reactivex.core.eventbus.Message;
import org.junit.Before;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.junit.runners.BlockJUnit4ClassRunner;
import org.mockito.Mock;
import org.powermock.api.mockito.PowerMockito;
import org.powermock.core.classloader.annotations.PowerMockIgnore;
import org.powermock.core.classloader.annotations.PrepareForTest;
import org.powermock.modules.junit4.PowerMockRunner;
import org.powermock.modules.junit4.PowerMockRunnerDelegate;

import java.util.Date;
import java.util.Objects;
import java.util.concurrent.TimeUnit;

import static com.tracelink.dnp.utils.DnpUtils.uuid;
import static org.hamcrest.Matchers.containsString;
import static org.hamcrest.Matchers.emptyOrNullString;
import static org.hamcrest.Matchers.is;
import static org.hamcrest.Matchers.not;
import static org.hamcrest.Matchers.nullValue;
import static org.junit.Assert.assertNotNull;
import static org.junit.Assert.assertThat;
import static org.junit.Assert.assertTrue;
import static org.powermock.api.mockito.PowerMockito.mock;

@SuppressWarnings("unchecked")
@RunWith(PowerMockRunner.class)
@PowerMockRunnerDelegate(BlockJUnit4ClassRunner.class)
@PowerMockIgnore({"com.sun.org.apache.xerces.*", "javax.xml.*", "org.xml.*", "javax.management.*"})
@PrepareForTest({})
public class EventUtilsTest {

    @Mock
    private ContextLogger contextLogger;

    @Mock
    private Vertx vertx;

    @Mock
    private TLOpaClient opaClient;

    private DnpContextBuilder ctxBuilder;

    @Before
    public void beforeEach() {
        contextLogger = PowerMockito.mock(ContextLogger.class);
        vertx = PowerMockito.mock(Vertx.class);
        opaClient = PowerMockito.mock(TLOpaClient.class);

        ModuleContext moduleContext = ModuleContext.builder().withModuleType("java").build();
        ctxBuilder = DnpContextBuilder.ofType(DnpContextBuilder.BuilderType.RX)
                .withVertx(vertx)
                .withModuleContext(moduleContext)
                .withVaultKeyLoader(mock(VaultKeyLoader.class))
                .withPolicyLoader(mock(TLPolicyLoader.class))
                .withOpaClient(opaClient)
                .withLogger(contextLogger);
    }

    @Test
    public void testConvertHeadersInternalToExternalV1SuccessEmptyErr() {
        EventUtils eventUtils = new EventUtils(ctxBuilder);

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
        EventUtils eventUtils = new EventUtils(ctxBuilder);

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

        EventUtils eventUtils = new EventUtils(ctxBuilder);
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
        EventUtils eventUtils = new EventUtils(ctxBuilder);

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
        Vertx actualVertx = Vertx.vertx();

        SchemasRepo.getInstance(actualVertx, contextLogger).getSchemasFromResource(getClass())
                .flatMapCompletable(m -> SchemasRepo.getInstance(actualVertx, contextLogger).putSchemasForApp("foo", m))
                .test()
                .assertNoErrors()
                .await(5, TimeUnit.SECONDS);

        EventUtils eventUtils = new EventUtils(ctxBuilder);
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
}