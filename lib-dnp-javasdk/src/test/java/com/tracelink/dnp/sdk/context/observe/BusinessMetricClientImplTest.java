package com.tracelink.dnp.sdk.context.observe;

import com.tracelink.dnp.adminutils.VertxUtils;
import com.tracelink.dnp.api.TLObject;
import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.api.context.observe.BusinessMetricClient;
import com.tracelink.dnp.api.context.transport.rx.MessageClientRx;
import com.tracelink.dnp.api.exceptions.ValidationException;
import com.tracelink.dnp.pojos.headers.HeaderContextV2;
import com.tracelink.dnp.pojos.headers.internalrequestheaderv2.HeadersInternalRequestHeaderV2;
import com.tracelink.dnp.pojos.lakehousemanager.lakehousefactv1.LakehouseManagerLakehouseFactV1;
import com.tracelink.dnp.sdk.authzclient.token.TLAuthzTokenClient;
import com.tracelink.dnp.sdk.context.ModuleContext;
import com.tracelink.dnp.sdk.context.observe.testmetric.Data;
import com.tracelink.dnp.sdk.context.observe.testmetric.MyMetricV1;
import com.tracelink.dnp.sdk.utils.JsonSchemaManager;
import com.tracelink.dnp.testutils.UnitTestUtils;
import com.tracelink.dnp.utils.parser.JsonObject;
import io.reactivex.Completable;
import io.reactivex.exceptions.CompositeException;
import io.vertx.reactivex.core.Vertx;
import org.apache.commons.lang3.RandomUtils;
import org.junit.Before;
import org.junit.BeforeClass;
import org.junit.Test;
import org.mockito.ArgumentCaptor;
import org.mockito.Mockito;

import java.util.List;
import java.util.concurrent.atomic.AtomicReference;
import java.util.stream.IntStream;

import static com.tracelink.dnp.utils.DnpUtils.uuid;
import static org.hamcrest.MatcherAssert.assertThat;
import static org.hamcrest.Matchers.blankOrNullString;
import static org.hamcrest.Matchers.instanceOf;
import static org.hamcrest.Matchers.is;
import static org.hamcrest.Matchers.not;
import static org.hamcrest.Matchers.notNullValue;
import static org.hamcrest.Matchers.startsWith;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyString;

public class BusinessMetricClientImplTest {

    private MessageClientRx messageClient;
    private JsonSchemaManager schemaManager;
    private BusinessMetricClient businessMetricClient;

    @BeforeClass
    public static void beforeAll()  {
        Vertx vertx = Mockito.mock(Vertx.class);
        VertxUtils.getInstance().init(vertx);
    }

    @Before
    public void beforeEach() {
        ContextLogger logger = UnitTestUtils.createUnitTestLogger(BusinessMetricClientImplTest.class);
        ModuleContext moduleContext = ModuleContext.builder().withAppName("appName").build();

        HeaderContextV2 contextV2 = new HeaderContextV2().withOwnerId("ownerId");
        HeadersInternalRequestHeaderV2 headers = new HeadersInternalRequestHeaderV2()
                .withContext(contextV2)
                .withContextualOwner("contextualOwner");

        TLAuthzTokenClient tokenClient = Mockito.mock(TLAuthzTokenClient.class);
        Mockito.when(tokenClient.getAgentId()).thenReturn("agentId");
        Mockito.when(tokenClient.getUserId()).thenReturn("userId");

        messageClient = Mockito.mock(MessageClientRx.class);
        Mockito.when(messageClient.publishFact(anyString(), any())).thenReturn(Completable.complete());

        schemaManager = Mockito.mock(JsonSchemaManager.class);
        Mockito.when(schemaManager.validateJson(any(), anyString(), anyString(), anyString(), any())).thenReturn(Completable.complete());

        businessMetricClient = new BusinessMetricClientImpl(logger, moduleContext, headers, tokenClient, messageClient, schemaManager);
    }

    @Test
    public void testEmitMetricSuccess() {
        MyMetricV1 metric = generateMetric(1);
        businessMetricClient.emitMetric(metric)
                .test()
                .awaitCount(1)
                .assertNoErrors();

        ArgumentCaptor<String> messageTypeCaptor = ArgumentCaptor.forClass(String.class);
        ArgumentCaptor<TLObject> factCaptor = ArgumentCaptor.forClass(TLObject.class);
        Mockito.verify(messageClient).publishFact(messageTypeCaptor.capture(), factCaptor.capture());
        assertThat(messageTypeCaptor.getValue(), is(BusinessMetricClientBase.LH_MESSAGE_TYPE));
        assertThat(factCaptor.getValue(), is(instanceOf(LakehouseManagerLakehouseFactV1.class)));
        verifyPublishedFact((LakehouseManagerLakehouseFactV1) factCaptor.getValue(), 1);
    }

    @Test
    public void testEmitMetricFailure_MissingSchema() {
        MyMetricV1 metric = generateMetric(1).withSchemaId(null);
        businessMetricClient.emitMetric(metric)
                .test()
                .awaitCount(1)
                .assertError(ValidationException.class);

        metric = generateMetric(1).withSchemaVersion(null);
        businessMetricClient.emitMetric(metric)
                .test()
                .awaitCount(1)
                .assertError(ValidationException.class);
    }

    @Test
    public void testEmitMetricFailure_SchemaValidationError() {
        Mockito.when(schemaManager.validateJson(any(), anyString(), anyString(), anyString(), any()))
                .thenReturn(Completable.error(new ValidationException("Schema validation error")));

        MyMetricV1 metric = generateMetric(1);
        businessMetricClient.emitMetric(metric)
                .test()
                .awaitCount(1)
                .assertError(ValidationException.class);
    }

    @Test
    public void testEmitMetricsSuccess() {
        int count = RandomUtils.insecure().randomInt(4, 7);
        List<MyMetricV1> metrics = IntStream.range(0, count).mapToObj(this::generateMetric).toList();
        businessMetricClient.emitMetrics(metrics)
                .test()
                .awaitCount(1)
                .assertNoErrors();

        ArgumentCaptor<String> messageTypeCaptor = ArgumentCaptor.forClass(String.class);
        ArgumentCaptor<TLObject> factCaptor = ArgumentCaptor.forClass(TLObject.class);
        Mockito.verify(messageClient, Mockito.times(count)).publishFact(messageTypeCaptor.capture(), factCaptor.capture());
        messageTypeCaptor.getAllValues().forEach(msgType -> assertThat(msgType, is(BusinessMetricClientBase.LH_MESSAGE_TYPE)));

        for (int idx = 0; idx < metrics.size(); idx++) {
            var fact = factCaptor.getAllValues().get(idx);
            assertThat(fact, is(instanceOf(LakehouseManagerLakehouseFactV1.class)));
            verifyPublishedFact((LakehouseManagerLakehouseFactV1) fact, idx);
        }
    }

    @Test
    public void testEmitMetricsFailure_SingleError() {
        // The first call fails but the second succeeds
        Mockito.when(schemaManager.validateJson(any(), anyString(), anyString(), anyString(), any()))
                .thenReturn(Completable.error(new ValidationException("Schema validation error")))
                .thenReturn(Completable.complete());

        List<MyMetricV1> metrics = List.of(generateMetric(1), generateMetric(2));
        businessMetricClient.emitMetrics(metrics)
                .test()
                .awaitCount(1)
                .assertError(ValidationException.class);

        // Should have only published the successful metric
        ArgumentCaptor<String> messageTypeCaptor = ArgumentCaptor.forClass(String.class);
        ArgumentCaptor<TLObject> factCaptor = ArgumentCaptor.forClass(TLObject.class);
        Mockito.verify(messageClient).publishFact(messageTypeCaptor.capture(), factCaptor.capture());
        assertThat(messageTypeCaptor.getValue(), is(BusinessMetricClientBase.LH_MESSAGE_TYPE));
        assertThat(factCaptor.getValue(), is(instanceOf(LakehouseManagerLakehouseFactV1.class)));
        verifyPublishedFact((LakehouseManagerLakehouseFactV1) factCaptor.getValue(), 2);
    }

    @Test
    public void testEmitMetricsFailure_MultipleErrors() {
        Mockito.when(schemaManager.validateJson(any(), anyString(), anyString(), anyString(), any()))
                .thenReturn(Completable.error(new ValidationException("Schema validation error")))
                .thenReturn(Completable.complete());

        List<MyMetricV1> metrics = List.of(
                generateMetric(1),
                generateMetric(2).withSchemaId(null),
                generateMetric(3));

        AtomicReference<Throwable> exRef = new AtomicReference<>();
        businessMetricClient.emitMetrics(metrics)
                .doOnError(exRef::set)
                .test()
                .awaitCount(1)
                .assertError(CompositeException.class);

        assertThat(exRef.get(), is(instanceOf(CompositeException.class)));
        CompositeException cex = (CompositeException) exRef.get();
        assertThat(cex.size(), is(2));

        // The first exception should be the schema validation value
        Throwable firstEx = cex.getExceptions().getFirst();
        assertThat(firstEx, is(instanceOf(ValidationException.class)));
        assertThat(firstEx.getMessage(), is("Schema validation error"));

        // The second exception should be because the schema ID was missing
        Throwable secondEx = cex.getExceptions().get(1);
        assertThat(secondEx, is(instanceOf(ValidationException.class)));
        assertThat(secondEx.getMessage(), is("Metric must contain schemaId and schemaVersion"));

        // The last metric should have been published
        ArgumentCaptor<String> messageTypeCaptor = ArgumentCaptor.forClass(String.class);
        ArgumentCaptor<TLObject> factCaptor = ArgumentCaptor.forClass(TLObject.class);
        Mockito.verify(messageClient).publishFact(messageTypeCaptor.capture(), factCaptor.capture());
        assertThat(messageTypeCaptor.getValue(), is(BusinessMetricClientBase.LH_MESSAGE_TYPE));
        assertThat(factCaptor.getValue(), is(instanceOf(LakehouseManagerLakehouseFactV1.class)));
        verifyPublishedFact((LakehouseManagerLakehouseFactV1) factCaptor.getValue(), 3);
    }

    private MyMetricV1 generateMetric(int idx) {
        return new MyMetricV1()
                .withId(uuid())
                .withSchemaId("unit-test:myMetric")
                .withSchemaVersion(1)
                .withDataVersion(1)
                .withData(new Data().withName("name:" + idx).withValue("value:" + idx));
    }

    private void verifyPublishedFact(LakehouseManagerLakehouseFactV1 factV1, int idx) {
        assertThat(factV1.getId(), is(not(blankOrNullString())));
        assertThat(factV1.getSchemaId(), is(BusinessMetricClientBase.LH_SCHEMA_ID));
        assertThat(factV1.getSchemaVersion(), is(BusinessMetricClientBase.LH_SCHEMA_VERSION));
        assertThat(factV1.getDataVersion(), is(BusinessMetricClientBase.LH_DATA_VERSION));
        assertThat(factV1.getCreatedByAgentId(), is("agentId"));
        assertThat(factV1.getCreatedByUserId(), is("userId"));
        assertThat(factV1.getOwnerId(), is("ownerId"));
        assertThat(factV1.getContextualOwnerId(), is("contextualOwner"));
        assertThat(factV1.getCreationDateTime(), is(notNullValue()));
        assertThat(factV1.getData(), is(notNullValue()));

        var factData = factV1.getData();
        assertThat(factData.getFactOperationType(), is(BusinessMetricClientBase.LH_OPERATION_TYPE));
        assertThat(factData.getFactSchemaName(), is("unit-test:myMetric"));
        assertThat(factData.getFactSchemaVersion(), is(1));
        assertThat(factData.getFactPayload(), is(not(blankOrNullString())));

        JsonObject factPayload = JsonObject.fromJson(factData.getFactPayload()).get();
        assertThat(factPayload.containsKey("id"), is(true));
        assertThat(factPayload.getString("schemaId"), is("unit-test:myMetric"));
        assertThat(factPayload.getInteger("schemaVersion"), is(1));
        assertThat(factPayload.getInteger("dataVersion"), is(1));
        assertThat(factPayload.getString("applicationName"), is("appName"));
        assertThat(factPayload.getString("ownerId"), is("ownerId"));
        assertThat(factPayload.getString("contextualOwnerId"), is("contextualOwner"));
        assertThat(factPayload.getString("createdByUserId"), is("userId"));
        assertThat(factPayload.getLong("timestamp"), is(notNullValue()));

        JsonObject factPayloadData = factPayload.getJsonObject("data");
        assertThat(factPayloadData, is(notNullValue()));
        assertThat(factPayloadData.getString("name"), is(startsWith("name:")));
        assertThat(factPayloadData.getString("value"), is(startsWith("value:")));

        String idxStr = String.valueOf(idx);
        assertThat(factPayloadData.getString("name").split(":")[1], is(idxStr));
        assertThat(factPayloadData.getString("value").split(":")[1], is(idxStr));
    }
}
