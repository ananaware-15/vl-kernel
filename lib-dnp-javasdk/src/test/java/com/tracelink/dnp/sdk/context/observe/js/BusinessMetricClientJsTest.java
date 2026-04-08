package com.tracelink.dnp.sdk.context.observe.js;

import com.tracelink.dnp.api.TLObject;
import com.tracelink.dnp.api.context.transport.rx.MessageClientRx;
import com.tracelink.dnp.api.exceptions.BadRequestException;
import com.tracelink.dnp.api.exceptions.ValidationException;
import com.tracelink.dnp.pojos.lakehousemanager.lakehousefactv1.LakehouseManagerLakehouseFactV1;
import com.tracelink.dnp.sdk.context.JsTestBase;
import com.tracelink.dnp.sdk.context.JsTestEntity;
import com.tracelink.dnp.sdk.context.observe.BusinessMetricClientBase;
import com.tracelink.dnp.sdk.utils.JsonSchemaManager;
import com.tracelink.dnp.testutils.reflect.Whitebox;
import com.tracelink.dnp.utils.parser.Json;
import com.tracelink.dnp.utils.parser.TypeReferences;
import io.reactivex.Completable;
import org.apache.commons.lang3.RandomUtils;
import org.apache.commons.lang3.tuple.Pair;
import org.junit.Before;
import org.junit.Test;
import org.junit.runners.BlockJUnit4ClassRunner;
import org.mockito.ArgumentCaptor;
import org.mockito.Mockito;
import org.powermock.core.classloader.annotations.PowerMockIgnore;
import org.powermock.core.classloader.annotations.PrepareForTest;
import org.powermock.modules.junit4.PowerMockRunnerDelegate;
import org.testcontainers.shaded.org.checkerframework.framework.qual.DefaultQualifier;

import java.util.HashMap;
import java.util.List;
import java.util.Map;

import static org.hamcrest.MatcherAssert.assertThat;
import static org.hamcrest.Matchers.blankOrNullString;
import static org.hamcrest.Matchers.instanceOf;
import static org.hamcrest.Matchers.is;
import static org.hamcrest.Matchers.not;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyString;

@PowerMockRunnerDelegate(BlockJUnit4ClassRunner.class)
@PowerMockIgnore({"com.sun.org.apache.xerces.*", "javax.xml.*", "org.xml.*", "javax.management.*"})
@PrepareForTest({JsonSchemaManager.class})
public class BusinessMetricClientJsTest extends JsTestBase {
    private static final String SCRIPT_LOCATION = "src/test/resources/js/context/observe/businessMetricClient.js";

    private MessageClientRx messageClient;
    private JsonSchemaManager schemaManager;
    private JsTestEntity jsEntity;

    public BusinessMetricClientJsTest() {
        super(SCRIPT_LOCATION);
    }

    @Before
    public void beforeEach() throws Exception {
        super.beforeEach();

        messageClient = Mockito.mock(MessageClientRx.class);
        Mockito.when(messageClient.publishFact(anyString(), any())).thenReturn(Completable.complete());

        schemaManager = Mockito.mock(JsonSchemaManager.class);
        Mockito.when(schemaManager.validateJson(any(), anyString(), anyString(), anyString(), any()))
                .thenReturn(Completable.complete());

        var businessMetricClientJs = dnpContextJs.observe().businessMetric();
        Whitebox.setInternalState(businessMetricClientJs, MessageClientRx.class, messageClient);
        Whitebox.setInternalState(businessMetricClientJs, JsonSchemaManager.class, schemaManager);

        jsEntity = createEntity();
    }

    @Test
    public void testEmitMetricSuccess() {
        String testName = "testEmitMetric";
        jsEntity.asyncExecute(createEvent(testName))
                .flatMap(resp -> Json.decodeValue(resp, TypeReferences.MAP_STRING_OBJECT).toSingle())
                .map(resp -> {
                    assertThat(resp.containsKey("id"), is(true));
                    assertThat(resp.get("id").toString(), is(not(blankOrNullString())));
                    return resp;
                })
                .test()
                .awaitCount(1)
                .assertNoErrors();

        ArgumentCaptor<String> messageTypeCaptor = ArgumentCaptor.forClass(String.class);
        ArgumentCaptor<TLObject> factCaptor = ArgumentCaptor.forClass(TLObject.class);
        Mockito.verify(messageClient).publishFact(messageTypeCaptor.capture(), factCaptor.capture());
        assertThat(messageTypeCaptor.getValue(), is(not(blankOrNullString())));
        assertThat(factCaptor.getValue(), is(instanceOf(LakehouseManagerLakehouseFactV1.class)));
    }

    @Test
    public void testEmitMetricFailure_SchemaValidationError() {
        Mockito.when(schemaManager.validateJson(any(), anyString(), anyString(), anyString(), any()))
                .thenReturn(Completable.error(new ValidationException("Schema validation error")));

        String testName = "testEmitMetric";
        jsEntity.asyncExecute(createEvent(testName))
                .test()
                .awaitCount(1)
                .assertError(ValidationException.class);
    }

    @Test
    public void testEmitMetricsSuccess() {
        int count = RandomUtils.insecure().randomInt(4, 7);

        String testName = "testEmitMetrics";
        jsEntity.asyncExecute(createEvent(testName, count))
                .flatMap(resp -> Json.decodeValue(resp, TypeReferences.MAP_STRING_OBJECT).toSingle())
                .map(resp -> {
                    assertThat(resp.containsKey("metrics"), is(true));
                    Object metricsObj = resp.get("metrics");
                    assertThat(metricsObj, is(instanceOf(List.class)));
                    List<?> metrics = (List<?>) metricsObj;
                    assertThat(metrics.size(), is(count));
                    return resp;
                })
                .test()
                .awaitCount(1)
                .assertNoErrors();

        ArgumentCaptor<String> messageTypeCaptor = ArgumentCaptor.forClass(String.class);
        ArgumentCaptor<TLObject> factCaptor = ArgumentCaptor.forClass(TLObject.class);
        Mockito.verify(messageClient, Mockito.times(count)).publishFact(messageTypeCaptor.capture(), factCaptor.capture());
        messageTypeCaptor.getAllValues().forEach(msgType -> assertThat(msgType, is(not(blankOrNullString()))));
        factCaptor.getAllValues().forEach(fact -> assertThat(fact, is(instanceOf(LakehouseManagerLakehouseFactV1.class))));
    }

    @Test
    public void testEmitMetricsFailure_SingleError() {
        // The first call fails but the second succeeds
        Mockito.when(schemaManager.validateJson(any(), anyString(), anyString(), anyString(), any()))
                .thenReturn(Completable.error(new ValidationException("Schema validation error")))
                .thenReturn(Completable.complete());

        String testName = "testEmitMetrics";
        jsEntity.asyncExecute(createEvent(testName, 2))
                .test()
                .awaitCount(1)
                .assertError(ValidationException.class);

        // Should have only published the successful metric
        ArgumentCaptor<String> messageTypeCaptor = ArgumentCaptor.forClass(String.class);
        ArgumentCaptor<TLObject> factCaptor = ArgumentCaptor.forClass(TLObject.class);
        Mockito.verify(messageClient).publishFact(messageTypeCaptor.capture(), factCaptor.capture());
        assertThat(messageTypeCaptor.getValue(), is(not(blankOrNullString())));
        assertThat(factCaptor.getValue(), is(instanceOf(LakehouseManagerLakehouseFactV1.class)));
    }

    @Test
    public void testEmitMetricsFailure_MultipleErrors() {
        Mockito.when(schemaManager.validateJson(any(), anyString(), anyString(), anyString(), any()))
                .thenReturn(Completable.error(new ValidationException("Schema validation error")))
                .thenReturn(Completable.complete());

        String testName = "testEmitMetrics";
        jsEntity.asyncExecute(createEvent(testName, 3, Map.of("clearSchemaId", 1)))
                .doOnError(Throwable::printStackTrace)
                .test()
                .awaitCount(1)
                .assertError(BadRequestException.class);

        // The last metric should have been published
        ArgumentCaptor<String> messageTypeCaptor = ArgumentCaptor.forClass(String.class);
        ArgumentCaptor<TLObject> factCaptor = ArgumentCaptor.forClass(TLObject.class);
        Mockito.verify(messageClient).publishFact(messageTypeCaptor.capture(), factCaptor.capture());
        assertThat(messageTypeCaptor.getValue(), is(not(blankOrNullString())));
        assertThat(factCaptor.getValue(), is(instanceOf(LakehouseManagerLakehouseFactV1.class)));
    }

    private String createEvent(String testName) {
        return createEvent(testName, 0, Map.of());
    }

    private String createEvent(String testName, int count) {
        return createEvent(testName, count, Map.of());
    }

    private String createEvent(String testName, int count, Map<String, Object> additionalData) {
        Map<String, Object> event = new HashMap<>() {{
            put("testName", testName);
            put("count", count);
        }};

        event.putAll(additionalData);
        return Json.encode(event).orElse("");
    }
}
