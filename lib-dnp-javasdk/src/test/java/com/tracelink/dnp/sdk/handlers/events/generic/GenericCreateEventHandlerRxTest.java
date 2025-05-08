package com.tracelink.dnp.sdk.handlers.events.generic;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.DeserializationFeature;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.api.context.rx.DnpContextRx;
import com.tracelink.dnp.api.context.worldview.rx.TLDBClientRx;
import com.tracelink.dnp.api.context.worldview.rx.WorldviewClientRx;
import com.tracelink.dnp.api.context.worldview.tldb.context.WriteContext;
import com.tracelink.dnp.api.context.worldview.tldb.result.WriteResult;
import com.tracelink.dnp.api.context.worldview.tldb.result.WriteResultEntry;
import com.tracelink.dnp.api.exceptions.BadRequestException;
import com.tracelink.dnp.api.exceptions.InternalServerErrorException;
import com.tracelink.dnp.api.exceptions.OptimisticLockingException;
import com.tracelink.dnp.api.exceptions.SchemaValidationException;
import com.tracelink.dnp.sdk.context.worldview.TLDBDelegator;
import com.tracelink.dnp.sdk.models.GenericTLObject;
import com.tracelink.dnp.sdk.models.rot.RotSchema;
import com.tracelink.dnp.sdk.models.rot.TempSchemaWrapper;
import com.tracelink.dnp.testutils.UnitTestUtils;
import com.tracelink.dnp.utils.ResourceUtils;
import io.reactivex.Single;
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

import java.util.Collections;
import java.util.Map;
import java.util.NoSuchElementException;

import static com.tracelink.dnp.utils.DnpUtils.uuid;
import static org.hamcrest.Matchers.is;
import static org.hamcrest.Matchers.notNullValue;
import static org.junit.Assert.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyString;

@RunWith(PowerMockRunner.class)
@PowerMockRunnerDelegate(BlockJUnit4ClassRunner.class)
@PrepareForTest({TLDBDelegator.class})
@PowerMockIgnore({"com.sun.org.apache.xerces.*", "javax.xml.*", "org.xml.*", "javax.management.*"})
public class GenericCreateEventHandlerRxTest {

    @Mock
    private DnpContextRx context;

    @Mock
    private TLDBClientRx tldbClientRx;

    private static final String dataObject = "test:foo:v1";
    private ContextLogger logger;

    @Before
    public void beforeEach() {
        logger = UnitTestUtils.createUnitTestLogger(getClass());

        tldbClientRx = PowerMockito.mock(TLDBClientRx.class);

        WorldviewClientRx worldviewClientRx = PowerMockito.mock(WorldviewClientRx.class);
        PowerMockito.when(worldviewClientRx.tldb()).thenReturn(tldbClientRx);

        context = PowerMockito.mock(DnpContextRx.class);
        PowerMockito.when(context.log()).thenReturn(logger);
        PowerMockito.when(context.worldview()).thenReturn(worldviewClientRx);
    }

    @Test
    public void testSchemeGeneration() throws JsonProcessingException {
        var jsonSchemaFilePath = "rotschema/rotschema.json";
        ObjectMapper objectMapper = new ObjectMapper();
        objectMapper.configure(DeserializationFeature.FAIL_ON_UNKNOWN_PROPERTIES, false);
        String subTypeROTSchema = ResourceUtils.loadResource(jsonSchemaFilePath);
        TempSchemaWrapper rotSchema =  objectMapper.readValue(subTypeROTSchema, TempSchemaWrapper.class);
        System.out.println("Mapped RotSchema: " + rotSchema);

    }

    @Test
    public void testProcessEventSuccess() {
        String id = uuid();
        mockTldbClientSuccess(id);

        GenericCreateEventHandlerRx handler = new GenericCreateEventHandlerRx(dataObject);
        handler.processEvent(context, genEvent(id))
                .map(obj -> {
                    assertThat(obj, is(notNullValue()));
                    assertThat(obj.get("id"), is(id));
                    return obj;
                })
                .test()
                .assertNoErrors();
    }

    @Test
    public void testProcessEventFailureNotFound() {
        GenericTLObject event = genEvent(uuid());
        GenericCreateEventHandlerRx handler = new GenericCreateEventHandlerRx(dataObject);
        String exceptionMsg = "Test Exception";

        // Test not found error
        Throwable originalError = new NoSuchElementException(exceptionMsg);
        mockTldbClientFailure(originalError);
        handler.processEvent(context, event)
                .test()
                .assertError(BadRequestException.class)
                .assertError(ex -> ex.getMessage().contains("Failed create operation"))
                .assertError(ex -> ex.getMessage().contains("Object not found"))
                .assertError(ex -> ex.getCause().equals(originalError));
    }

    @Test
    public void testProcessEventFailureDnpException() {
        GenericTLObject event = genEvent(uuid());
        GenericCreateEventHandlerRx handler = new GenericCreateEventHandlerRx(dataObject);

        // Test optimistic lock
        final String exceptionMsg1 = "OPTIMISTIC_LOCK";
        Throwable originalError = new OptimisticLockingException(exceptionMsg1);
        mockTldbClientFailure(originalError);
        handler.processEvent(context, event)
                .test()
                .assertError(originalError.getClass())
                .assertError(ex -> ex.getMessage().contains("Failed create operation"))
                .assertError(ex -> ex.getMessage().contains(exceptionMsg1));

        final String exceptionMsg2 = "{\\\"validation-failed\\\": [\\\"$.data: is missing but it is required\\\"]}";
        originalError = new SchemaValidationException(exceptionMsg2);
        mockTldbClientFailure(originalError);
        handler.processEvent(context, event)
                .test()
                .assertError(originalError.getClass())
                .assertError(ex -> ex.getMessage().contains("Failed create operation"))
                .assertError(ex -> ex.getMessage().contains(exceptionMsg2));
    }

    @Test
    public void testProcessEventFailureUnknownException() {
        GenericTLObject event = genEvent(uuid());
        GenericCreateEventHandlerRx handler = new GenericCreateEventHandlerRx(dataObject);
        String exceptionMsg = "Test Exception";

        Throwable originalError = new IllegalStateException(exceptionMsg);
        mockTldbClientFailure(originalError);
        handler.processEvent(context, event)
                .test()
                .assertError(InternalServerErrorException.class)
                .assertError(ex -> ex.getMessage().contains("Failed create operation"))
                .assertError(ex -> ex.getMessage().contains(exceptionMsg))
                .assertError(ex -> ex.getCause().equals(originalError));
    }

    private void mockTldbClientSuccess(String id) {
        String primaryKey = dataObject + "#" + id;

        WriteResultEntry entry = PowerMockito.mock(WriteResultEntry.class);
        PowerMockito.when(entry.primaryKey()).thenReturn(primaryKey);

        WriteResult result = PowerMockito.mock(WriteResult.class);
        PowerMockito.when(result.documents()).thenReturn(Collections.singletonList(entry));

        PowerMockito.when(tldbClientRx.insertOne(anyString(), any(WriteContext.class))).thenReturn(Single.just(result));
    }

    private void mockTldbClientFailure(Throwable ex) {
        PowerMockito.when(tldbClientRx.insertOne(anyString(), any(WriteContext.class))).thenReturn(Single.error(ex));
    }

    private GenericTLObject genEvent(String id) {
        Map<String, Object> payload = Map.of(
                "foo", "bar",
                "zen", 42
        );

        return new GenericTLObject(Map.of("id", id, "payload", payload));
    }
}
