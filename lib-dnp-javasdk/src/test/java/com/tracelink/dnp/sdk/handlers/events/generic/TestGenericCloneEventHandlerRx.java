package com.tracelink.dnp.sdk.handlers.events.generic;

import com.tracelink.dnp.adminutils.redis.*;
import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.api.context.solution.SolutionClient;
import com.tracelink.dnp.testutils.UnitTestUtils;
import com.tracelink.dnp.utils.ResourceUtils;
import com.tracelink.dnp.utils.parser.Json;
import com.tracelink.dnp.utils.parser.JsonArray;
import com.tracelink.dnp.utils.parser.JsonObject;
import io.reactivex.Single;
import org.apache.commons.lang3.tuple.Pair;
import org.junit.Before;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.junit.runners.BlockJUnit4ClassRunner;
import org.mockito.Mock;

import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.anyList;

import com.tracelink.dnp.api.context.rx.DnpContextRx;
import com.tracelink.dnp.sdk.models.GenericTLObject;
import io.reactivex.observers.TestObserver;
import org.powermock.api.mockito.PowerMockito;
import org.powermock.core.classloader.annotations.PowerMockIgnore;
import org.powermock.core.classloader.annotations.PrepareForTest;
import org.powermock.modules.junit4.PowerMockRunner;
import org.powermock.modules.junit4.PowerMockRunnerDelegate;

import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.*;
import static org.powermock.api.mockito.PowerMockito.*;
@RunWith(PowerMockRunner.class)
@PowerMockRunnerDelegate(BlockJUnit4ClassRunner.class)
@PowerMockIgnore({"com.sun.org.apache.xerces.*", "javax.xml.*", "org.xml.*", "javax.management.*"})
@PrepareForTest({TLRedisClientRegistry.class, WvClientRx.class, GenericCloneEventHandlerRx.class})
public class TestGenericCloneEventHandlerRx {

    @Mock
    private DnpContextRx mockContext;

    private GenericCloneEventHandlerRx handler;

    @Mock
    protected ContextLogger contextLogger;

    @Mock
    private WvClientRx wvClientRx;

    private static TLRedisClient redisClient;
    private TLRedisClientProvider provider;

    private static final String dataObject = "test:foo:v1";

    private static List<Pair<String, String>> schemaAndSourceObjects = List.of(
            //Pair.of("rotschema/rotSchema_ext_rotTLDBSubTypeTest.json", "rotschema/sourceObject_ext_rotTLDBSubTypeTest.json"),
            Pair.of("rotschema/rotSchemaPageManager.json", "rotschema/sourceObjectPageManager.json")
            // Pair.of("rotschema/rftSchema_ext_TRACELINK_externalManufacturingSentAdvanceShipNotice.json", "rotschema/sourceObject_ext_TRACELINK_externalManufacturingSentAdvanceShipNotice.json")
    );

    @Before
    public void beforeEach() {
        mockContext = mock(DnpContextRx.class);
        when(mockContext.log()).thenReturn(spy(UnitTestUtils.createUnitTestLogger(getClass())));
        when(mockContext.solution()).thenReturn(mock(SolutionClient.class));
        when(mockContext.solution().id()).thenReturn("solutionId");

        mockStatic(WvClientRx.class);
        wvClientRx = mock(WvClientRx.class);

        try {
            PowerMockito.whenNew(WvClientRx.class)
                    .withAnyArguments()
                    .thenReturn(wvClientRx);
        } catch (Exception e) {
            throw new RuntimeException(e);
        }

        redisClient = mock(TLRedisClient.class);
        mockStatic(TLRedisClientRegistry.class);
        provider = mock(TLRedisClientProvider.class);
        when(TLRedisClientRegistry.getProvider()).thenReturn(provider);
        when(provider.getClient()).thenReturn(Single.just(redisClient));
    }

    @Test
    public void testProcessEventWithNestedStructures() {
        schemaAndSourceObjects
                .forEach(schemaAndSourceObject -> {
                    System.out.println("Processing schema for: " + schemaAndSourceObject.getKey());
                    GenericTLObject event = new GenericTLObject()
                            .with("id", "sourceId")
                            .with("additionalInput", getAdditionalInput());
                    String subTypeROTSchema = ResourceUtils.loadResource(schemaAndSourceObject.getKey());
                    var sourceObjectJson = ResourceUtils.loadResource(schemaAndSourceObject.getValue());

                    when(redisClient.rxGetMultiHashFieldValue(anyString(), anyList(), any()))
                            .thenReturn(Single.just(Collections.singletonMap("test:foo", subTypeROTSchema)));
                    when(wvClientRx.read(anyString(), anyString()))
                            .thenReturn(Single.just(sourceObjectJson));
                    when(wvClientRx.create(anyString(), anyString())).thenReturn(Single.just("newId"));

                    // Set up the handler
                    handler = new GenericCloneEventHandlerRx(dataObject);

                    // Execute the method
                    TestObserver<GenericTLObject> testObserver = handler.processEvent(mockContext, event)
                            .doOnSuccess(ign -> System.out.println("Success processing schema for: " + schemaAndSourceObject.getKey()))
                            .doOnError(ex -> System.out.println("Failed processing schema for: "
                                    + schemaAndSourceObject.getKey() + ", with error: " + ex.getMessage()))
                            .test();

                    // Verify the result
                    testObserver
                            .assertComplete()
                            .assertNoErrors()
                            .assertValue(result -> {
                                assertEquals("newId", result.get("id"));
                                return true;
                            });

                });
    }

    private String getAdditionalInput() {
        JsonObject fieldInput = new JsonObject();
        fieldInput.put("osdTestPercent01", "22");
        fieldInput.put("osdTestInvisibleWithDefaultValue", "something fancy");
        fieldInput.put("osdTestRentStartDate", "1234");
        fieldInput.put("osdTestUrl", "something@gmail.com");
        fieldInput.put("osdRentedEquipmentsRohan.osdTestPercentRohan", 23);

        JsonArray fieldsToClone = new JsonArray().add("osdTestStateSP")
                .add("osdRentedEquipmentsRohan.tlqeOsdTestRentalEquipmentIdRohan");


        return Json.encode(Map.of("fieldInput", fieldInput, "fieldsToClone", fieldsToClone)).get();
    }
}