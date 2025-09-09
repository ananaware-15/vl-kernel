package com.tracelink.dnp.sdk.handlers.events.generic;

import com.tracelink.dnp.adminutils.redis.TLRedisClient;
import com.tracelink.dnp.adminutils.redis.TLRedisClientProvider;
import com.tracelink.dnp.adminutils.redis.TLRedisClientRegistry;
import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.api.context.solution.SolutionClient;
import com.tracelink.dnp.api.exceptions.NotFoundException;
import com.tracelink.dnp.testutils.UnitTestUtils;
import com.tracelink.dnp.sdk.models.rot.RFTExtField;
import com.tracelink.dnp.sdk.models.rot.ROTSchema;
import com.tracelink.dnp.sdk.models.rot.ROTSchemaWrapper;
import com.tracelink.dnp.utils.ResourceUtils;
import com.tracelink.dnp.utils.exceptions.DecodeException;
import com.tracelink.dnp.utils.functional.Try;
import com.tracelink.dnp.utils.parser.Json;
import com.tracelink.dnp.utils.parser.JsonArray;
import com.tracelink.dnp.utils.parser.JsonObject;
import com.tracelink.wv.utils.pipeline.cache.TLROTSchemaInfoCache;
import io.reactivex.Single;
import org.apache.commons.lang3.tuple.Pair;
import org.junit.Before;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.junit.runners.BlockJUnit4ClassRunner;
import org.mockito.ArgumentCaptor;
import org.mockito.Mock;

import com.tracelink.dnp.api.context.rx.DnpContextRx;
import com.tracelink.dnp.sdk.models.GenericTLObject;
import io.reactivex.observers.TestObserver;
import org.powermock.api.mockito.PowerMockito;
import org.powermock.core.classloader.annotations.PowerMockIgnore;
import org.powermock.core.classloader.annotations.PrepareForTest;
import org.powermock.modules.junit4.PowerMockRunner;
import org.powermock.modules.junit4.PowerMockRunnerDelegate;

import java.util.Collections;
import java.util.List;
import java.util.Map;

import static com.tracelink.dnp.sdk.handlers.events.generic.GenericCloneEventHandlerRx.extractSchemaStringFromRedisSchema;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.anyList;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;
import static org.mockito.Mockito.spy;
import static org.powermock.api.mockito.PowerMockito.mockStatic;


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

    @Mock
    private TLROTSchemaInfoCache tlrotSchemaInfoCache;

    private static final String dataObject = "test:foo:v1";

    @Before
    public void beforeEach() {
        mockContext = mock(DnpContextRx.class);
        when(mockContext.log()).thenReturn(spy(UnitTestUtils.createUnitTestLogger(getClass())));
        when(mockContext.solution()).thenReturn(mock(SolutionClient.class));
        when(mockContext.solution().id()).thenReturn("solutionId");

        mockStatic(WvClientRx.class);
        wvClientRx = mock(WvClientRx.class);
        tlrotSchemaInfoCache = mock(TLROTSchemaInfoCache.class);

        try {
            PowerMockito.whenNew(WvClientRx.class)
                    .withAnyArguments()
                    .thenReturn(wvClientRx);

            PowerMockito.whenNew(TLROTSchemaInfoCache.class)
                    .withAnyArguments()
                    .thenReturn(tlrotSchemaInfoCache);
        } catch (Exception e) {
            throw new RuntimeException(e);
        }

        mockStatic(TLRedisClientRegistry.class);
        // Set up the handler
        handler = new GenericCloneEventHandlerRx(dataObject);
    }

    @Test
    public void testProcessEventWithNestedStructures() {
        var schemaPath = "rotschema/kernel_rot_schema.json";
        var sourcePath = "rotschema/kernel_rot_source_object.json";
        GenericTLObject event = new GenericTLObject().with("id", "sourceId");
        String subTypeROTSchema = ResourceUtils.loadResource(schemaPath);
        var sourceObjectJson = ResourceUtils.loadResource(sourcePath);
        String solutionId = "solutionId";
        Pair<String, String> schemaIdAndSubTypePair = Pair.of("test:foo", "");
        var rotSchemaKey = TLROTSchemaInfoCache.genKey(solutionId, schemaIdAndSubTypePair);
        when(tlrotSchemaInfoCache.getRotEntriesFromRedis(List.of(rotSchemaKey), solutionId))
                .thenReturn(Single.just(Collections.singletonMap(rotSchemaKey, subTypeROTSchema)));
        when(wvClientRx.read(anyString(), anyString()))
                .thenReturn(Single.just(sourceObjectJson));
        when(wvClientRx.create(anyString(), anyString())).thenReturn(Single.just("createdObjectId"));
        event.put("additionalInput",
                "{\"fieldInput\": \"{\\\"data.employeeDetails.jobCode\\\":\\\"QA01\\\",\\\"data.employeeDetails.probationEndDate\\\":1749804587,\\\"data.employeeDetails.personalInfo.contactInfo.email\\\":\\\"Test@Test.com\\\",\\\"data.employeeDetails.personalInfo.contactInfo.address.permanentAddress.country\\\":\\\"\\\",\\\"data.employeeDetails.personalInfo.contactInfo.address.currentAddress.country\\\":\\\"United States\\\",\\\"data.employeeDetails.personalInfo.emergencyContacts.name\\\":\\\"\\\",\\\"data.employeeDetails.personalInfo.emergencyContacts.contact.email\\\":\\\"sachin@Test.com\\\",\\\"data.employeeDetails.personalInfo.emergencyContacts.contact.address.permanentAddress.line1\\\":\\\"100 ParkAvenue Street\\\",\\\"data.employeeDetails.employment.currentPosition.level\\\":\\\"L4\\\",\\\"data.employeeDetails.employment.currentPosition.type\\\":\\\"Part-Time\\\",\\\"data.employeeDetails.employment.currentPosition.workMode\\\":\\\"In-Office\\\",\\\"data.employeeDetails.employment.currentPosition.department.location.address.line1\\\":\\\"100 Avenue Street\\\",\\\"data.employeeDetails.employment.employmentHistory.position.title\\\":\\\"SEIII\\\",\\\"data.employeeDetails.employment.employmentHistory.position.department.location.officeName\\\":\\\"Newyork HQ\\\",\\\"data.employeeDetails.compensation.history.salaryDetails.effectiveDate\\\":\\\"1749804587\\\",\\\"data.employeeDetails.benefitsAndLeaves.benefits.coverage.children\\\":\\\"false\\\",\\\"data.employeeDetails.benefitsAndLeaves.leaves.balance.personal\\\":4,\\\"data.employeeDetails.benefitsAndLeaves.leaves.records.reason\\\":\\\"Sickleave\\\",\\\"data.employeeDetails.performanceAndGoals.review.reviewDate\\\":\\\"1749804587\\\"}\",\"fieldsToClone\":\"[\\\"data.employeeDetails.joiningDate\\\",\\\"data.employeeDetails.workAuthorization\\\",\\\"data.employeeDetails.personalInfo.contactInfo\\\",\\\"data.employeeDetails.personalInfo.emergencyContacts\\\",\\\"data.employeeDetails.employment.currentPosition\\\",\\\"data.employeeDetails.employment.currentPosition.department.name\\\",\\\"data.employeeDetails.employment.currentPosition.departmen t.location\\\",\\\"data.employeeDetails.employment.employmentHistory.position.duration\\\",\\\"data.employeeDetails.benefitsAndLeaves.benefits.type\\\",\\\"data.employeeDetails.benefitsAndLeaves.leaves.balance\\\",\\\"data.employeeDetails.benefitsAndLeaves.leaves.records.status\\\",\\\"data.employeeDetails.performanceAndGoals.review.period\\\",\\\"data.employeeDetails.security\\\"]\"}"
        );

        // Capture the cloned object passed to wvClientRx.create
        ArgumentCaptor<String> createCaptor = ArgumentCaptor.forClass(String.class);
        when(wvClientRx.create(anyString(), createCaptor.capture())).thenReturn(Single.just("createdObjectId"));

        TestObserver<GenericTLObject> testObserver = handler.processEvent(mockContext, event)
                .doOnSuccess(ign -> System.out.println("Success processing schema for: " + sourcePath))
                .doOnError(ex -> System.out.println("Failed processing schema for: "
                        + schemaPath + ", with error: " + ex.getMessage()))
                .test();

        testObserver
                .assertComplete()
                .assertNoErrors()
                .assertValue(TestGenericCloneEventHandlerRx::validateResultFromClone);

        // Validate the cloned object
        String clonedObjectString = createCaptor.getValue();
        JsonObject clonedObject = JsonObject.fromJson(clonedObjectString).get();
        JsonObject data = clonedObject.getJsonObject("data");
        JsonObject employeeDetails = data.getJsonObject("employeeDetails");

        // Validate user inputs
        assertEquals("QA01", employeeDetails.getString("jobCode"));
        assertEquals(1749804587, employeeDetails.getLong("probationEndDate"));
        JsonObject personalInfo = employeeDetails.getJsonObject("personalInfo");
        assertNotNull(personalInfo);
        JsonObject contactInfo = personalInfo.getJsonObject("contactInfo");
        assertNotNull(contactInfo);
        assertEquals("Test@Test.com", contactInfo.getString("email"));
        assertEquals("United States", contactInfo.getJsonObject("address")
                .getJsonObject("currentAddress").getString("country"));
        JsonObject emergencyContactInternal = personalInfo.getJsonArray("emergencyContacts").getJsonObject(0)
                .getJsonObject("contact");
        assertNotNull(emergencyContactInternal);
        assertNull(emergencyContactInternal.getString("email"));
        assertNull(emergencyContactInternal.getJsonObject("address"));
        JsonObject employment = employeeDetails.getJsonObject("employment");
        assertNotNull(employment);
        JsonObject currentPosition = employment.getJsonObject("currentPosition");
        assertNotNull(currentPosition);
        assertEquals("L4", currentPosition.getString("level"));
        assertEquals("Part-Time", currentPosition.getString("type"));
        assertEquals("In-Office", currentPosition.getString("workMode"));
    }


    @Test
    public void testCloneObjectWithUserClonableGroup() {
        DnpContextRx mockContext = mock(DnpContextRx.class);
        when(mockContext.log()).thenReturn(spy(UnitTestUtils.createUnitTestLogger(getClass())));

        String schemaJson = "{\"schema\":\"{\\\"id\\\":\\\"test:rot-userClonableGroup\\\",\\\"fields\\\":{\\\"data\\\":{\\\"userClonableGroup\\\":{\\\"tl_fieldType\\\":{\\\"fieldType\\\":\\\"rftGroup\\\",\\\"ftProperties\\\":{\\\"cloneAction\\\":\\\"USER_CLONABLE\\\"}},\\\"field1\\\":{\\\"tl_fieldType\\\":{\\\"fieldType\\\":\\\"rftText\\\",\\\"ftProperties\\\":{\\\"cloneAction\\\":\\\"USER_INPUT\\\"}}},\\\"field2\\\":{\\\"tl_fieldType\\\":{\\\"fieldType\\\":\\\"rftText\\\",\\\"ftProperties\\\":{\\\"cloneAction\\\":\\\"USER_CLONABLE\\\"}}},\\\"field3\\\":{\\\"tl_fieldType\\\":{\\\"fieldType\\\":\\\"rftText\\\",\\\"ftProperties\\\":{\\\"cloneAction\\\":\\\"DO_NOT_CLONE\\\"}}}}}}}\"}";

        JsonObject sourceObject = new JsonObject()
                .put("data", new JsonObject()
                        .put("userClonableGroup", new JsonObject()
                                .put("field1", "value1")
                                .put("field2", "value2")
                                .put("field3", "value3")
                        )
                );

        var schemaStringMap = extractSchemaStringFromRedisSchema(contextLogger, Map.of("xyz", schemaJson));
        var rotSchema = Json.decodeValueRelaxed(schemaStringMap.get("xyz"), ROTSchema.class).get();
        JsonObject fieldInput = new JsonObject()
                .put("userClonableGroup", new JsonObject()
                        .put("field1", "newValue1")
                        .put("field3", "newValue3")
                );

        JsonObject fieldsToClone = new JsonObject()
                .put("userClonableGroup", new JsonObject()
                        .put("field2", "")
                );

        GenericCloneEventHandlerRx.AdditionalInput additionalInput =
                new GenericCloneEventHandlerRx.AdditionalInput(fieldInput, fieldsToClone);

        GenericCloneEventHandlerRx handler = new GenericCloneEventHandlerRx(dataObject);
        Try<GenericTLObject> result = handler.cloneObject(mockContext, sourceObject, rotSchema, additionalInput);

        assertTrue(result.isSuccess());
        GenericTLObject clonedObject = result.get();
        JsonObject clonedJson = JsonObject.mapFrom(clonedObject).get();

        JsonObject clonedGroup = clonedJson.getJsonObject("userClonableGroup");
        assertNotNull(clonedGroup, "userClonableGroup should be present in cloned object");
        assertEquals("newValue1", clonedGroup.getString("field1"), "field1 should have the new value from user input");
        assertEquals("value2", clonedGroup.getString("field2"), "field2 should be cloned as it's in fieldsToClone");
        assertNull(clonedGroup.getString("field3"), "field3 should be null as its DO_NOT_CLONE");
    }

    @Test
    public void testProcessEventFailedToParseInput() {
        var schemaPath = "rotschema/kernel_rot_schema.json";
        GenericTLObject event = new GenericTLObject()
                .with("id", "sourceId");
        event.put("additionalInput", "{\"fieldInput\": {}, \"fieldsToClone\":[]\"}");
        TestObserver<GenericTLObject> testObserver = handler.processEvent(mockContext, event)
                .doOnError(ex -> System.out.println("Failed processing schema for: "
                        + schemaPath + ", with error: " + ex.getMessage()))
                .test();

        testObserver
                .assertError(DecodeException.class);
    }

    @Test
    public void testProcessEventMissingSourceObjectId() {
        GenericTLObject event = new GenericTLObject();
        handler.processEvent(mockContext, event)
                .test()
                .assertError(IllegalArgumentException.class)
                .assertErrorMessage("'id' missing");
        verify(wvClientRx, times(0)).read(anyString(), any());
    }

    @Test
    public void testProcessEventSourceObjectNotFound() {
        GenericTLObject event = new GenericTLObject()
                .with("id", "sourceId");
        when(wvClientRx.read(anyString(), anyString()))
                .thenReturn(Single.error(new NotFoundException("Expected error: Source Object not found")));
        handler.processEvent(mockContext, event)
                .test()
                .assertError(NotFoundException.class)
                .assertErrorMessage("Expected error: Source Object not found");
        verify(wvClientRx, times(1)).read(anyString(), any());
        verify(wvClientRx, times(0)).create(anyString(), anyString());
    }
    
    @Test
    public void testCreateClonedObject() {
        WvClientRx mockWvClient = mock(WvClientRx.class);
        JsonObject sourceObject = new JsonObject()
            .put("subType", "testSubType")
            .put("subWorkflowName", "testSubWorkflow");

        GenericTLObject clonedObject = new GenericTLObject()
            .with("testField", "testValue");

        JsonObject fieldInputs = new JsonObject()
            .put("currentBaseState", "testBaseState")
            .put("currentSubState", "testSubState");

        GenericCloneEventHandlerRx.AdditionalInput additionalInput = new GenericCloneEventHandlerRx.AdditionalInput(fieldInputs, new JsonObject());

        when(mockWvClient.create(anyString(), anyString())).thenReturn(Single.just("createdObjectId"));

        GenericCloneEventHandlerRx handler = new GenericCloneEventHandlerRx(dataObject);
        TestObserver<GenericTLObject> testObserver = handler.insertClonedObject(sourceObject, clonedObject, additionalInput, mockWvClient).test();
        testObserver.assertComplete()
            .assertNoErrors()
            .assertValue(TestGenericCloneEventHandlerRx::validateResultFromClone);

        // Verify that WvClientRx.create was called with the correct parameters
        ArgumentCaptor<String> idCaptor = ArgumentCaptor.forClass(String.class);
        ArgumentCaptor<String> objStringCaptor = ArgumentCaptor.forClass(String.class);
        verify(mockWvClient).create(idCaptor.capture(), objStringCaptor.capture());

        JsonObject savedObject = JsonObject.fromJson(objStringCaptor.getValue()).get();
        assertEquals(idCaptor.getValue(), savedObject.getString("id"));
        assertEquals("test:foo", savedObject.getString("objectType"));
        assertEquals("test:foo", savedObject.getString("schemaId"));
        assertEquals("testSubType", savedObject.getString("subType"));
        assertEquals("testSubWorkflow", savedObject.getString("subWorkflowName"));
        assertEquals("testBaseState", savedObject.getString("currentBaseState"));
        assertEquals("testSubState", savedObject.getString("currentSubState"));
        assertEquals("testValue", savedObject.getJsonObject("data").getString("testField"));
    }
    
    @Test
    public void testGetSmdmRotSchemaFromRedisTableWhenSchemaKeyNotFound() {
        String solutionId = "testSolutionId";
        Pair<String, String> schemaIdAndSubTypePair = Pair.of("schemaId", "subType");
        var rotSchemaKey = TLROTSchemaInfoCache.genKey(solutionId, schemaIdAndSubTypePair);
        when(tlrotSchemaInfoCache.getRotEntriesFromRedis(List.of(rotSchemaKey), solutionId))
                .thenReturn(Single.just(Map.of()));

        handler.getSmdmRotSchemaFromRedisTable(solutionId, schemaIdAndSubTypePair, contextLogger)
                .test()
                .assertError(NotFoundException.class)
                .assertErrorMessage("ROT schema not found in redis for " + rotSchemaKey);
        verify(tlrotSchemaInfoCache, times(1)).getRotEntriesFromRedis(anyList(), anyString());
    }

    @Test
    public void testGetSmdmRotSchemaFromRedisTableError() {
        String solutionId = "testSolutionId";
        Pair<String, String> schemaIdAndSubTypePair = Pair.of("schemaId", "subType");
        var rotSchemaKey = TLROTSchemaInfoCache.genKey(solutionId, schemaIdAndSubTypePair);
        when(tlrotSchemaInfoCache.getRotEntriesFromRedis(List.of(rotSchemaKey), solutionId))
                .thenReturn(Single.error(new RuntimeException("Expected Error!")));

        handler.getSmdmRotSchemaFromRedisTable(solutionId, schemaIdAndSubTypePair, contextLogger)
                .test()
                .assertError(RuntimeException.class);
        verify(tlrotSchemaInfoCache, times(1)).getRotEntriesFromRedis(anyList(), anyString());
    }

    @Test
    public void testCloneObjectForPrimitiveFields() {
        String schema = "{\"schema\":\"{\\\"id\\\":\\\"kernel-test:rot-testPrimitives\\\",\\\"businessObjectTypeName\\\":\\\"testPrimitives\\\",\\\"businessObjectTypeDisplayName\\\":\\\"TLQE Test Primitives\\\",\\\"businessObjectTypeKind\\\":\\\"Base\\\",\\\"businessObjectTypeScope\\\":\\\"Standard\\\",\\\"objectTypeSchemaVersion\\\":1,\\\"objectTypeSchemaSubversion\\\":1747226712125,\\\"objectTypePersisterEngine\\\":\\\"TLDB\\\",\\\"type\\\":\\\"object\\\",\\\"schemaType\\\":\\\"ROT\\\",\\\"objectType\\\":\\\"tlqe-page-manager-test:tlqeOsdTestActiveRentals\\\",\\\"objectTypeSchemaId\\\":\\\"tlqe-page-manager-test:tlqeOsdTestActiveRentals\\\",\\\"fields\\\":{\\\"data\\\":{\\\"osdTestNumber01\\\":{\\\"tl_fieldType\\\":{\\\"fieldType\\\":\\\"rftNumber\\\",\\\"ftProperties\\\":{\\\"name\\\":\\\"osdTestNumber01\\\",\\\"isDecimal\\\":true,\\\"isAuthorOrConsumerInputToOperation\\\":false,\\\"formattedFieldName\\\":\\\"osdTestNumber01Formatted\\\",\\\"displayName\\\":\\\"Test number 1 Grp\\\",\\\"numberOfDecimalPlace\\\":2,\\\"cloneAction\\\":\\\"CLONE\\\"}}},\\\"osdtestEquipmentType\\\":{\\\"tl_fieldType\\\":{\\\"fieldType\\\":\\\"rftPickList\\\",\\\"ftProperties\\\":{\\\"name\\\":\\\"osdtestEquipmentType\\\",\\\"isAuthorOrConsumerInputToOperation\\\":false,\\\"itemList\\\":[{\\\"itemDisplayValue\\\":\\\"Truck\\\",\\\"itemValue\\\":\\\"TRUCK\\\"},{\\\"itemDisplayValue\\\":\\\"Fork Lifts\\\",\\\"itemValue\\\":\\\"FORKLIFT\\\"}],\\\"formattedFieldName\\\":\\\"osdtestEquipmentTypeFormatted\\\",\\\"displayName\\\":\\\"Equipment Type\\\",\\\"defaultSelection\\\":\\\"TRUCK\\\",\\\"cloneAction\\\":\\\"CLONE\\\"}}},\\\"osdtestEquipmentTypeDefault\\\":{\\\"tl_fieldType\\\":{\\\"fieldType\\\":\\\"rftPickList\\\",\\\"ftProperties\\\":{\\\"name\\\":\\\"osdtestEquipmentTypeDefault\\\",\\\"isAuthorOrConsumerInputToOperation\\\":false,\\\"itemList\\\":[{\\\"itemDisplayValue\\\":\\\"Truck\\\",\\\"itemValue\\\":\\\"TRUCK\\\"},{\\\"itemDisplayValue\\\":\\\"Fork Lifts\\\",\\\"itemValue\\\":\\\"FORKLIFT\\\"}],\\\"formattedFieldName\\\":\\\"osdtestEquipmentTypeFormatted\\\",\\\"displayName\\\":\\\"Equipment Type\\\",\\\"defaultSelection\\\":\\\"TRUCK\\\",\\\"cloneAction\\\":\\\"DO_NOT_CLONE\\\"}}},\\\"osdTestBoolean01\\\":{\\\"tl_fieldType\\\":{\\\"fieldType\\\":\\\"rftBoolean\\\",\\\"ftProperties\\\":{\\\"defaultSelectionState\\\":\\\"NOT_SELECTED\\\",\\\"name\\\":\\\"osdTestBoolean01\\\",\\\"formattedFieldName\\\":\\\"osdTestBoolean01Formatted\\\",\\\"isAuthorOrConsumerInputToOperation\\\":false,\\\"displayName\\\":\\\"Test boolean 1 Grp\\\",\\\"cloneAction\\\":\\\"CLONE\\\"}}},\\\"osdTestBoolean01Default\\\":{\\\"tl_fieldType\\\":{\\\"fieldType\\\":\\\"rftBoolean\\\",\\\"ftProperties\\\":{\\\"defaultSelectionState\\\":\\\"NOT_SELECTED\\\",\\\"name\\\":\\\"osdTestBoolean01\\\",\\\"formattedFieldName\\\":\\\"osdTestBoolean01FormattedDefault\\\",\\\"isAuthorOrConsumerInputToOperation\\\":false,\\\"displayName\\\":\\\"Test boolean 1 Grp Default\\\",\\\"cloneAction\\\":\\\"DO_NOT_CLONE\\\"}}},\\\"osdTestEmailList\\\":{\\\"tl_fieldType\\\":{\\\"fieldType\\\":\\\"rftEmail\\\",\\\"ftProperties\\\":{\\\"name\\\":\\\"osdTestEmailList\\\",\\\"displayName\\\":\\\"Email\\\",\\\"cloneAction\\\":\\\"CLONE\\\"}}},\\\"osdTestZipCode\\\":{\\\"tl_fieldType\\\":{\\\"fieldType\\\":\\\"rftText\\\",\\\"ftProperties\\\":{\\\"displayName\\\":\\\"Zip Code\\\",\\\"maxLength\\\":2000,\\\"isAuthorOrConsumerInputToOperation\\\":false,\\\"cloneAction\\\":\\\"CLONE\\\"}}},\\\"osdTestPercent01\\\":{\\\"tl_fieldType\\\":{\\\"fieldType\\\":\\\"rftPercent\\\",\\\"ftProperties\\\":{\\\"isOverHundredAllowed\\\":false,\\\"isNegativeAllowed\\\":false,\\\"displayName\\\":\\\"Test percent 1\\\",\\\"name\\\":\\\"osdTestPercent01\\\",\\\"formattedFieldName\\\":\\\"osdTestPercent01Formatted\\\",\\\"defaultDecimalValue\\\":10,\\\"isDecimal\\\":true,\\\"cloneAction\\\":\\\"CLONE\\\"}}},\\\"osdTestPercent01WithDefault\\\":{\\\"tl_fieldType\\\":{\\\"fieldType\\\":\\\"rftPercent\\\",\\\"ftProperties\\\":{\\\"isOverHundredAllowed\\\":false,\\\"isNegativeAllowed\\\":false,\\\"displayName\\\":\\\"Test percent 1 Default\\\",\\\"name\\\":\\\"osdTestPercent01\\\",\\\"formattedFieldName\\\":\\\"osdTestPercent01FormattedWithDefault\\\",\\\"defaultDecimalValue\\\":10,\\\"isDecimal\\\":true,\\\"cloneAction\\\":\\\"DO_NOT_CLONE\\\"}}},\\\"osdTestNotes\\\":{\\\"tl_fieldType\\\":{\\\"fieldType\\\":\\\"rftTextArea\\\",\\\"ftProperties\\\":{\\\"numberOfVisibleLine\\\":5,\\\"maxLength\\\":5000,\\\"isAuthorOrConsumerInputToOperation\\\":false,\\\"cloneAction\\\":\\\"CLONE\\\"}}},\\\"osdTestEventTime\\\":{\\\"tl_fieldType\\\":{\\\"fieldType\\\":\\\"rftDateTime\\\",\\\"ftProperties\\\":{\\\"dateTimeFormat\\\":\\\"shortFormat\\\",\\\"formattedFieldName\\\":\\\"osdTestEventTimeFormatted\\\",\\\"isAuthorOrConsumerInputToOperation\\\":false,\\\"cloneAction\\\":\\\"CLONE\\\"}}},\\\"osdTestStartDate\\\":{\\\"tl_fieldType\\\":{\\\"fieldType\\\":\\\"rftDate\\\",\\\"ftProperties\\\":{\\\"dateFormat\\\":\\\"shortFormat\\\",\\\"displayName\\\":\\\"Start Date\\\",\\\"formattedFieldName\\\":\\\"osdTestStartDateFormatted\\\",\\\"cloneAction\\\":\\\"CLONE\\\"}}},\\\"osdTestMultipicklist\\\":{\\\"tl_fieldType\\\":{\\\"fieldType\\\":\\\"rftMultiPickList\\\",\\\"ftProperties\\\":{\\\"isColorDefinitionAllowed\\\":true,\\\"displayName\\\":\\\"Multi Picklist\\\",\\\"name\\\":\\\"osdTestMultipicklist\\\",\\\"isIconDefinitionAllowed\\\":true,\\\"cloneAction\\\":\\\"CLONE\\\",\\\"defaultSelection\\\":[\\\"DAILY\\\",\\\"MONTHLY\\\"],\\\"itemList\\\":[{\\\"itemIcon\\\":\\\"hugeicons:task-daily-01\\\",\\\"itemDisplayValue\\\":\\\"Day Rentals\\\",\\\"itemValue\\\":\\\"DAILY\\\",\\\"itemColour\\\":\\\"#8bd69f\\\"},{\\\"itemIcon\\\":\\\"carbon:thunderstorm\\\",\\\"itemDisplayValue\\\":\\\"Weekly\\\",\\\"itemValue\\\":\\\"WEEKLY\\\",\\\"itemColour\\\":\\\"#D0E2FF\\\"},{\\\"itemIcon\\\":\\\"grommet-icons:chat-option\\\",\\\"itemDisplayValue\\\":\\\"Monthly\\\",\\\"itemValue\\\":\\\"MONTHLY\\\",\\\"itemColour\\\":\\\"blue\\\"}],\\\"formattedFieldName\\\":\\\"osdTestMultipicklistFormatted\\\"}}},\\\"osdTestUrl\\\":{\\\"tl_fieldType\\\":{\\\"fieldType\\\":\\\"rftUrl\\\",\\\"ftProperties\\\":{\\\"name\\\":\\\"osdTestUrl\\\",\\\"displayName\\\":\\\"Url\\\",\\\"cloneAction\\\":\\\"CLONE\\\"}}}}}}\"}";

        DnpContextRx mockContext = mock(DnpContextRx.class);
        when(mockContext.log()).thenReturn(spy(UnitTestUtils.createUnitTestLogger(getClass())));

        String sourceObjectJson = "{\n" +
                "        \"data\": {\n" +
                "            \"osdTestNumber01\": 42.5,\n" +
                "            \"osdtestEquipmentType\": \"TRUCK\",\n" +
                "            \"osdtestEquipmentTypeDefault\": \"FORKLIFT\",\n" +
                "            \"osdTestBoolean01\": true,\n" +
                "            \"osdTestBoolean01Default\": false,\n" +
                "            \"osdTestEmailList\": \"test@example.com\",\n" +
                "            \"osdTestZipCode\": \"12345\",\n" +
                "            \"osdTestPercent01\": 75.5,\n" +
                "            \"osdTestPercent01WithDefault\": 10.0,\n" +
                "            \"osdTestNotes\": \"Some notes\",\n" +
                "            \"osdTestEventTime\": \"2023-05-15T10:30:00Z\",\n" +
                "            \"osdTestStartDate\": \"2023-05-15\",\n" +
                "            \"osdTestMultipicklist\": [\"DAILY\", \"MONTHLY\"],\n" +
                "            \"osdTestUrl\": \"https://example.com\"\n" +
                "        }\n" +
                "    }";

        JsonObject sourceObject = JsonObject.fromJson(sourceObjectJson).get();
        var schemaStringMap = extractSchemaStringFromRedisSchema(contextLogger, Map.of("xyz", schema));
        var rotSchema = Json.decodeValueRelaxed(schemaStringMap.get("xyz"), ROTSchema.class).get();

        GenericCloneEventHandlerRx handler = new GenericCloneEventHandlerRx("test:foo:v1");
        GenericCloneEventHandlerRx.AdditionalInput additionalInput =
                new GenericCloneEventHandlerRx.AdditionalInput(new JsonObject(), new JsonObject());

        Try<GenericTLObject> result = handler.cloneObject(mockContext, sourceObject, rotSchema, additionalInput);

        assertTrue(result.isSuccess());
        GenericTLObject clonedObject = result.get();
        JsonObject clonedJson = JsonObject.mapFrom(clonedObject).get();

        assertEquals(42.5, clonedJson.getDouble("osdTestNumber01"));
        assertEquals("TRUCK", clonedJson.getString("osdtestEquipmentType"));
        assertTrue(clonedJson.containsKey("osdtestEquipmentTypeDefault"));
        assertTrue(clonedJson.getBoolean("osdTestBoolean01"));
        assertFalse(clonedJson.containsKey("osdTestBoolean01Default"));
        assertEquals("test@example.com", clonedJson.getString("osdTestEmailList"));
        assertEquals("12345", clonedJson.getString("osdTestZipCode"));
        assertEquals(75.5, clonedJson.getDouble("osdTestPercent01"));
        assertTrue(clonedJson.containsKey("osdTestPercent01WithDefault"));
        assertEquals("Some notes", clonedJson.getString("osdTestNotes"));
        assertEquals("2023-05-15T10:30:00Z", clonedJson.getString("osdTestEventTime"));
        assertEquals("2023-05-15", clonedJson.getString("osdTestStartDate"));
        JsonArray multiPickList = clonedJson.getJsonArray("osdTestMultipicklist");
        assertNotNull(multiPickList);
        assertEquals(2, multiPickList.size());
        assertTrue(multiPickList.contains("DAILY"));
        assertTrue(multiPickList.contains("MONTHLY"));
        assertEquals("https://example.com", clonedJson.getString("osdTestUrl"));
    }

    @Test
    public void testCloneObjectWithNestedGroups() {
        JsonObject sourceObject = new JsonObject()
            .put("data", new JsonObject()
                .put("outerGroup", new JsonObject()
                    .put("innerGroup", new JsonObject()
                        .put("field1", "value1")
                        .put("field2", 42)
                    )
                )
            );

        String schema = "{\"schema\":\"{\\\"fields\\\":{\\\"data\\\":{\\\"outerGroup\\\":{\\\"tl_fieldType\\\":{\\\"fieldType\\\":\\\"rftGroup\\\",\\\"ftProperties\\\":{\\\"cloneAction\\\":\\\"CLONE\\\"}},\\\"tl_isSystemField\\\":false,\\\"innerGroup\\\":{\\\"tl_fieldType\\\":{\\\"fieldType\\\":\\\"rftGroup\\\",\\\"ftProperties\\\":{\\\"cloneAction\\\":\\\"CLONE\\\"}},\\\"tl_isSystemField\\\":false,\\\"field1\\\":{\\\"tl_fieldType\\\":{\\\"fieldType\\\":\\\"string\\\"},\\\"tl_isSystemField\\\":false},\\\"field2\\\":{\\\"tl_fieldType\\\":{\\\"fieldType\\\":\\\"number\\\",\\\"ftProperties\\\":{\\\"cloneAction\\\":\\\"CLONE\\\"}},\\\"tl_isSystemField\\\":false}}}}}}\"}";

        GenericCloneEventHandlerRx.AdditionalInput additionalInput = new GenericCloneEventHandlerRx.AdditionalInput(new JsonObject(), new JsonObject());

        var rotSchema = Json.decodeValueRelaxed(schema, ROTSchemaWrapper.class).get();

        Try<GenericTLObject> result = handler.cloneObject(mockContext, sourceObject, rotSchema.getROTSchema(), additionalInput);

        assertTrue(result.isSuccess());
        GenericTLObject clonedObject = result.get();
        JsonObject clonedJson = JsonObject.mapFrom(clonedObject).get();
        JsonObject outerGroup = clonedJson.getJsonObject("outerGroup");
        assertNotNull(outerGroup);
        JsonObject innerGroup = outerGroup.getJsonObject("innerGroup");
        assertNotNull(innerGroup);
        assertNull(innerGroup.getString("field1"));
        assertEquals(42, innerGroup.getInteger("field2"));
    }

    @Test
    public void testCloneObjectWithNestedGroupsAndCollections() {
        var sourceObjectString = "{\"data\":{\"osdTestDeployedLocations\":[{\"osdTestEmailList\":\"test@example.com\",\"osdTestSiteAddressColl\":[{\"osdTestCity\":\"TestCity\",\"osdTestStreet\":\"Main St\",\"osdTestZipCode\":\"12345\"}]}]}}";
        JsonObject sourceObject = JsonObject.fromJson(sourceObjectString).get();
        String schema = "{\"schema\":\"{\\\"id\\\":\\\"tlqe-page-manager-test:rot-tlqeOsdTestActiveRentals\\\",\\\"businessObjectTypeName\\\":\\\"tlqeOsdTestActiveRentals\\\",\\\"businessObjectTypeDisplayName\\\":\\\"TLQE OSD Test Active Rentals\\\",\\\"businessObjectTypeKind\\\":\\\"Base\\\",\\\"businessObjectTypeScope\\\":\\\"Standard\\\",\\\"objectTypeSchemaVersion\\\":1,\\\"objectTypeSchemaSubversion\\\":1747226712125,\\\"objectTypePersisterEngine\\\":\\\"TLDB\\\",\\\"type\\\":\\\"object\\\",\\\"schemaType\\\":\\\"ROT\\\",\\\"objectType\\\":\\\"tlqe-page-manager-test:tlqeOsdTestActiveRentals\\\",\\\"objectTypeSchemaId\\\":\\\"tlqe-page-manager-test:tlqeOsdTestActiveRentals\\\",\\\"fields\\\":{\\\"data\\\":{\\\"osdTestDeployedLocations\\\":{\\\"tl_fieldType\\\":{\\\"fieldType\\\":\\\"rftCollection\\\",\\\"ftProperties\\\":{\\\"visualization\\\":\\\"LIST\\\",\\\"minOccurrence\\\":2,\\\"maxOccurrence\\\":10,\\\"displayName\\\":\\\"osdTestDeployedLocations\\\",\\\"cloneAction\\\":\\\"CLONE\\\"}},\\\"osdTestDeployedLocations[]\\\":{\\\"tl_fieldType\\\":{\\\"fieldType\\\":\\\"rftGroup\\\",\\\"ftProperties\\\":{\\\"name\\\":\\\"osdTestDeployedLocations\\\",\\\"typeDef\\\":\\\"osdTestSiteInformationTypeDefinition\\\",\\\"displayName\\\":\\\"Deployed Locations\\\",\\\"cloneAction\\\":\\\"CLONE\\\"}},\\\"osdTestEmailList\\\":{\\\"tl_fieldType\\\":{\\\"fieldType\\\":\\\"rftEmail\\\",\\\"ftProperties\\\":{\\\"name\\\":\\\"osdTestEmailList\\\",\\\"displayName\\\":\\\"Email\\\",\\\"cloneAction\\\":\\\"DO_NOT_CLONE\\\"}},\\\"tl_search\\\":{\\\"searchIndexName\\\":\\\"index-lucene-osdTestDeployedLocations-osdTestEmailList\\\",\\\"sortIndexName\\\":\\\"index-lucene-osdTestDeployedLocations-osdTestEmailList\\\",\\\"indexes\\\":[{\\\"indexName\\\":\\\"index-lucene-osdTestDeployedLocations-osdTestEmailList\\\",\\\"indexType\\\":\\\"LUCENE_FTS\\\"}]}},\\\"osdTestSiteAddressColl\\\":{\\\"tl_fieldType\\\":{\\\"fieldType\\\":\\\"rftCollection\\\",\\\"ftProperties\\\":{\\\"visualization\\\":\\\"LIST\\\",\\\"minOccurrence\\\":2,\\\"maxOccurrence\\\":10,\\\"displayName\\\":\\\"osdTestSiteAddressColl\\\",\\\"cloneAction\\\":\\\"CLONE\\\"}},\\\"osdTestSiteAddressColl[]\\\":{\\\"tl_fieldType\\\":{\\\"fieldType\\\":\\\"rftGroup\\\",\\\"ftProperties\\\":{\\\"name\\\":\\\"osdTestSiteAddressColl\\\",\\\"displayName\\\":\\\"Site Address Coll\\\",\\\"cloneAction\\\":\\\"CLONE\\\"}},\\\"osdTestZipCode\\\":{\\\"tl_fieldType\\\":{\\\"fieldType\\\":\\\"rftText\\\",\\\"ftProperties\\\":{\\\"displayName\\\":\\\"Zip Code\\\",\\\"maxLength\\\":2000,\\\"isAuthorOrConsumerInputToOperation\\\":false,\\\"cloneAction\\\":\\\"CLONE\\\"}}},\\\"osdTestStreet\\\":{\\\"tl_fieldType\\\":{\\\"fieldType\\\":\\\"rftText\\\",\\\"ftProperties\\\":{\\\"displayName\\\":\\\"Street\\\",\\\"maxLength\\\":2000,\\\"isAuthorOrConsumerInputToOperation\\\":false}}},\\\"osdTestCity\\\":{\\\"tl_fieldType\\\":{\\\"fieldType\\\":\\\"rftText\\\",\\\"ftProperties\\\":{\\\"displayName\\\":\\\"City\\\",\\\"maxLength\\\":2000,\\\"isAuthorOrConsumerInputToOperation\\\":false}}}}},\\\"osdTestCompanyStandardPickList\\\":{\\\"tl_fieldType\\\":{\\\"fieldType\\\":\\\"rftStandardPickList\\\",\\\"ftProperties\\\":{\\\"name\\\":\\\"osdTestCompanyStandardPickList\\\",\\\"formattedFieldName\\\":\\\"osdTestCompanyStandardPickListFormatted\\\",\\\"standardPickListName\\\":\\\"customerTypesCSP\\\",\\\"displayName\\\":\\\"Customer Type CSP\\\",\\\"standardPickListScope\\\":\\\"COMPANY\\\",\\\"cloneAction\\\":\\\"CLONE\\\"}}},\\\"osdTestSiteAddress\\\":{\\\"tl_fieldType\\\":{\\\"fieldType\\\":\\\"rftGroup\\\",\\\"ftProperties\\\":{\\\"name\\\":\\\"osdTestSiteAddress\\\",\\\"displayName\\\":\\\"Site Address\\\",\\\"cloneAction\\\":\\\"USER_INPUT\\\"}},\\\"osdTestZipCode\\\":{\\\"tl_fieldType\\\":{\\\"fieldType\\\":\\\"rftText\\\",\\\"ftProperties\\\":{\\\"displayName\\\":\\\"Zip Code\\\",\\\"maxLength\\\":2000,\\\"isAuthorOrConsumerInputToOperation\\\":false,\\\"cloneAction\\\":\\\"USER_INPUT\\\"}}},\\\"osdTestStreet\\\":{\\\"tl_fieldType\\\":{\\\"fieldType\\\":\\\"rftText\\\",\\\"ftProperties\\\":{\\\"displayName\\\":\\\"Street\\\",\\\"maxLength\\\":2000,\\\"isAuthorOrConsumerInputToOperation\\\":false,\\\"cloneAction\\\":\\\"USER_INPUT\\\"}}},\\\"osdTestCity\\\":{\\\"tl_fieldType\\\":{\\\"fieldType\\\":\\\"rftText\\\",\\\"ftProperties\\\":{\\\"displayName\\\":\\\"City\\\",\\\"maxLength\\\":2000,\\\"isAuthorOrConsumerInputToOperation\\\":false,\\\"cloneAction\\\":\\\"USER_INPUT\\\"}}}},\\\"osdTestStandardPickList\\\":{\\\"tl_fieldType\\\":{\\\"fieldType\\\":\\\"rftStandardPickList\\\",\\\"ftProperties\\\":{\\\"name\\\":\\\"osdTestStandardPickList\\\",\\\"formattedFieldName\\\":\\\"osdTestStandardPickListFormatted\\\",\\\"standardPickListName\\\":\\\"rentalStatusSP\\\",\\\"displayName\\\":\\\"Rental Status SP\\\",\\\"standardPickListScope\\\":\\\"STANDARD\\\",\\\"cloneAction\\\":\\\"CLONE\\\"}}},\\\"osdTestUrlList\\\":{\\\"tl_fieldType\\\":{\\\"fieldType\\\":\\\"rftUrl\\\",\\\"ftProperties\\\":{\\\"name\\\":\\\"osdTestUrlList\\\",\\\"displayName\\\":\\\"Url\\\",\\\"cloneAction\\\":\\\"CLONE\\\"}}}}}}}}\"}";

        GenericCloneEventHandlerRx.AdditionalInput additionalInput = new GenericCloneEventHandlerRx.AdditionalInput(new JsonObject(), new JsonObject());

        var rotSchemaWrapper = Json.decodeValueRelaxed(schema, ROTSchemaWrapper.class).get();

        Try<GenericTLObject> result = handler.cloneObject(mockContext, sourceObject, rotSchemaWrapper.getROTSchema(), additionalInput);

        assertTrue(result.isSuccess());
        GenericTLObject clonedObject = result.get();
        JsonObject clonedJson = JsonObject.mapFrom(clonedObject).get();

        JsonArray osdTestDeployedLocations = clonedJson.getJsonArray("osdTestDeployedLocations");
        assertNotNull(osdTestDeployedLocations);
        assertEquals(1, osdTestDeployedLocations.size());

        JsonObject deployedLocation = osdTestDeployedLocations.getJsonObject(0);
        assertNull(deployedLocation.getString("osdTestEmailList")); // Should be null due to DO_NOT_CLONE

        JsonArray siteAddressColl = deployedLocation.getJsonArray("osdTestSiteAddressColl");
        assertNotNull(siteAddressColl);
        assertFalse(siteAddressColl.isEmpty()); // Should be empty due to DO_NOT_CLONE
    }
    
    @Test
    public void testCheckApplyDefaultValueForDoNotCloneFields() {
        GenericCloneEventHandlerRx handler = new GenericCloneEventHandlerRx("test:foo:v1");
        String fieldName = "testField";
        String fieldType = "rftText";
        JsonObject localClonedObject = new JsonObject();
        JsonObject fieldTypeJson = new JsonObject()
                .put("defaultValue", "defaultText")
                .put("cloneAction", "DO_NOT_CLONE");
        handler.checkApplyDefaultValue(fieldName, fieldType, localClonedObject, fieldTypeJson);

        assertEquals("defaultText", localClonedObject.getString(fieldName));
    }
    
    @Test
    public void testCloneFieldForActionWithUserClonableField() {
        DnpContextRx mockContext = mock(DnpContextRx.class);
        when(mockContext.log()).thenReturn(spy(UnitTestUtils.createUnitTestLogger(getClass())));

        String fieldName = "userClonableField";
        String cloneAction = "USER_CLONABLE";
        RFTExtField fieldSchema = mock(RFTExtField.class);
        String fieldType = "rftText";
        JsonObject sourceObject = new JsonObject().put(fieldName, "sourceValue");
        JsonObject fieldsToClone = new JsonObject().put(fieldName, "");
        JsonObject localClonedObject = new JsonObject();

        GenericCloneEventHandlerRx handler = new GenericCloneEventHandlerRx("test:foo:v1");
        handler.cloneFieldForAction(mockContext, fieldName, cloneAction, fieldSchema, fieldType, sourceObject, fieldsToClone, localClonedObject);
        assertEquals("sourceValue", localClonedObject.getString(fieldName));
    }

    @Test
    public void testCloneObjectWithUserInputs() {
        DnpContextRx mockContext = mock(DnpContextRx.class);
        when(mockContext.log()).thenReturn(spy(UnitTestUtils.createUnitTestLogger(getClass())));
        String schemaJson = "{\"schema\":\"{\\\"id\\\":\\\"kernel-test:rot-testUserInput\\\",\\\"businessObjectTypeName\\\":\\\"testUserInputs\\\",\\\"businessObjectTypeDisplayName\\\":\\\"TLQE Test User Input\\\",\\\"businessObjectTypeKind\\\":\\\"Base\\\",\\\"businessObjectTypeScope\\\":\\\"Standard\\\",\\\"objectTypeSchemaVersion\\\":1,\\\"objectTypeSchemaSubversion\\\":1747226712125,\\\"objectTypePersisterEngine\\\":\\\"TLDB\\\",\\\"type\\\":\\\"object\\\",\\\"schemaType\\\":\\\"ROT\\\",\\\"objectType\\\":\\\"tlqe-page-manager-test:tlqeOsdTestActiveRentals\\\",\\\"objectTypeSchemaId\\\":\\\"tlqe-page-manager-test:tlqeOsdTestActiveRentals\\\",\\\"fields\\\":{\\\"data\\\":{\\\"osdRentedEquipmentsRftGroup\\\":{\\\"tl_fieldType\\\":{\\\"fieldType\\\":\\\"rftGroup\\\",\\\"ftProperties\\\":{\\\"name\\\":\\\"osdRentedEquipments\\\",\\\"typeDef\\\":\\\"osdTestRentalEquipmentRecordTypeDefinition\\\",\\\"displayName\\\":\\\"Rented Equipments\\\",\\\"cloneAction\\\":\\\"CLONE\\\"}},\\\"osdTestPercentUserInput\\\":{\\\"tl_fieldType\\\":{\\\"fieldType\\\":\\\"rftPercent\\\",\\\"ftProperties\\\":{\\\"isOverHundredAllowed\\\":false,\\\"isNegativeAllowed\\\":false,\\\"displayName\\\":\\\"Test percent SF not editable\\\",\\\"name\\\":\\\"osdTestPercent\\\",\\\"formattedFieldName\\\":\\\"osdTestPercentFormatted\\\",\\\"defaultDecimalValue\\\":50,\\\"isDecimal\\\":true,\\\"cloneAction\\\":\\\"USER_INPUT\\\"}}},\\\"osdTestPercentClone\\\":{\\\"tl_fieldType\\\":{\\\"fieldType\\\":\\\"rftPercent\\\",\\\"ftProperties\\\":{\\\"isOverHundredAllowed\\\":false,\\\"isNegativeAllowed\\\":false,\\\"displayName\\\":\\\"Test percent SF not editable\\\",\\\"name\\\":\\\"osdTestPercent\\\",\\\"formattedFieldName\\\":\\\"osdTestPercentFormatted\\\",\\\"defaultDecimalValue\\\":50,\\\"isDecimal\\\":true,\\\"cloneAction\\\":\\\"CLONE\\\"}}}},\\\"osdTestPercentUserInput\\\":{\\\"tl_fieldType\\\":{\\\"fieldType\\\":\\\"rftPercent\\\",\\\"ftProperties\\\":{\\\"isOverHundredAllowed\\\":false,\\\"isNegativeAllowed\\\":false,\\\"displayName\\\":\\\"Test percent SF not editable\\\",\\\"name\\\":\\\"osdTestPercent\\\",\\\"formattedFieldName\\\":\\\"osdTestPercentFormatted\\\",\\\"defaultDecimalValue\\\":50,\\\"isDecimal\\\":true,\\\"cloneAction\\\":\\\"USER_INPUT\\\"}}},\\\"tlqeOsdTestRentalEquipmentIdLBR\\\":{\\\"tl_fieldType\\\":{\\\"fieldType\\\":\\\"rftLookupByReference\\\",\\\"ftProperties\\\":{\\\"name\\\":\\\"tlqeOsdTestRentalEquipmentId\\\",\\\"formattedFieldName\\\":\\\"tlqeOsdTestRentalEquipmentIdFormatted\\\",\\\"typeaheadSearchByFields\\\":[\\\"data.osdTestName\\\"],\\\"cloneAction\\\":\\\"USER_CLONABLE\\\"}}},\\\"osdTestDateTimeNewClone\\\":{\\\"tl_fieldType\\\":{\\\"fieldType\\\":\\\"rftDateTime\\\",\\\"ftProperties\\\":{\\\"dateTimeFormat\\\":\\\"SHORT_FORMAT\\\",\\\"defaultValue\\\":\\\"{{NOW}}\\\",\\\"displayName\\\":\\\"Test DateTime SHORT_FORMAT SF\\\",\\\"timeFormat\\\":\\\"24_HOUR\\\",\\\"minSelectableDate\\\":\\\"{{NOW - 1 MONTHS}}\\\",\\\"name\\\":\\\"osdTestDateTimeNew1\\\",\\\"maxSelectableDate\\\":\\\"{{NOW + 2 MONTHS}}\\\",\\\"formattedFieldName\\\":\\\"osdTestDateTimeNew1Formatted\\\",\\\"cloneAction\\\":\\\"CLONE\\\"}}},\\\"osdTestStandardPickList\\\":{\\\"tl_fieldType\\\":{\\\"fieldType\\\":\\\"rftStandardPickList\\\",\\\"ftProperties\\\":{\\\"name\\\":\\\"osdTestStandardPickList\\\",\\\"formattedFieldName\\\":\\\"osdTestStandardPickListFormatted\\\",\\\"standardPickListName\\\":\\\"rentalStatusSP\\\",\\\"displayName\\\":\\\"Rental Status SP\\\",\\\"standardPickListScope\\\":\\\"STANDARD\\\",\\\"cloneAction\\\":\\\"DO_NOT_CLONE\\\"}}}}}}\"}";
        JsonObject sourceObject = new JsonObject()
            .put("data", new JsonObject()
                .put("osdTestPercentUserInput", 25.5)
                .put("tlqeOsdTestRentalEquipmentIdLBR", "sourceEquipmentId")
                .put("osdTestDateTimeNewClone", "2023-05-15T10:30:00Z")
                .put("osdTestStandardPickList", "ACTIVE")
            );

        ROTSchemaWrapper rotSchemaWrapper = Json.decodeValueRelaxed(schemaJson, ROTSchemaWrapper.class).get();

        JsonObject fieldInput = new JsonObject()
                .put("osdTestPercentUserInput", 75.0)
                .put("osdRentedEquipmentsRftGroup",
                        new JsonObject()
                                .put("osdTestPercentUserInput", 35.0));

        JsonObject fieldsToClone = new JsonObject()
                .put("tlqeOsdTestRentalEquipmentIdLBR", "");

        GenericCloneEventHandlerRx.AdditionalInput additionalInput =
            new GenericCloneEventHandlerRx.AdditionalInput(fieldInput, fieldsToClone);

        GenericCloneEventHandlerRx handler = new GenericCloneEventHandlerRx("test:foo:v1");
        Try<GenericTLObject> result = handler.cloneObject(mockContext, sourceObject, rotSchemaWrapper.getROTSchema(), additionalInput);

        assertTrue(result.isSuccess());
        GenericTLObject clonedObject = result.get();
        JsonObject clonedJson = JsonObject.mapFrom(clonedObject).get();

        assertEquals(75.0, clonedJson.getDouble("osdTestPercentUserInput"));
        assertEquals("sourceEquipmentId", clonedJson.getString("tlqeOsdTestRentalEquipmentIdLBR"));
        assertEquals("2023-05-15T10:30:00Z", clonedJson.getString("osdTestDateTimeNewClone"));
        assertEquals(35.0, clonedJson.getJsonObject("osdRentedEquipmentsRftGroup").getDouble("osdTestPercentUserInput"));
        assertFalse(clonedJson.containsKey("osdTestStandardPickList"));
    }

    @Test
    public void testParseAdditionalInputWithFieldsNotInSchema() {
        JsonObject fieldInput = new JsonObject()
                .put("osdTestUrl", "something@gmail.com")
                .put("osdRentedEquipments.osdTestPercent", 23);
        JsonArray fieldsToClone = new JsonArray()
                .add("osdTestStateSP")
                .add("osdRentedEquipments.tlqeOsdTestRentalEquipmentId")
                .add("osdRentedEquipments.dummy")
                .add("osdRentedEquipmentsRohan.*.somthingInCollection")
                .add("osdRentedEquipmentsRohan.*.somthingElseInCollection");

        var additionalInput = Json.encode(Map.of("fieldInput", fieldInput.toString(), "fieldsToClone", fieldsToClone.toString())).get();

        GenericTLObject event = new GenericTLObject();
        event.with("additionalInput", additionalInput);
        GenericCloneEventHandlerRx.AdditionalInput result = GenericCloneEventHandlerRx.parseAdditionalInput(mockContext, event).get();

        // Check fieldInput
        JsonObject resultFieldInput = result.getFieldInput();
        assertNotNull(resultFieldInput, "FieldInput should not be null");
        assertEquals("something@gmail.com", resultFieldInput.getString("osdTestUrl"), "osdTestUrl should match");
        assertEquals(23, resultFieldInput.getJsonObject("osdRentedEquipments")
                .getInteger("osdTestPercent"), "osdRentedEquipments.osdTestPercent should match");

        // Check fieldsToClone
        JsonObject resultFieldsToClone = result.getFieldsToClone();
        assertNotNull(resultFieldsToClone, "FieldsToClone should not be null");
        assertTrue(resultFieldsToClone.containsKey("osdTestStateSP"), "FieldsToClone should contain osdTestStateSP");
        assertTrue(resultFieldsToClone.getJsonObject("osdTestStateSP").isEmpty(), "osdTestStateSP value should be empty json object");
        assertTrue(resultFieldsToClone.containsKey("osdRentedEquipments"),
                "FieldsToClone should contain osdRentedEquipments.tlqeOsdTestRentalEquipmentId");
        var rentedEquips = resultFieldsToClone.getJsonObject("osdRentedEquipments");
        assertTrue(rentedEquips.containsKey("tlqeOsdTestRentalEquipmentId"),
                "osdRentedEquipments.tlqeOsdTestRentalEquipmentId value should be empty string");
        assertTrue(rentedEquips.containsKey("dummy"),
                "osdRentedEquipments.dummy value should be empty string");
    }

    @Test
    public void testParseAdditionalInputErrorParsing() {
        JsonObject fieldInput = new JsonObject()
                .put("osdTestUrl", "something@gmail.com")
                .put("osdRentedEquipments.osdTestPercent", 23);
        JsonArray fieldsToClone = new JsonArray()
                .add("osdTestStateSP")
                .add("osdRentedEquipments.tlqeOsdTestRentalEquipmentId")
                .add("osdRentedEquipments.dummy")
                .add("osdRentedEquipmentsRohan.*.somthingInCollection")
                .add("osdRentedEquipmentsRohan.*.somthingElseInCollection");

        var additionalInput = Json.encode(Map.of("fieldInput", fieldInput, "fieldsToClone", fieldsToClone)).get();

        GenericTLObject event = new GenericTLObject();
        event.with("additionalInput", additionalInput);
        assertTrue(GenericCloneEventHandlerRx.parseAdditionalInput(mockContext, event).isFailure());
    }

    private static boolean validateResultFromClone(GenericTLObject result) {
        var resultJsonObj = JsonObject.mapFrom(result).get();
        JsonArray createdArr = resultJsonObj.getJsonArray("created");
        assertNotNull(createdArr, "Created array should not be null");
        assertEquals(1, createdArr.size(), "Created array should have one element");

        JsonObject createdObj = createdArr.getJsonObject(0);
        assertNotNull(createdObj, "Created object should not be null");
        assertEquals("createdObjectId", createdObj.getString("id"), "ID should match");
        assertEquals("foo", createdObj.getString("objectTypeName"), "Object type name should match");
        assertEquals(1, createdObj.getInteger("dataVersion"), "Data version should be 1");
        assertEquals("MutateOperationResultEntryTypeDef", createdObj.getString("__typename"), "Typename should match");
        return true;
    }
}