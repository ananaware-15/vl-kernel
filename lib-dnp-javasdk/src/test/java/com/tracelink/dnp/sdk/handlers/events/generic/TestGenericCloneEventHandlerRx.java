package com.tracelink.dnp.sdk.handlers.events.generic;

import com.fasterxml.jackson.databind.DeserializationFeature;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.tracelink.dnp.adminutils.redis.*;
import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.api.context.solution.SolutionClient;
import com.tracelink.dnp.sdk.config.MPFConfigRetriever;
import com.tracelink.dnp.sdk.utils.EventUtils;
import com.tracelink.dnp.utils.ResourceUtils;
import io.reactivex.Single;
import io.vertx.reactivex.core.Vertx;
import org.junit.Before;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.junit.runners.BlockJUnit4ClassRunner;
import org.mockito.ArgumentCaptor;
import org.mockito.Mock;
import org.mockito.Mockito;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.anyList;

import com.tracelink.dnp.api.context.rx.DnpContextRx;
import com.tracelink.dnp.sdk.models.GenericTLObject;
import com.tracelink.dnp.sdk.models.rot.*;
import com.tracelink.dnp.utils.parser.Json;
import com.tracelink.dnp.utils.parser.JsonArray;
import com.tracelink.dnp.utils.parser.JsonObject;
import io.reactivex.observers.TestObserver;
import org.powermock.api.mockito.PowerMockito;
import org.powermock.core.classloader.annotations.PowerMockIgnore;
import org.powermock.core.classloader.annotations.PrepareForTest;
import org.powermock.modules.junit4.PowerMockRunner;
import org.powermock.modules.junit4.PowerMockRunnerDelegate;

import java.util.Collections;
import java.util.HashMap;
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

    @Before
    public void beforeEach() {
        mockContext = mock(DnpContextRx.class);
        when(mockContext.log()).thenReturn(contextLogger);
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

        GenericTLObject event = new GenericTLObject()
                .with("id", "sourceId");
        ROTSchemaWrapper rotSchemaWrapper = getRotSchemaWrapper();
        var jsonSchemaFilePath = "rotschema/rotSchemaCollection.json";
        ObjectMapper objectMapper = new ObjectMapper();
        objectMapper.configure(DeserializationFeature.FAIL_ON_UNKNOWN_PROPERTIES, false);
        String subTypeROTSchema = ResourceUtils.loadResource(jsonSchemaFilePath);
        when(redisClient.rxGetMultiHashFieldValue(anyString(), anyList(), any()))
                .thenReturn(Single.just(Collections.singletonMap("test:foo", subTypeROTSchema)));

        var objectInstance = "{\n" +
                "  \"createdByUser\": {\n" +
                "    \"givenName\": \"John\",\n" +
                "    \"surname\": \"Doe\"\n" +
                "  },\n" +
                "  \"creationDateTime\": \"2023-06-01T10:30:00Z\",\n" +
                "  \"lastUpdatedByUser\": {\n" +
                "    \"givenName\": \"Jane\",\n" +
                "    \"surname\": \"Smith\"\n" +
                "  },\n" +
                "  \"lastUpdatedDateTime\": \"2023-06-02T14:45:00Z\",\n" +
                "  \"currentBaseState\": \"Active\",\n" +
                "  \"currentSubState\": \"InProgress\",\n" +
                "  \"data\": {\n" +
                "    \"profileURL\": \"https://example.com/profile/12345\",\n" +
                "    \"highestLevelEducation\": \"Some College\",\n" +
                "    \"ext_designation\": \"Software Engineer\",\n" +
                "    \"dateOfBirth\": \"1990-05-15T00:00:00Z\",\n" +
                "    \"emailId\": \"johndoe@example.com\",\n" +
                "    \"salary\": 5678.9012,\n" +
                "    \"ext_hobbies\": [\"READING\", \"TREKING\"],\n" +
                "    \"isDeveloper\": true,\n" +
                "    \"qualification\": {\n" +
                "      \"qualificationDetails\": {\n" +
                "        \"difficultyLevel\": \"MEDIUM\"\n" +
                "      },\n" +
                "      \"ext_certifiedFrom\": \"BOSTON\",\n" +
                "      \"contactEmail\": \"cert@example.com\",\n" +
                "      \"difficultyLevel\": \"HARD\",\n" +
                "      \"isCertified\": true,\n" +
                "      \"qualificationDescription\": \"Bachelor's degree in Computer Science\",\n" +
                "      \"ext_courses\": [\"MDM\", \"CN\"],\n" +
                "      \"CGPA\": 8.5,\n" +
                "      \"qualificationName\": \"BSc\",\n" +
                "      \"institutionWebsite\": \"https://university.edu\",\n" +
                "      \"ext_certificationDetails\": \"Certified in Advanced Programming\",\n" +
                "      \"completionPercentage\": 100,\n" +
                "      \"graduationDate\": \"2023-06-15\",\n" +
                "      \"grade\": \"DISTINCTION\"\n" +
                "    },\n" +
                "    \"yearsOfExperience\": 5.5,\n" +
                "    \"rateYourself\": \"8\",\n" +
                "    \"name\": \"johndoe\",\n" +
                "    \"isBackendDeveloper\": true,\n" +
                "    \"ext_dept\": \"Engineering\",\n" +
                "    \"salaryHike\": 10,\n" +
                "    \"resume\": {\n" +
                "      \"fileName\": \"john_doe_resume.pdf\",\n" +
                "      \"fileSize\": 1024,\n" +
                "      \"mimeType\": \"application/pdf\"\n" +
                "    },\n" +
                "    \"photo\": {\n" +
                "      \"fileName\": \"john_doe_photo.jpg\",\n" +
                "      \"fileSize\": 512,\n" +
                "      \"mimeType\": \"image/jpeg\"\n" +
                "    },\n" +
                "    \"homeAddress\": \"123 Main St, Anytown, USA\",\n" +
                "    \"certifications\": [\n" +
                "      {\n" +
                "        \"trainingDetails\": {\n" +
                "          \"feedback\": {\n" +
                "            \"feedbackComments\": \"Great course!\",\n" +
                "            \"courseRating\": \"9\",\n" +
                "            \"suggestions\": [\"More hands-on exercises\", \"Longer duration\"]\n" +
                "          },\n" +
                "          \"courseDurationHours\": 40,\n" +
                "          \"courseContent\": [\"Java\", \"Spring\", \"Hibernate\"],\n" +
                "          \"instructors\": [\n" +
                "            {\n" +
                "              \"instructorsName\": \"Alice\",\n" +
                "              \"instructorsEmail\": \"alice@example.com\",\n" +
                "              \"expertiseAreas\": [\"Java\", \"Spring\"]\n" +
                "            }\n" +
                "          ]\n" +
                "        },\n" +
                "        \"projects\": [\n" +
                "          {\n" +
                "            \"ext_projectStatus\": \"Completed\",\n" +
                "            \"teamSize\": 5,\n" +
                "            \"ext_projectCertificate\": {\n" +
                "              \"fileName\": \"project_cert.pdf\",\n" +
                "              \"fileSize\": 256,\n" +
                "              \"mimeType\": \"application/pdf\"\n" +
                "            },\n" +
                "            \"technologiesUsed\": [\"Java\", \"Spring\", \"MySQL\"],\n" +
                "            \"projectName\": \"E-commerce Platform\",\n" +
                "            \"ext_typeDefTextArea\": \"customprojectdescription\",\n" +
                "            \"ext_projectOutcome\": [\"Increased sales by 20%\"]\n" +
                "          }\n" +
                "        ],\n" +
                "        \"certificationName\": \"Java Developer Certification\",\n" +
                "        \"credentialId\": 12345\n" +
                "      }\n" +
                "    ]\n" +
                "  }\n" +
                "}";
        when(wvClientRx.read(anyString(), anyString()))
                .thenReturn(Single.just(objectInstance));
        when(wvClientRx.create(anyString(), anyString())).thenReturn(Single.just("newId"));

        // Set up the handler
        handler = new GenericCloneEventHandlerRx(dataObject);

        // Execute the method
        TestObserver<GenericTLObject> testObserver = handler.processEvent(mockContext, event)
                .test();

        // Verify the result
        testObserver.assertComplete()
                .assertNoErrors()
                .assertValue(result -> {
                    assertEquals("newId", result.get("id"));
                    return true;
                });
    }

    private ROTSchemaWrapper getRotSchemaWrapper() {
        // Mock source object
        JsonObject sourceObject = new JsonObject()
                .put("simpleField", "value")
                .put("groupField", new JsonObject()
                        .put("nestedSimpleField", "nestedValue")
                        .put("nestedCollection", new JsonArray()
                                .add(new JsonObject().put("item", "1"))
                                .add(new JsonObject().put("item", "2"))))
                .put("collectionField", new JsonArray()
                        .add(new JsonObject().put("collectionItem", "A"))
                        .add(new JsonObject().put("collectionItem", "B")));

        // Mock ROT schema
        ROTSchemaWrapper rotSchemaWrapper = new ROTSchemaWrapper();
        ROTSchema rotSchema = new ROTSchema();
        ROTFields rotFields = new ROTFields();
        Map<String, RFTExtField> fieldsMap = new HashMap<>();

        // Simple field
        RFTExtField simpleField = createRFTExtField("simpleField", "CLONE");
        fieldsMap.put("simpleField", simpleField);

        // Group field
        RFTExtField groupField = createRFTExtField("rftGroup", "CLONE");
        Map<String, RFTExtField> groupFieldsMap = new HashMap<>();
        groupFieldsMap.put("nestedSimpleField", createRFTExtField("nestedSimpleField", "USER_INPUT"));
        groupFieldsMap.put("nestedCollection", createRFTExtField("rftCollection", "USER_CLONABLE"));
        groupField.setFields(groupFieldsMap);
        fieldsMap.put("groupField", groupField);

        // Collection field
        RFTExtField collectionField = createRFTExtField("rftCollection", "CLONE");
        Map<String, RFTExtField> collectionItemMap = new HashMap<>();
        collectionItemMap.put("collectionItem", createRFTExtField("collectionItem", "CLONE"));
        collectionField.setFields(collectionItemMap);
        fieldsMap.put("collectionField", collectionField);

        rotFields.setData(fieldsMap);
        rotSchema.setROTFields(rotFields);
        rotSchemaWrapper.setSchema(rotSchema);
        return rotSchemaWrapper;
    }

    private RFTExtField createRFTExtField(String fieldType, String cloneAction) {
        RFTExtField field = new RFTExtField();
        TLFieldType tlFieldType = new TLFieldType();
        tlFieldType.setFieldType(fieldType);
        FtProperties ftProperties = new FtProperties();
        ftProperties.setCloneAction(cloneAction);
        tlFieldType.setFtProperties(ftProperties);
        field.setTlFieldType(tlFieldType);
        return field;
    }
}