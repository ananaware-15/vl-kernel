package com.tracelink.dnp.sdk.utils;

import com.tracelink.dnp.adminutils.workflow.TransactionProcessStatus;
import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.sdk.context.worldview.utils.S3Utils;
import com.tracelink.dnp.sdk.mpf.utils.MPFBaseUtil;
import com.tracelink.dnp.sdk.mpf.utils.MPFS3HelperTest;
import com.tracelink.dnp.utils.parser.JsonObject;
import com.tracelink.wv.utils.common.util.json.JsonAttributes;

import org.apache.commons.lang.StringUtils;
import org.junit.AfterClass;
import org.junit.Before;
import org.junit.BeforeClass;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.junit.runners.BlockJUnit4ClassRunner;
import org.powermock.core.classloader.annotations.PowerMockIgnore;
import org.powermock.core.classloader.annotations.PrepareForTest;
import org.powermock.modules.junit4.PowerMockRunner;
import org.powermock.modules.junit4.PowerMockRunnerDelegate;

import java.util.HashMap;
import java.util.Map;
import java.util.concurrent.atomic.AtomicBoolean;

import io.reactivex.Single;
import software.amazon.awssdk.core.ResponseBytes;
import software.amazon.awssdk.services.s3.model.GetObjectResponse;

import static org.mockito.Mockito.spy;

/**
 * Created by jlamendola on 05Jun2024
 */
@RunWith(PowerMockRunner.class)
@PowerMockRunnerDelegate(BlockJUnit4ClassRunner.class)
@PowerMockIgnore({"javax.management.*", "javax.net.ssl.*", "javax.xml.*", "com.sun.org.apache.xerces.*", "org.xml.*"})
@PrepareForTest({ContextLogger.class})
public class TestS3Utils {
    private static ContextLogger contextLogger;

    @BeforeClass
    public static void beforeAll() {
        System.out.println("*************************************************************");
        System.out.println("**** Begin Test " + TestS3Utils.class);
        System.out.println("**** Any warning and errors after this point are expected");
        System.out.println("*************************************************************");
    }

    @AfterClass
    public static void afterAll() {
        System.out.println("*************************************************************");
        System.out.println("**** End Test " + TestS3Utils.class);
        System.out.println("*************************************************************");
    }

    @Before
    public void beforeEach() throws Exception {
        contextLogger = spy(ContextLogger.class);
    }

    @Test
    public void testConvertGetResponseToJsonObject() {
        ResponseBytes<GetObjectResponse> object = createMockGetObjectResponse(getTestObject(), "1", getMetaData());
        Single.fromCallable(() -> S3Utils.convertGetResponseToJsonObject(contextLogger, object))
                .doOnSuccess(response -> System.out.println("Retrieved Json Object"))
                .doOnError(response -> System.out.println("Did not retrieve Json Object"))
                .test()
                .assertNoErrors()
                .assertValue(response -> StringUtils.equals("02153c00-614e-498c-a6d9-9ec03b6079c2",
                        response.getString(JsonAttributes.ID)))
                .assertValue(response -> StringUtils.equals("ea8d8950-f922-11ea-a12a-0242ac110009",
                        response.getString(JsonAttributes.LAST_UPDATED_BY_USER_ID)))
                .assertValue(response -> 1717180299845L == response.getLong(JsonAttributes.LAST_UPDATE_DATE))
                .assertValue(response -> StringUtils.equals("ea8d8950-f922-11ea-a12a-0242ac110009",
                        response.getString(JsonAttributes.CREATED_BY_USER_ID)))
                .assertValue(response -> 1715708393253L == response.getLong(JsonAttributes.CREATION_DATE))
                .assertValue(response -> StringUtils.equals("original",
                        response.getString(JsonAttributes.WORKFLOW_BASE_STATE)))
                .assertValue(response -> StringUtils.equals("b2db5557-41c8-499a-90a3-6736294a2e18",
                        response.getString(JsonAttributes.OWNER_ID)))
                .assertValue(response -> StringUtils.equals("b2db5557-41c8-499a-90a3-6736294a2e18",
                        response.getString(JsonAttributes.CONTEXTUAL_OWNER_ID)))
                .assertValue(response -> 5 == response.getInteger(JsonAttributes.DATA_VERSION))
                .assertValue(response -> 1 == response.getInteger(JsonAttributes.SCHEMA_VERSION))
                .assertValue(response -> StringUtils.equals("test-workflow-js:tlqeStaticBaseTransactionDocumentJs",
                        response.getString(JsonAttributes.OBJECT_TYPE)))
                .assertValue(response -> StringUtils.equals("test-workflow-js:tlqeStaticBaseTransactionDocumentJs",
                        response.getString(JsonAttributes.SCHEMA_ID)))
                .assertValue(response -> StringUtils.equals(TransactionProcessStatus.SUBMITTED.toString(),
                        response.at(JsonAttributes.TRANSACTION_DETAILS, JsonObject.class).getString(JsonAttributes.PROCESS_STATUS)))
                .assertValue(response -> StringUtils.equals("the departed",
                        response.getJsonObject(JsonAttributes.DATA).getString("testDocumentName")));
    }

    @Test
    public void testExtractMetadataFromJsonObject() {
        ResponseBytes<GetObjectResponse> object = createMockGetObjectResponse(getTestObject(), "1", getMetaData());
        JsonObject converted = S3Utils.convertGetResponseToJsonObject(contextLogger, object);
        Single.fromCallable(() -> {
                    Map<String, String> metadata = S3Utils.extractMetadataFromJsonObject(converted);
                    return S3Utils.transformMetadata(contextLogger, metadata, new AtomicBoolean(false),
                            new AtomicBoolean(true),
                            converted, converted, true, "",
                            "b2db5557-41c8-499a-90a3-6736294a2e18", "b2db5557-41c8-499a-90a3-6736294a2e18",
                            "", "ea8d8950-f922-11ea-a12a-0242ac110009");
                })
                .doOnSuccess(response -> System.out.println("Retrieved Json Object"))
                .doOnError(response -> System.out.println("Did not retrieve Json Object"))
                .test()
                .assertNoErrors()
                .assertValue(map -> {
                    map.remove("last_updated_date_time");
                    map.remove("current_state");
                    Map<String, String> metadata = getMetaData();
                    metadata.remove("last_updated_date_time");
                    return map.equals(metadata);
                });
    }

    private String getTestObject() {
        return "{\n"
                + "\t\t\"transactionDetails\": {\n"
                + "\t\t\t\"processStatus\": \"SUBMITTED\"\n"
                + "\t\t},"
                + "\t\t\"schemaId\": \"test-workflow-js:tlqeStaticBaseTransactionDocumentJs\","
                + "\t\t\"data\": {\n"
                + "\t\t\t\"testDocumentType\": \"Import\",\n"
                + "\t\t\t\"testDocumentName\": \"the departed\",\n"
                + "\t\t\t\"testDocumentTitle\": \"Do Import Stuff With This\"\n"
                + "\t\t}\n"
                + "\t}";
    }

    private Map<String, String> getMetaData() {
        Map<String, String> map = new HashMap<>();
        map.put("created_by_user_id", "ea8d8950-f922-11ea-a12a-0242ac110009");
        map.put("last_updated_by_user_id", "ea8d8950-f922-11ea-a12a-0242ac110009");
        map.put("schema-schema_id", "test-workflow-js:tlqeStaticBaseTransactionDocumentJs");
        map.put("schema-current_base_state", "original");
        map.put("schema-schema_version", "1");
        map.put("last_updated_date_time", "1717180299845");
        map.put("schema-object_type", "test-workflow-js:tlqeStaticBaseTransactionDocumentJs");
        map.put("schema-transaction_details", "{\"processStatus\":\"SUBMITTED\"}");
        map.put("creation_date_time", "1715708393253");
        map.put("contextual_owner_id", "b2db5557-41c8-499a-90a3-6736294a2e18");
        map.put("schema-id", "02153c00-614e-498c-a6d9-9ec03b6079c2");
        map.put("owner_id", "b2db5557-41c8-499a-90a3-6736294a2e18");
        map.put("schema-data_version", "5");
        return map;
    }

    public static ResponseBytes<GetObjectResponse> createMockGetObjectResponse(
            String responseString, String versionId, Map<String, String> metadata) {
        GetObjectResponse response = GetObjectResponse.builder().versionId(versionId)
                .metadata(metadata).build();
        return ResponseBytes.fromByteArray(response, responseString.getBytes());
    }
}
