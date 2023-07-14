package com.tracelink.dnp.sdk.context.worldview;


import com.fasterxml.jackson.core.JsonFactory;
import com.fasterxml.jackson.core.JsonGenerator;
import com.fasterxml.jackson.core.JsonParser;
import com.tracelink.dnp.sdk.context.worldview.rx.S3ClientRxImpl;
import com.tracelink.dnp.sdk.context.worldview.rx.S3ClientRxImplTest;
import com.tracelink.dnp.sdk.metrics.DefaultMetricRegistry;
import com.tracelink.dnp.utils.parser.JsonObject;

import org.junit.Assert;
import org.junit.BeforeClass;
import org.junit.Ignore;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.junit.runners.Suite;
import org.powermock.api.mockito.PowerMockito;
import org.powermock.core.classloader.annotations.PrepareForTest;
import org.powermock.modules.junit4.PowerMockRunner;

import java.io.ByteArrayOutputStream;
import java.io.File;
import java.io.FileInputStream;
import java.io.IOException;
import java.io.InputStream;
import java.lang.reflect.InvocationTargetException;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Set;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;

import io.reactivex.Single;
import software.amazon.awssdk.services.s3.model.CompletedPart;

/**
 * Tests for the BaseS3Client
 */
@PrepareForTest({DefaultMetricRegistry.class})
@RunWith(PowerMockRunner.class)
@Ignore("Ignored until localstack can run on cluster - TLNK-18542")
public class BaseS3ClientTest extends S3ClientRxImplTest{

    static S3ClientRxImpl s3ClientRxUnderTest;

    @BeforeClass
    public static void createS3ClientRxImpl() throws Exception {
        s3ClientRxUnderTest = S3ClientRxImplTest.getS3ClientRxImpl();
    }

    @Test(expected = InvocationTargetException.class)
    public void testIterateJsonParserWithSimpleText()
            throws InvocationTargetException, IllegalAccessException, IOException {
        BaseS3Client baseS3ClientSpy = PowerMockito.spy(s3ClientRxUnderTest);
        var factory = new JsonFactory();
        File file = new File("src/test/resources/s3/data/simple-text.txt");
        InputStream inputStream = new FileInputStream(file);
        var jsonParser = factory.createParser(inputStream);
        var nestingLevel = Long.valueOf(0);
        var isDataNodePresent = false;
        var prevFieldName = "";
        var modifiedDataBuffer = new ByteArrayOutputStream();
        var jsonGenerator = factory.createGenerator(modifiedDataBuffer);
        HashMap<String, String> metedata = new HashMap<String, String>();
        String bucketName = "bucket-name";
        String objectKey = "objectKey";
        final int[] partNumber = {1};
        List<CompletedPart> completedParts = new ArrayList<>();
        AtomicReference<String> uploadId = new AtomicReference<>("");
        String processNetworkId = "dummy-processNetworkId";
        Set<String> validMetadataFields = new HashSet<String>(
                List.of(OWNER_ID,
                        BaseWorldviewClient.CONTEXTUAL_OWNER_ID,
                        BaseWorldviewClient.PARTNER_NETWORK_NODE_ID,
                        BaseWorldviewClient.PROCESS_NETWORK_ID,
                        BaseWorldviewClient.SCHEMA_ID,
                        BaseWorldviewClient.SCHEMA_VERSION,
                        LAST_UPDATED_BY_USER_ID,
                        LAST_UPDATED_DATE_TIME,
                        CREATION_DATE_TIME,
                        CREATED_BY_USER_ID,
                        BaseWorldviewClient.OBJECT_TYPE));
        // Invoke the private method and capture its result
        PowerMockito.method(BaseS3Client.class, "iterateJsonParser", JsonParser.class,
                JsonGenerator.class,
                Long.class, Boolean.class, ByteArrayOutputStream.class, String.class, HashMap.class,
                String.class, String.class, int[].class, List.class, AtomicReference.class,
                String.class, Set.class
        ).invoke(baseS3ClientSpy, jsonParser, jsonGenerator, nestingLevel, isDataNodePresent,
                modifiedDataBuffer, prevFieldName, metedata, bucketName, objectKey, partNumber,
                completedParts, uploadId, processNetworkId, validMetadataFields);
        String expected =
                "{\"schemaId\":\"s3qa-test:s3ClientTest\",\"schemaVersion\":3,\"id\":\"xyz\","
                        + "\"createdByUserId\":\"ujjvalkharma\",\"creationDateTime\":123,\"data\":{\"tlqeS3testOrderName\""
                        + ":\"orblahstevblahOnline\",\"ClientDetails\":{\"zipCode\":1000}},\"version\":3,\"ownerId\":\"tracelink\"}";
        Assert.assertEquals(expected, modifiedDataBuffer.toString());
    }

    @Test
    public void testIterateJsonParserWithSmallJson()
            throws InvocationTargetException, IllegalAccessException, IOException {
        BaseS3Client baseS3ClientSpy = PowerMockito.spy(s3ClientRxUnderTest);
        var factory = new JsonFactory();
        File file = new File("src/test/resources/s3/data/small-data.json");
        InputStream inputStream = new FileInputStream(file);
        var jsonParser = factory.createParser(inputStream);
        var nestingLevel = Long.valueOf(0);
        var isDataNodePresent = false;
        var prevFieldName = "";
        var modifiedDataBuffer = new ByteArrayOutputStream();
        var jsonGenerator = factory.createGenerator(modifiedDataBuffer);
        HashMap<String, String> metedata = new HashMap<String, String>();
        String bucketName = "bucket-name";
        String objectKey = "objectKey";
        final int[] partNumber = {1};
        List<CompletedPart> completedParts = new ArrayList<>();
        AtomicReference<String> uploadId = new AtomicReference<>("");
        String processNetworkId = "dummy-processNetworkId";
        Set<String> validMetadataFields = new HashSet<String>(
                List.of(OWNER_ID,
                        BaseWorldviewClient.CONTEXTUAL_OWNER_ID,
                        BaseWorldviewClient.PARTNER_NETWORK_NODE_ID,
                        BaseWorldviewClient.PROCESS_NETWORK_ID,
                        BaseWorldviewClient.SCHEMA_ID,
                        BaseWorldviewClient.SCHEMA_VERSION,
                        LAST_UPDATED_BY_USER_ID,
                        LAST_UPDATED_DATE_TIME,
                        CREATION_DATE_TIME,
                        CREATED_BY_USER_ID,
                        BaseWorldviewClient.OBJECT_TYPE));
        // Invoke the private method and capture its result
        PowerMockito.method(BaseS3Client.class, "iterateJsonParser", JsonParser.class,
                JsonGenerator.class,
                Long.class, Boolean.class, ByteArrayOutputStream.class, String.class, HashMap.class,
                String.class, String.class, int[].class, List.class, AtomicReference.class,
                String.class, Set.class
        ).invoke(baseS3ClientSpy, jsonParser, jsonGenerator, nestingLevel, isDataNodePresent,
                modifiedDataBuffer, prevFieldName, metedata, bucketName, objectKey, partNumber,
                completedParts, uploadId, processNetworkId, validMetadataFields);
        String expectedModifiedBuffer =
                "{\"schemaId\":\"s3qa-test:s3ClientTest\",\"schemaVersion\":3,\"id\":\"xyz\","
                        + "\"createdByUserId\":\"ujjvalkharma\",\"creationDateTime\":123,\"data\":{\"tlqeS3testOrderName\":"
                        + "\"orblahstevblahOnline\",\"ClientDetails\":{\"zipCode\":1000}},\"version\":3,\"ownerId\":\"tracelink\"}";
        String expectedMetadata =
                "{createdByUserId=ujjvalkharma, schemaVersion=3, schemaId=s3qa-test:s3ClientTest,"
                        + " id=xyz, version=27c47d4d-23bc-4afe-aad5-ee5fa4bd7f11, creationDateTime=123}";
        Assert.assertEquals(expectedModifiedBuffer, modifiedDataBuffer.toString());
        Assert.assertEquals(expectedMetadata, modifiedDataBuffer.toString());
    }


    @Test
    public void testTransformMetadataWithUpdate() throws Exception {

        var jsonObjectFromStoreStr = "{\n"
                + "\t\"schemaId\": \"s3qa-test:s3ClientTest\",\n"
                + "\t\"schemaVersion\": 3,\n"
                + "\t\"id\": \"xyz\",\n"
                + "\t\"createdByUserId\" : \"ujjvalkharma\",\n"
                + "\t\"creationDateTime\" : 123,\n"
                + "\t\"data\": {\n"
                + "\t\t\"tlqeS3testOrderName\": \"orblahstevblahOnline\",\n"
                + "\t\t\"ClientDetails\": {\n"
                + "\t\t\t\"zipCode\": 1000\n"
                + "\t\t}\n"
                + "\t},\n"
                + "\t\"version\": 3,\n"
                + "\t\"ownerId\": \"27c47d4d-23bc-4afe-aad5-ee5fa4bd7f11\"\n"
                + "}";

        var newJsonObjectStr = "{\n"
                + "\t\"schemaId\": \"s3qa-test:s3ClientTest\",\n"
                + "\t\"schemaVersion\": 3,\n"
                + "\t\"id\": \"xyz\",\n"
                + "\t\"data\": {\n"
                + "\t\t\"tlqeS3testOrderName\": \"orblahstevblahOnline\",\n"
                + "\t\t\"ClientDetails\": {\n"
                + "\t\t\t\"zipCode\": 1000\n"
                + "\t\t}\n"
                + "\t},\n"
                + "\t\"version\": 3,\n"
                + "\t\"ownerId\": \"27c47d4d-23bc-4afe-aad5-ee5fa4bd7f11\"\n"
                + "}";

        var jsonObjectFromStore = JsonObject.fromJson(jsonObjectFromStoreStr).get();
        var newJsonObject = JsonObject.fromJson(newJsonObjectStr).get();
        var metadata = new HashMap<String, String>();
        var processNetworkIdExistsInSchema = new AtomicBoolean(true);
        var keyRelative = " dummyKey";
        var transformedMap = s3ClientRxUnderTest
                .transformMetadata(metadata, processNetworkIdExistsInSchema, newJsonObject,
                        jsonObjectFromStore, true, keyRelative);
        Assert.assertEquals(6, transformedMap.size());
        Assert.assertEquals("ujjvalkharma", transformedMap.get("created_by_user_id"));
        Assert.assertEquals("ujjvalkharma", transformedMap.get("last_updated_by_user_id"));
        Assert.assertEquals("123", transformedMap.get("creation_date_time"));
        Assert.assertEquals("contextualOwnerId", transformedMap.get("contextual_owner_id"));
    }

}

