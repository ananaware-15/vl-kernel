package com.tracelink.dnp.sdk.context.worldview;


import com.tracelink.dnp.sdk.context.worldview.rx.S3ClientRxImpl;
import com.tracelink.dnp.sdk.context.worldview.rx.S3ClientRxImplTest;
import com.tracelink.dnp.sdk.metrics.DefaultMetricRegistry;
import com.tracelink.dnp.utils.parser.JsonObject;

import org.junit.BeforeClass;
import org.junit.Ignore;
import org.junit.Test;
import org.powermock.core.classloader.annotations.PrepareForTest;

import java.util.HashMap;
import java.util.concurrent.atomic.AtomicBoolean;

/**
 * Tests for the S3ClientRxImpl class
 */
@PrepareForTest({DefaultMetricRegistry.class})
public class BaseS3ClientTest extends S3ClientRxImplTest {

    static S3ClientRxImpl s3ClientRxUnderTest;

    @BeforeClass
    public static void createS3ClientRxImpl() throws Exception {
       // S3ClientRxImplTest.createS3ClientUnderTest();
        s3ClientRxUnderTest = S3ClientRxImplTest.getS3ClientRxImpl();
    }

    public void testPutObjectAsInputStreamInternal() {
    }

    public void testUploadModeledObjectAsInputStreamInternal() {
    }

    @Test
    public void testTransformMetadataWithUpdate() throws Exception {

        String jsonObjectFromStoreStr = "{\n"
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

        String newJsonObjectStr = "{\n"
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
        HashMap<String,String> metadata = new HashMap<String,String>();
        AtomicBoolean processNetworkIdExistsInSchema = new AtomicBoolean(true);
        String keyRelative = " dummyKey";
        var transformedMap = s3ClientRxUnderTest.transformMetadata(metadata, processNetworkIdExistsInSchema, newJsonObject, jsonObjectFromStore, true, keyRelative);
    }

    public void testTransformMetadataWithoutUpdate() {
    }

    }

