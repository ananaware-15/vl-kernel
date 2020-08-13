package com.tracelink.dnp.sdk.context.worldview;

import com.tracelink.dnp.api.context.headers.EventHeaders;
import com.tracelink.dnp.api.context.worldview.s3.S3Options;
import com.tracelink.dnp.api.context.worldview.tldb.S3TypeEnum;
import com.tracelink.dnp.sdk.context.worldview.common.S3MetricRegistry;
import com.tracelink.dnp.utils.functional.Try;
import com.tracelink.dnp.utils.parser.JsonObject;
import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.MeterRegistry;
import io.vertx.micrometer.MicrometerMetricsOptions;
import io.vertx.micrometer.backends.BackendRegistries;
import org.junit.Assert;
import org.junit.Before;
import org.junit.BeforeClass;
import org.junit.Test;
import org.mockito.Mock;
import org.mockito.Mockito;
import software.amazon.awssdk.services.s3.model.*;

import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.util.*;

import static org.junit.Assert.assertTrue;

/**
 * Tests for the S3ClientImpl class
 */
public class S3ClientImplTest extends S3ClientTestBase {
    static S3ClientImpl s3ClientUnderTest;
    static String appName = "s3ClientApp-Tester";
    static String dataspace = "default";

    private static MeterRegistry registry;
    @Mock
    private S3Options s3OptionsMock = Mockito.mock(S3Options.class);

    /**
     * Create the s3Client to be tested
     */
    @BeforeClass
    public static void createS3ClientUnderTest() {
        registry = Mockito.mock(MeterRegistry.class);
        MicrometerMetricsOptions options = new MicrometerMetricsOptions(); //(MicrometerMetricsOptions.class);
        BackendRegistries.setupBackend(options);

        EventHeaders eventHeadersMock = Mockito.mock(EventHeaders.class);
        Mockito.when(eventHeadersMock.appName()).thenReturn(appName);
        Mockito.when(eventHeadersMock.dataSpace()).thenReturn(dataspace);

        // init s3 metric registry
        S3MetricRegistry s3MetricRegistry =
                new S3MetricRegistry(S3ClientImpl.class, appName);

        // init schemas for app
        Map<String, String> appSchemas = new HashMap<>();

        s3ClientUnderTest = new S3ClientImpl(eventHeadersMock, awsClientConfiguration, awsS3Client, awsAsyncS3Client, appSchemas, s3MetricRegistry, contextLogger);
    }

    @Test
    public void testPutAndGetJsonObject() throws Exception {
        JsonObject jsonObject = new JsonObject();
        jsonObject.put("my-test", "my-value");
        Try<PutObjectResponse> response = s3ClientUnderTest.putObject(S3TypeEnum.DYNAMIC, testName.getMethodName(), jsonObject, s3OptionsMock);
        Assert.assertTrue("putObject failed with a non-true response", response.isSuccess());

        Try<JsonObject> result = s3ClientUnderTest.getObject(S3TypeEnum.DYNAMIC, testName.getMethodName());
        JsonObject resultingJsonObject = result.get().getJsonObject("data");
        Assert.assertTrue(jsonObject.equals(resultingJsonObject));
    }

    @Test
    public void testGetMetadata() throws Exception {
        JsonObject jsonObject = new JsonObject();
        jsonObject.put("my-test", "my-value");
        S3Options.Builder builder = S3Options.builder();
        HashMap<String, String> map = new HashMap();
        map.put("option1", "option1_value");
        S3Options options = builder.withMetadata(map).build();
        Try<PutObjectResponse> response = s3ClientUnderTest.putObject(S3TypeEnum.DYNAMIC, testName.getMethodName(), jsonObject, options);
        Assert.assertTrue("putObject failed with a non-true response", response.isSuccess());

        Try<Map<String, String>> result = s3ClientUnderTest.getMetadata(S3TypeEnum.DYNAMIC, testName.getMethodName());
        Assert.assertTrue("getMetadata failed with a non-true response", result.isSuccess());

        Map<String, String> resultMap = result.get();
        Assert.assertEquals(resultMap.get("option1"), "option1_value");
    }

    @Test
    public void testDoesObjectExist() throws Exception {
        JsonObject jsonObject = new JsonObject();
        jsonObject.put("my-test", "my-value");
        Try<PutObjectResponse> response = s3ClientUnderTest.putObject(S3TypeEnum.DYNAMIC, testName.getMethodName(), jsonObject, s3OptionsMock);
        Assert.assertTrue("putObject failed with a non-true response", response.isSuccess());

        Assert.assertTrue("doesObjectExist returned false", s3ClientUnderTest.doesObjectExist(S3TypeEnum.DYNAMIC, testName.getMethodName()));
    }

    @Test
    public void testDeleteObject() throws Exception {
        JsonObject jsonObject = new JsonObject();
        jsonObject.put("my-test", "my-value");
        Try<PutObjectResponse> response = s3ClientUnderTest.putObject(S3TypeEnum.DYNAMIC, testName.getMethodName(), jsonObject, s3OptionsMock);
        Assert.assertTrue("putObject failed with a non-true response", response.isSuccess());

        Try<Boolean> result = s3ClientUnderTest.deleteObject(S3TypeEnum.DYNAMIC, testName.getMethodName());
        assertTrue("deleteObject returned false", result.get().booleanValue());
    }

    @Test
    public void testDeleteListOfObjects() throws Exception {
        String objectName1 = testName.getMethodName() + "_1";
        String objectName2 = testName.getMethodName() + "_2";
        //put 1st object
        JsonObject jsonObject = new JsonObject();
        jsonObject.put("my-test", "my-value");
        Try<PutObjectResponse> response = s3ClientUnderTest.putObject(S3TypeEnum.DYNAMIC, objectName1, jsonObject, s3OptionsMock);
        Assert.assertTrue("putObject failed with a non-true response", response.isSuccess());

        //put 2nd object
        JsonObject jsonObject2 = new JsonObject();
        jsonObject.put("my-test2", "my-value2");
        Try<PutObjectResponse> response2 = s3ClientUnderTest.putObject(S3TypeEnum.DYNAMIC, objectName2, jsonObject2, s3OptionsMock);
        Assert.assertTrue("putObject failed with a non-true response", response.isSuccess());

        //make sure the objects exist
        Assert.assertTrue("doesObjectExist returned false", s3ClientUnderTest.doesObjectExist(S3TypeEnum.DYNAMIC, objectName1));
        Assert.assertTrue("doesObjectExist returned false", s3ClientUnderTest.doesObjectExist(S3TypeEnum.DYNAMIC, objectName2));

        Try<List<String>> result = s3ClientUnderTest.deleteObjects(S3TypeEnum.DYNAMIC, Arrays.asList(new String[]{objectName1, objectName2}));
        Assert.assertTrue(result.isSuccess());

        //make sure the objects DON'T exist
        Assert.assertFalse("doesObjectExist returned true", s3ClientUnderTest.doesObjectExist(S3TypeEnum.DYNAMIC, objectName1));
        Assert.assertFalse("doesObjectExist returned true", s3ClientUnderTest.doesObjectExist(S3TypeEnum.DYNAMIC, objectName2));
    }

    @Test
    public void testPutAndGetObjectAsBytes() throws Exception {
        JsonObject jsonObject = new JsonObject();
        jsonObject.put("my-test", "my-value");
        byte[] bytes = jsonObject.toString().getBytes(StandardCharsets.UTF_8);
        Try<PutObjectResponse> response = s3ClientUnderTest.putObjectAsBytes(S3TypeEnum.DYNAMIC, testName.getMethodName(), bytes, s3OptionsMock);
        Assert.assertTrue("putObject failed with a non-true response", response.isSuccess());

        Try<byte[]> result = s3ClientUnderTest.getObjectAsBytes(S3TypeEnum.DYNAMIC, testName.getMethodName());
        String string = new String(result.get(), StandardCharsets.UTF_8);
        Assert.assertTrue(jsonObject.toString().equals(string));
    }

    @Test
    public void testGetObjectAsBytes() throws Exception {
        JsonObject jsonObject = new JsonObject();
        jsonObject.put("my-test", "my-value");
        Try<PutObjectResponse> response = s3ClientUnderTest.putObject(S3TypeEnum.DYNAMIC, testName.getMethodName(), jsonObject, s3OptionsMock);
        Assert.assertTrue("putObject failed with a non-true response", response.isSuccess());

        Try<byte[]> result = s3ClientUnderTest.getObjectAsBytes(S3TypeEnum.DYNAMIC, testName.getMethodName());
        String string = new String(result.get(), StandardCharsets.UTF_8);
        Assert.assertTrue(jsonObject.toString().equals(string));
    }

    @Test
    public void testUpdateObject() throws Exception {
        JsonObject jsonObject = new JsonObject();
        jsonObject.put("my-test", "my-value");
        Try<PutObjectResponse> response = s3ClientUnderTest.putObject(S3TypeEnum.DYNAMIC, testName.getMethodName(), jsonObject, s3OptionsMock);
        Assert.assertTrue("putObject failed with a non-true response", response.isSuccess());
        Assert.assertTrue("doesObjectExist returned false", s3ClientUnderTest.doesObjectExist(S3TypeEnum.DYNAMIC, testName.getMethodName()));

        //update the object
        JsonObject jsonUpdatedObject = new JsonObject();
        jsonUpdatedObject.put("my-test", "updated!");
        s3ClientUnderTest.updateObject(S3TypeEnum.DYNAMIC, testName.getMethodName(), jsonUpdatedObject, s3OptionsMock);

        Try<JsonObject> updateResult = s3ClientUnderTest.getObject(S3TypeEnum.DYNAMIC, testName.getMethodName());
        Assert.assertTrue("putObject failed by returning different value from the updated value",
                updateResult.get().getJsonObject("data").equals(jsonUpdatedObject));
    }

    @Test
    public void testListObjectsInEmptyBucket() throws Exception {
        //verify empty key
        Try<ListObjectsV2Response> response = s3ClientUnderTest.listObjects(S3TypeEnum.DYNAMIC, "", s3OptionsMock);
        Assert.assertTrue(response.isFailure());

        //verify good key but no objects
        response = s3ClientUnderTest.listObjects(S3TypeEnum.DYNAMIC, testName.getMethodName(), s3OptionsMock);
        Assert.assertTrue(response.isSuccess());
        Assert.assertEquals(response.get().keyCount(), Integer.valueOf(0));
    }

    @Test
    public void testListObjectsInPopulatedBucket() throws Exception {
        String objectName1 = testName.getMethodName() + "_1";
        String objectName2 = testName.getMethodName() + "_2";
        //put 1st object
        JsonObject jsonObject = new JsonObject();
        jsonObject.put("my-test", "my-value");
        Try<PutObjectResponse> response = s3ClientUnderTest.putObject(S3TypeEnum.DYNAMIC, objectName1, jsonObject, s3OptionsMock);
        Assert.assertTrue("putObject failed with a non-true response", response.isSuccess());

        //put 2nd object
        JsonObject jsonObject2 = new JsonObject();
        jsonObject.put("my-test2", "my-value2");
        Try<PutObjectResponse> response2 = s3ClientUnderTest.putObject(S3TypeEnum.DYNAMIC, objectName2, jsonObject2, s3OptionsMock);
        Assert.assertTrue("putObject failed with a non-true response", response.isSuccess());

        //make sure the objects exist
        Assert.assertTrue("doesObjectExist returned false", s3ClientUnderTest.doesObjectExist(S3TypeEnum.DYNAMIC, objectName1));
        Assert.assertTrue("doesObjectExist returned false", s3ClientUnderTest.doesObjectExist(S3TypeEnum.DYNAMIC, objectName2));

        //now make sure we can list them
        Try<ListObjectsV2Response> listResponse = s3ClientUnderTest.listObjects(S3TypeEnum.DYNAMIC, testName.getMethodName(), s3OptionsMock);
        Assert.assertTrue(listResponse.isSuccess());
        Assert.assertEquals(Integer.valueOf(listResponse.get().keyCount()), Integer.valueOf(2));
    }

    @Test
    public void testListNextBatchOfObjects() throws Exception {
        List<String> objectList = new ArrayList<>();
        for (int i = 0; i < 10; i++) {
            objectList.add(testName.getMethodName() + "_" + i);
            JsonObject jsonObject = new JsonObject();
            jsonObject.put("my-test", objectList.get(i));
            Try<PutObjectResponse> response = s3ClientUnderTest.putObject(S3TypeEnum.DYNAMIC, objectList.get(i), jsonObject, s3OptionsMock);
            Assert.assertTrue("putObject failed with a non-true response", response.isSuccess());
        }

        //now get first batch of items
        S3Options.Builder builder = S3Options.builder().withMaxKeysToList(4);
        S3Options options = builder.build();
        Try<ListObjectsV2Response> listResponse = s3ClientUnderTest.listObjects(S3TypeEnum.DYNAMIC, testName.getMethodName(), options);
        Assert.assertTrue(listResponse.isSuccess());
        Assert.assertEquals(Integer.valueOf(listResponse.get().keyCount()), Integer.valueOf(4));

        //and 2nd batch of items...
        listResponse = s3ClientUnderTest.listNextBatchOfObjects(S3TypeEnum.DYNAMIC, testName.getMethodName(), listResponse.get().nextContinuationToken(), options);
        Assert.assertTrue(listResponse.isSuccess());
        Assert.assertEquals(Integer.valueOf(listResponse.get().keyCount()), Integer.valueOf(4));

        //and the last 2 items
        listResponse = s3ClientUnderTest.listNextBatchOfObjects(S3TypeEnum.DYNAMIC, testName.getMethodName(), listResponse.get().nextContinuationToken(), options);
        Assert.assertTrue(listResponse.isSuccess());
        Assert.assertEquals(Integer.valueOf(listResponse.get().keyCount()), Integer.valueOf(2));
    }

    @Test
    public void testMultipartUpload() throws Exception {
        //to do a multi-part upload at least 1 part must be >= 5MB
        byte[] bytesPart1 = new byte[1024 * 1024 * 5];
        new Random().nextBytes(bytesPart1);
        byte[] bytesPart2 = new byte[4000];
        new Random().nextBytes(bytesPart2);

        Try<CreateMultipartUploadResponse> start = s3ClientUnderTest.createMultipartUpload(S3TypeEnum.DYNAMIC, testName.getMethodName());
        Assert.assertTrue(start.isSuccess());
        String uploadId = start.get().uploadId();
        Assert.assertTrue(uploadId != null);

        List<CompletedPart> completedParts = new ArrayList<>();

        //upload part 1
        ByteBuffer part1ByteBuffer = ByteBuffer.wrap(bytesPart1);
        Try<CompletedPart> part1 = s3ClientUnderTest.uploadPart(S3TypeEnum.DYNAMIC, testName.getMethodName(), part1ByteBuffer, 1, uploadId);
        Assert.assertTrue(part1.isSuccess());
        completedParts.add(part1.get());

        //upload part 2
        ByteBuffer part2ByteBuffer = ByteBuffer.wrap(bytesPart2);
        Try<CompletedPart> part2 = s3ClientUnderTest.uploadPart(S3TypeEnum.DYNAMIC, testName.getMethodName(), part2ByteBuffer, 2, uploadId);
        Assert.assertTrue(part2.isSuccess());
        completedParts.add(part2.get());

        //mark completion
        Try<CompleteMultipartUploadResponse> lastStep = s3ClientUnderTest.completeMultipartUpload(S3TypeEnum.DYNAMIC, testName.getMethodName(), completedParts, uploadId);
        CompleteMultipartUploadResponse lastResult = lastStep.get();
        Assert.assertEquals(Integer.valueOf(200), Integer.valueOf(lastResult.sdkHttpResponse().statusCode()));
    }

    @Test
    public void testAbortMultipartUpload() throws Exception {
        //to do a multi-part upload at least 1 part must be >= 5MB
        byte[] bytesPart1 = new byte[1024 * 1024 * 5];
        new Random().nextBytes(bytesPart1);
        byte[] bytesPart2 = new byte[4000];
        new Random().nextBytes(bytesPart2);

        Try<CreateMultipartUploadResponse> start = s3ClientUnderTest.createMultipartUpload(S3TypeEnum.DYNAMIC, testName.getMethodName());
        Assert.assertTrue(start.isSuccess());
        String uploadId = start.get().uploadId();
        Assert.assertTrue(uploadId != null);

        List<CompletedPart> completedParts = new ArrayList<>();

        //upload part 1
        ByteBuffer part1ByteBuffer = ByteBuffer.wrap(bytesPart1);
        Try<CompletedPart> part1 = s3ClientUnderTest.uploadPart(S3TypeEnum.DYNAMIC, testName.getMethodName(), part1ByteBuffer, 1, uploadId);
        Assert.assertTrue(part1.isSuccess());
        completedParts.add(part1.get());

        //now abort the upload
        Try<AbortMultipartUploadResponse> abortMultipartUploadResponse = s3ClientUnderTest.abortMultipartUpload(S3TypeEnum.DYNAMIC, testName.getMethodName(), uploadId);
        Assert.assertTrue(abortMultipartUploadResponse.isSuccess());
        Assert.assertTrue(abortMultipartUploadResponse.get().sdkHttpResponse().statusCode() == 204);
    }


    @Test
    public void testGetPresignedUrl() throws Exception {
        JsonObject jsonObject = new JsonObject();
        jsonObject.put("my-test", "my-value");
        Try<PutObjectResponse> response = s3ClientUnderTest.putObject(S3TypeEnum.DYNAMIC, testName.getMethodName(), jsonObject, s3OptionsMock);
        Assert.assertTrue("putObject failed with a non-true response", response.isSuccess());

        Try<String> presignedUrl = s3ClientUnderTest.getPresignedUrl(S3TypeEnum.DYNAMIC, testName.getMethodName(), 10);
        Assert.assertTrue(presignedUrl.get() != null);

        String url = presignedUrl.get();
        Try<byte[]> bytes = s3ClientUnderTest.getPresignedObjectBytes(url);
        Assert.assertTrue(url.startsWith("https://devkubvir-devtest03-dnp-dynamic.s3.amazonaws.com/dynamic/default/s3ClientApp-Tester/testGetPresignedUrl?X-Amz-Algorithm=AWS4-HMAC-SHA256&X-Amz-Date="));
        Assert.assertTrue(url.contains("X-Amz-Credential="));
        Assert.assertTrue(url.contains("X-Amz-Signature="));
    }

}