package com.tracelink.dnp.sdk.context.worldview.rx;

import com.tracelink.dnp.api.context.headers.EventHeaders;
import com.tracelink.dnp.api.context.worldview.s3.S3Options;
import com.tracelink.dnp.api.context.worldview.tldb.S3TypeEnum;
import com.tracelink.dnp.sdk.context.worldview.S3ClientImpl;
import com.tracelink.dnp.sdk.context.worldview.S3ClientTestBase;
import com.tracelink.dnp.sdk.context.worldview.common.S3MetricRegistry;
import com.tracelink.dnp.utils.functional.Try;
import com.tracelink.dnp.utils.parser.JsonObject;
import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.MeterRegistry;
import io.reactivex.Maybe;
import io.reactivex.Single;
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
import java.util.concurrent.TimeUnit;

import static org.junit.Assert.assertTrue;

/**
 * Tests for the S3ClientRxImpl class
 */
public class S3ClientRxImplTest extends S3ClientTestBase {
    static S3ClientRxImpl s3ClientUnderTest;
    static String appName = "s3ClientAppRx-Tester";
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
        MicrometerMetricsOptions options = new MicrometerMetricsOptions();
        BackendRegistries.setupBackend(options);

        EventHeaders eventHeadersMock = Mockito.mock(EventHeaders.class);
        Mockito.when(eventHeadersMock.appName()).thenReturn(appName);
        Mockito.when(eventHeadersMock.dataSpace()).thenReturn(dataspace);

        // init s3 metric registry
        S3MetricRegistry s3MetricRegistry =
                new S3MetricRegistry(S3ClientImpl.class, appName);

        // init schemas for app
        Map<String, String> appSchemas = new HashMap<>();

        s3ClientUnderTest = new S3ClientRxImpl(eventHeadersMock, awsClientConfiguration, awsS3Client, awsAsyncS3Client, appSchemas, s3MetricRegistry, contextLogger);
    }

    public JsonObject createObjectForTesting() {
        JsonObject jsonObject = new JsonObject();
        jsonObject.put("my-test", "my-value");
        return jsonObject;
    }

    public PutObjectResponse putObjectForTesting(JsonObject jsonObject, S3Options s3Options, String keySuffix) {
        final PutObjectResponse[] out = {null};
        final Throwable[] err = {null};
        Single<PutObjectResponse> single = s3ClientUnderTest.putObject(S3TypeEnum.DYNAMIC, testName.getMethodName() + keySuffix, jsonObject, s3Options);
        single.doOnSuccess(jo -> out[0] = jo)
                .doOnError(t -> err[0] = t)
                .test().awaitCount(1);
        Assert.assertTrue(err[0] == null);
        Assert.assertTrue(out[0].sdkHttpResponse().statusCode() == 200);
        return out[0];
    }

    public PutObjectResponse putObjectForTesting(JsonObject jsonObject, S3Options s3Options) {
        return putObjectForTesting(jsonObject, s3Options, "");
    }

    @Test
    public void testPutAndGetJsonObject() throws Exception {

        JsonObject jsonObject = createObjectForTesting();
        putObjectForTesting(jsonObject, s3OptionsMock);

        final JsonObject[] obj = {null};
        final Throwable[] err = {null};
        Maybe<JsonObject> result = s3ClientUnderTest.getObject(S3TypeEnum.DYNAMIC, testName.getMethodName());
        result.doOnSuccess(o -> obj[0] = o.getJsonObject("data"))
                .doOnError(t -> err[0] = t)
                .test().awaitCount(1);
        Assert.assertTrue(err[0] == null);
        Assert.assertTrue("returned json object is null and shouldn't be", obj[0] != null);
        Assert.assertTrue(jsonObject.equals(obj[0]));
    }

    @Test
    public void testGetMetadata() throws Exception {
        JsonObject jsonObject = createObjectForTesting();

        S3Options.Builder builder = S3Options.builder();
        HashMap<String, String> map = new HashMap();
        map.put("option1", "option1_value");
        S3Options options = builder.withMetadata(map).build();
        putObjectForTesting(jsonObject, options);

        Object[] out = {null};
        Object[] err = {null};
        Maybe<Map<String, String>> result = s3ClientUnderTest.getMetadata(S3TypeEnum.DYNAMIC, testName.getMethodName());
        result.doOnSuccess(m -> out[0] = m)
                .doOnError(t -> err[0] = t)
                .test().awaitCount(1);
        Assert.assertTrue(err[0] == null);
        Assert.assertTrue("returned map object is null and shouldn't be", out[0] != null);

        Map<String, String> resultMap = (Map<String, String>) out[0];
        Assert.assertEquals(resultMap.get("option1"), "option1_value");
    }

    @Test
    public void testDoesObjectExist() throws Exception {
        JsonObject jsonObject = createObjectForTesting();
        putObjectForTesting(jsonObject, s3OptionsMock);

        Boolean[] bool = {null};
        Throwable[] err = {null};
        Single<Boolean> single = s3ClientUnderTest.doesObjectExist(S3TypeEnum.DYNAMIC, testName.getMethodName());
        single.doOnSuccess(b -> bool[0] = b)
                .doOnError(t -> err[0] = t)
                .test().awaitCount(1);
        Assert.assertNotNull(bool[0]);
        Assert.assertTrue("doesObjectExist returned false", bool[0]);
    }

    @Test
    public void testDeleteObject() throws Exception {
        JsonObject jsonObject = createObjectForTesting();
        putObjectForTesting(jsonObject, s3OptionsMock);

        Boolean[] bool = {null};
        Throwable[] err = {null};
        Single<Boolean> single = s3ClientUnderTest.deleteObject(S3TypeEnum.DYNAMIC, testName.getMethodName());
        single.doOnSuccess(b -> bool[0] = b)
                .doOnError(t -> err[0] = t)
                .test().awaitCount(1);
        Assert.assertNotNull(bool[0]);
        Assert.assertTrue("doesObjectExist returned false", bool[0]);
    }

    @Test
    public void testDeleteListOfObjects() throws Exception {
        JsonObject jsonObject = createObjectForTesting();
        putObjectForTesting(jsonObject, s3OptionsMock, "1");
        putObjectForTesting(jsonObject, s3OptionsMock, "2");
        putObjectForTesting(jsonObject, s3OptionsMock, "3");

        List<String> listOfCreatedKeys = new ArrayList<>();
        //create the objects
        for (int i = 1; i < 4; i++) {
            Boolean[] bool = {null};
            Throwable[] err = {null};
            Single<Boolean> single = s3ClientUnderTest.doesObjectExist(S3TypeEnum.DYNAMIC, testName.getMethodName() + String.valueOf(i));
            single.doOnSuccess(b -> bool[0] = b)
                    .doOnError(t -> err[0] = t)
                    .test().awaitCount(1);
            Assert.assertNotNull(bool[0]);
            Assert.assertTrue("doesObjectExist returned false", bool[0]);
            listOfCreatedKeys.add(testName.getMethodName() + String.valueOf(i));
        }

        //use the listOfCreatedKeys to delete them
        Throwable[] err = {null};
        List<List<String>> deletionResult = new ArrayList<>();
        Single<List<String>> single = s3ClientUnderTest.deleteObjects(S3TypeEnum.DYNAMIC, listOfCreatedKeys);
        single.doOnSuccess(b -> deletionResult.add(b))
                .doOnError(t -> err[0] = t)
                .test().awaitCount(1);
        Assert.assertNull(err[0]);
        Assert.assertTrue(deletionResult.get(0).size() == 3);

        //make sure they no longer exist
        for (String key : listOfCreatedKeys) {
            Boolean[] bool = {null};
            Single<Boolean> found = s3ClientUnderTest.doesObjectExist(S3TypeEnum.DYNAMIC, key);
            found.doOnSuccess(b -> bool[0] = b)
                    .doOnError(t -> err[0] = t)
                    .test().awaitCount(1);
            Assert.assertNotNull(bool[0]);
            Assert.assertFalse("doesObjectExist returned true", bool[0]);
        }
    }

    @Test
    public void testPutAndGetObjectAsBytes() throws Exception {
        JsonObject jsonObject = createObjectForTesting();
        putObjectForTesting(jsonObject, s3OptionsMock);
        byte[] bytes = jsonObject.toString().getBytes(StandardCharsets.UTF_8);

        byte[][] out = {null};
        Throwable[] err = {null};
        Maybe<byte[]> result = s3ClientUnderTest.getObjectAsBytes(S3TypeEnum.DYNAMIC, testName.getMethodName());
        result.doOnSuccess(m -> out[0] = m)
                .doOnError(t -> err[0] = t)
                .test().awaitCount(1);
        Assert.assertTrue(err[0] == null);
        Assert.assertArrayEquals(bytes, out[0]);
    }


    @Test
    public void testUpdateObject() throws Exception {
        JsonObject jsonObject = createObjectForTesting();
        putObjectForTesting(jsonObject, s3OptionsMock);

        //update the object
        JsonObject jsonUpdatedObject = jsonObject.put("my-test", "updated!");
        PutObjectResponse[] resp = {null};
        Throwable[] err = {null};
        Single<PutObjectResponse> update = s3ClientUnderTest.updateObject(S3TypeEnum.DYNAMIC, testName.getMethodName(), jsonUpdatedObject, s3OptionsMock);
        update.doOnSuccess(m -> resp[0] = m)
                .doOnError(t -> err[0] = t)
                .test().awaitCount(1);
        Assert.assertNull(err[0]);
        Assert.assertNotNull(resp[0]);
        Assert.assertTrue(resp[0].sdkHttpResponse().statusCode() == 200);

        JsonObject[] out = {null};
        err[0] = null;
        Maybe<JsonObject> result = s3ClientUnderTest.getObject(S3TypeEnum.DYNAMIC, testName.getMethodName());
        result.doOnSuccess(m -> out[0] = m)
                .doOnError(t -> err[0] = t)
                .test().awaitCount(1);

        Assert.assertTrue("putObject failed by returning different value from the updated value",
                out[0].getJsonObject("data").equals(jsonUpdatedObject));
    }


    @Test
    public void testListObjectsInEmptyBucket() throws Exception {
        //verify empty key throws exception
        Throwable[] err = {null};
        Maybe<ListObjectsV2Response> result = s3ClientUnderTest.listObjects(S3TypeEnum.DYNAMIC, "", s3OptionsMock);
        result.doOnError(t -> err[0] = t)
                .test().awaitCount(1);
        Assert.assertNotNull(err[0]);

        //verify good key but no objects
        ListObjectsV2Response[] out = {null};
        err[0] = null;
        result = s3ClientUnderTest.listObjects(S3TypeEnum.DYNAMIC, testName.getMethodName(), s3OptionsMock);
        result.doOnSuccess(m -> out[0] = m)
                .doOnError(t -> err[0] = t)
                .test().awaitCount(1);
        Assert.assertTrue(out[0].keyCount() == 0);
        Assert.assertNull(err[0]);
    }

    @Test
    public void testListObjectsInPopulatedBucket() throws Exception {
        JsonObject jsonObject = createObjectForTesting();
        putObjectForTesting(jsonObject, s3OptionsMock, "1");
        putObjectForTesting(jsonObject, s3OptionsMock, "2");

        ListObjectsV2Response[] out = {null};
        Throwable[] err = {null};
        Maybe<ListObjectsV2Response> result = s3ClientUnderTest.listObjects(S3TypeEnum.DYNAMIC, testName.getMethodName(), s3OptionsMock);
        result.doOnSuccess(m -> out[0] = m)
                .doOnError(t -> err[0] = t)
                .test().awaitCount(1);
        Assert.assertTrue(out[0].keyCount() == 2);
        Assert.assertNull(err[0]);
    }

    @Test
    public void testListNextBatchOfObjects() throws Exception {
        JsonObject jsonObject = createObjectForTesting();
        List<String> objectList = new ArrayList<>();
        for (int i = 0; i < 10; i++) {
            putObjectForTesting(jsonObject, s3OptionsMock, "_" + String.valueOf(i));
            objectList.add(testName.getMethodName() + "_" + i);
        }

        ListObjectsV2Response[] out = {null};
        Throwable[] err = {null};
        //now get first batch of items
        S3Options.Builder builder = S3Options.builder().withMaxKeysToList(4);
        S3Options options = builder.build();
        Maybe<ListObjectsV2Response> listResponse = s3ClientUnderTest.listObjects(S3TypeEnum.DYNAMIC, testName.getMethodName(), options);
        listResponse.doOnSuccess(m -> out[0] = m)
                .doOnError(t -> err[0] = t)
                .test().awaitCount(1);
        Assert.assertTrue(out[0].keyCount() == 4);
        Assert.assertNull(err[0]);

        //and 2nd batch of items...
        listResponse = s3ClientUnderTest.listNextBatchOfObjects(S3TypeEnum.DYNAMIC, testName.getMethodName(), out[0].nextContinuationToken(), options);
        listResponse.doOnSuccess(m -> out[0] = m)
                .doOnError(t -> err[0] = t)
                .test().awaitCount(1);
        Assert.assertTrue(out[0].keyCount() == 4);
        Assert.assertNull(err[0]);

        //and the last 2 items
        listResponse = s3ClientUnderTest.listNextBatchOfObjects(S3TypeEnum.DYNAMIC, testName.getMethodName(), out[0].nextContinuationToken(), options);
        listResponse.doOnSuccess(m -> out[0] = m)
                .doOnError(t -> err[0] = t)
                .test().awaitCount(1);
        Assert.assertTrue(out[0].keyCount() == 2);
        Assert.assertNull(err[0]);
    }

    @Test
    public void testMultipartUpload() throws Exception {
        //to do a multi-part upload at least 1 part must be >= 5MB
        byte[] bytesPart1 = new byte[1024 * 1024 * 5];
        new Random().nextBytes(bytesPart1);
        byte[] bytesPart2 = new byte[4000];
        new Random().nextBytes(bytesPart2);

        CreateMultipartUploadResponse[] out = {null};
        Throwable[] err = {null};
        Single<CreateMultipartUploadResponse> start = s3ClientUnderTest.createMultipartUpload(S3TypeEnum.DYNAMIC, testName.getMethodName());
        start.doOnSuccess(m -> out[0] = m)
                .doOnError(t -> err[0] = t)
                .test().awaitCount(1);
        String uploadId = out[0].uploadId();
        Assert.assertTrue(uploadId != null);

        List<CompletedPart> completedParts = new ArrayList<>();

        //upload part 1
        CompletedPart[] completedPart = {null};
        ByteBuffer part1ByteBuffer = ByteBuffer.wrap(bytesPart1);
        Single<CompletedPart> part1 = s3ClientUnderTest.uploadPart(S3TypeEnum.DYNAMIC, testName.getMethodName(), part1ByteBuffer, 1, uploadId);
        part1.doOnSuccess(m -> completedPart[0] = m)
                .doOnError(t -> err[0] = t)
                .test().awaitCount(1);
        completedParts.add(completedPart[0]);

        //upload part 2
        ByteBuffer part2ByteBuffer = ByteBuffer.wrap(bytesPart2);
        Single<CompletedPart> part2 = s3ClientUnderTest.uploadPart(S3TypeEnum.DYNAMIC, testName.getMethodName(), part2ByteBuffer, 2, uploadId);
        part2.doOnSuccess(m -> completedPart[0] = m)
                .doOnError(t -> err[0] = t)
                .test().awaitCount(1);
        completedParts.add(completedPart[0]);

        //mark completion
        CompleteMultipartUploadResponse[] completeMultipartUploadResponse = {null};
        Single<CompleteMultipartUploadResponse> lastStep = s3ClientUnderTest.completeMultipartUpload(S3TypeEnum.DYNAMIC, testName.getMethodName(), completedParts, uploadId);
        lastStep.doOnSuccess(m -> completeMultipartUploadResponse[0] = m)
                .doOnError(t -> err[0] = t)
                .test().awaitCount(1);

    }

    @Test
    public void testAbortMultipartUpload() throws Exception {
        //to do a multi-part upload at least 1 part must be >= 5MB
        byte[] bytesPart1 = new byte[1024 * 1024 * 5];
        new Random().nextBytes(bytesPart1);
        byte[] bytesPart2 = new byte[4000];
        new Random().nextBytes(bytesPart2);

        CreateMultipartUploadResponse[] out = {null};
        Throwable[] err = {null};
        Single<CreateMultipartUploadResponse> start = s3ClientUnderTest.createMultipartUpload(S3TypeEnum.DYNAMIC, testName.getMethodName());
        start.doOnSuccess(m -> out[0] = m)
                .doOnError(t -> err[0] = t)
                .test().awaitCount(1);
        String uploadId = out[0].uploadId();
        Assert.assertTrue(uploadId != null);

        List<CompletedPart> completedParts = new ArrayList<>();

        //upload part 1
        CompletedPart[] completedPart = {null};
        ByteBuffer part1ByteBuffer = ByteBuffer.wrap(bytesPart1);
        Single<CompletedPart> part1 = s3ClientUnderTest.uploadPart(S3TypeEnum.DYNAMIC, testName.getMethodName(), part1ByteBuffer, 1, uploadId);
        part1.doOnSuccess(m -> completedPart[0] = m)
                .doOnError(t -> err[0] = t)
                .test().awaitCount(1);
        completedParts.add(completedPart[0]);

        //now abort the upload
        AbortMultipartUploadResponse[] abortMultipartUploadResponse = {null};
        Single<AbortMultipartUploadResponse> single = s3ClientUnderTest.abortMultipartUpload(S3TypeEnum.DYNAMIC, testName.getMethodName(), uploadId);
        single.doOnSuccess(m -> abortMultipartUploadResponse[0] = m)
                .doOnError(t -> err[0] = t)
                .test().awaitCount(1);
        Assert.assertTrue(abortMultipartUploadResponse[0].sdkHttpResponse().statusCode() == 204);
    }


    @Test
    public void testGetPresignedUrl() throws Exception {
        JsonObject jsonObject = createObjectForTesting();
        putObjectForTesting(jsonObject, s3OptionsMock);

        String[] string = {null};
        Throwable[] err = {null};
        Single<String> single = s3ClientUnderTest.getPresignedUrl(S3TypeEnum.DYNAMIC, testName.getMethodName(), 10);
        single.doOnSuccess(m -> string[0] = m)
                .doOnError(t -> err[0] = t)
                .test().awaitCount(1);
        Assert.assertTrue(string[0] != null);


        Single<byte[]> bytes = s3ClientUnderTest.getPresignedObjectBytes(string[0]);
        Assert.assertTrue(string[0].startsWith("https://devkubvir-devtest03-dnp-dynamic.s3.amazonaws.com/dynamic/default/s3ClientAppRx-Tester/testGetPresignedUrl?X-Amz-Algorithm=AWS4-HMAC-SHA256&X-Amz-Date="));
        Assert.assertTrue(string[0].contains("X-Amz-Credential="));
        Assert.assertTrue(string[0].contains("X-Amz-Signature="));
    }

}