package com.tracelink.dnp.sdk.context.worldview;

import com.tracelink.dnp.api.context.headers.EventHeaders;
import com.tracelink.dnp.api.context.worldview.tldb.S3TypeEnum;
import com.tracelink.dnp.sdk.context.headers.EventHeadersImpl;
import com.tracelink.dnp.utils.functional.Try;
import org.apache.commons.lang3.RandomStringUtils;
import org.junit.Assert;
import org.junit.BeforeClass;
import org.junit.Test;
import org.mockito.Mockito;
import software.amazon.awssdk.services.s3.model.*;

import java.io.ByteArrayInputStream;
import java.io.InputStream;
import java.nio.ByteBuffer;
import java.nio.charset.Charset;
import java.util.ArrayList;
import java.util.List;
import java.util.Random;

import static org.junit.Assert.assertArrayEquals;
import static org.junit.Assert.assertEquals;

/**
 * Tests for the S3ClientImpl class
 */
public class S3ClientImplTest extends S3ClientTestBase {
    static S3ClientImpl s3ClientUnderTest;

    /**
     * Create the s3Client to be tested
     */
    @BeforeClass
    public static void createS3ClientUnderTest(String appName, String dataspace) {
        EventHeaders eventHeadersMock = Mockito.mock(EventHeaders.class);
        Mockito.when(eventHeadersMock.appName()).thenReturn(appName);
        Mockito.when(eventHeadersMock.dataSpace()).thenReturn(dataspace);
        s3ClientUnderTest = new S3ClientImpl(eventHeadersMock, awsClientConfiguration, awsS3Client, awsAsyncS3Client, contextLogger);
    }

    @Test
    public void testPutAndGetObjectInputStream() throws Exception {
        byte[] bytes = new byte[20];
        new Random().nextBytes(bytes);
        Try<PutObjectResponse> response = s3ClientUnderTest.putObject(S3TypeEnum.DYNAMIC, testName.getMethodName(), new ByteArrayInputStream(bytes));
        Assert.assertTrue("putObject failed with a non-true response", response.isSuccess());

        Try<byte[]> resultBytes = s3ClientUnderTest.getObjectBytes(S3TypeEnum.DYNAMIC, testName.getMethodName());
        assertArrayEquals("putObject failed by returning different bytes that were written", bytes, resultBytes.get());
    }

    @Test
    public void testDoesObjectExist() throws Exception {
        byte[] bytes = new byte[20];
        new Random().nextBytes(bytes);
        Try<PutObjectResponse> response = s3ClientUnderTest.putObject(S3TypeEnum.DYNAMIC, testName.getMethodName(), new ByteArrayInputStream(bytes));
        Assert.assertTrue("putObject failed with a non-true response", response.isSuccess());

        Assert.assertTrue("doesObjectExist returned false", s3ClientUnderTest.doesObjectExist(S3TypeEnum.DYNAMIC, testName.getMethodName()));
    }

    @Test
    public void testPutAndGetString() throws Exception {
        String inputString = "my input string";
        Try<PutObjectResponse> response = s3ClientUnderTest.putString(S3TypeEnum.DYNAMIC, testName.getMethodName(), inputString);
        Assert.assertTrue("failed with a non-true isSuccess", response.isSuccess());

        Try<String> result = s3ClientUnderTest.getString(S3TypeEnum.DYNAMIC, testName.getMethodName());
        assertEquals("failed by returning different String that was written", inputString, result.get());
    }

    @Test
    public void testGetInputStream() throws Exception {
        String inputString = RandomStringUtils.randomAlphabetic(31);
        Try<PutObjectResponse> response = s3ClientUnderTest.putString(S3TypeEnum.DYNAMIC, testName.getMethodName(), inputString);
        Assert.assertTrue("failed with a non-true isSuccess", response.isSuccess());

        Try<InputStream> result = s3ClientUnderTest.getInputStream(S3TypeEnum.DYNAMIC, testName.getMethodName());
        String resultString = new String(result.get().readAllBytes(), Charset.forName("UTF-8"));
        assertEquals("failed by returning different String that was written", inputString, resultString);
    }

    @Test
    public void testUpdateString() throws Exception {
        String inputString = RandomStringUtils.randomAlphabetic(31);
        Try<PutObjectResponse> response = s3ClientUnderTest.putString(S3TypeEnum.DYNAMIC, testName.getMethodName(), inputString);
        Assert.assertTrue("failed with a non-true isSuccess", response.isSuccess());

        String updatedInputString = inputString + " booyah!";
        s3ClientUnderTest.updateString(S3TypeEnum.DYNAMIC, testName.getMethodName(), inputString + " booyah!");

        Try<String> result = s3ClientUnderTest.getString(S3TypeEnum.DYNAMIC, testName.getMethodName());
        assertEquals("failed by returning different String that was updated", updatedInputString, result.get());
    }

    @Test
    public void testUpdateObject() throws Exception {
        byte[] bytes = new byte[20];
        new Random().nextBytes(bytes);
        Try<PutObjectResponse> response = s3ClientUnderTest.putObject(S3TypeEnum.DYNAMIC, testName.getMethodName(), new ByteArrayInputStream(bytes));
        Assert.assertTrue("putObject failed with a non-true response", response.isSuccess());

        Assert.assertTrue("doesObjectExist returned false", s3ClientUnderTest.doesObjectExist(S3TypeEnum.DYNAMIC, testName.getMethodName()));

        byte[] newBytes = new byte[10];
        new Random().nextBytes(bytes);
        s3ClientUnderTest.updateObject(S3TypeEnum.DYNAMIC, testName.getMethodName(), new ByteArrayInputStream(newBytes));

        Try<byte[]> resultBytes = s3ClientUnderTest.getObjectBytes(S3TypeEnum.DYNAMIC, testName.getMethodName());
        assertArrayEquals("putObject failed by returning different bytes that were written", newBytes, resultBytes.get());
    }

    @Test
    public void testListObjectsInEmptyBucket() throws Exception {
        //verify empty key
        Try<ListObjectsV2Response> response = s3ClientUnderTest.listObjects(S3TypeEnum.DYNAMIC, "");
        Assert.assertTrue(response.isFailure());

        //verify good key but no objects
        response = s3ClientUnderTest.listObjects(S3TypeEnum.DYNAMIC, testName.getMethodName());
        Assert.assertTrue(response.isSuccess());
        Assert.assertEquals(response.get().keyCount(), Integer.valueOf(0));
    }

    @Test
    public void testListObjectsInPopulatedBucket() throws Exception {
        int itemsInBucket=3;
        List<String> list = new ArrayList<>();
        for(int i=0; i<itemsInBucket; i++) {
            list.add(RandomStringUtils.randomAlphabetic(31));
            Try<PutObjectResponse> response = s3ClientUnderTest.putString(S3TypeEnum.DYNAMIC, testName.getMethodName() + "_" + String.valueOf(i), list.get(i));
            Assert.assertTrue(response.isSuccess());
        }

        Try<ListObjectsV2Response> response = s3ClientUnderTest.listObjects(S3TypeEnum.DYNAMIC, testName.getMethodName());
        Assert.assertTrue(response.isSuccess());
        Assert.assertEquals(Integer.valueOf(response.get().keyCount()),Integer.valueOf(itemsInBucket));
    }

    @Test
    public void testMultipartUploadRx() throws Exception {
        //to do a multi-part upload at least 1 part must be >= 5MB
        byte[] bytesPart1 = new byte[1024*1024*5];
        new Random().nextBytes(bytesPart1);
        byte[] bytesPart2 = new byte[4000];
        new Random().nextBytes(bytesPart2);

        Try<CreateMultipartUploadResponse> start = s3ClientUnderTest.createMultipartUpload(S3TypeEnum.DYNAMIC,testName.getMethodName());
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
        Try<CompleteMultipartUploadResponse> lastStep = s3ClientUnderTest.completeMultipartUpload(S3TypeEnum.DYNAMIC,testName.getMethodName(),completedParts,uploadId);
        CompleteMultipartUploadResponse lastResult = lastStep.get();
        Assert.assertEquals(Integer.valueOf(200), Integer.valueOf(lastResult.sdkHttpResponse().statusCode()));
    }
}