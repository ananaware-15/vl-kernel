package com.tracelink.dnp.sdk.context.worldview.rx;

import com.tracelink.dnp.api.context.headers.EventHeaders;
import com.tracelink.dnp.api.context.worldview.tldb.S3TypeEnum;
import com.tracelink.dnp.sdk.context.worldview.S3ClientTestBase;
import io.reactivex.Maybe;
import io.reactivex.Single;
import io.reactivex.subscribers.TestSubscriber;
import org.apache.commons.lang3.RandomStringUtils;
import org.junit.Assert;
import org.junit.BeforeClass;
import org.junit.Test;
import org.mockito.Mockito;
import software.amazon.awssdk.services.s3.model.*;

import java.io.ByteArrayInputStream;
import java.io.InputStream;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.List;
import java.util.Random;

/**
 * Tests for the S3ClientRxImpl class
 */
public class S3ClientRxImplTest extends S3ClientTestBase {
    static S3ClientRxImpl s3ClientUnderTest;

    /**
     * Create the s3Client to be tested
     */
    @BeforeClass
    public static void createS3ClientUnderTest(String appName, String dataspace) {
        EventHeaders eventHeadersMock = Mockito.mock(EventHeaders.class);
        Mockito.when(eventHeadersMock.appName()).thenReturn(appName);
        Mockito.when(eventHeadersMock.dataSpace()).thenReturn(dataspace);
        s3ClientUnderTest = new S3ClientRxImpl(eventHeadersMock, awsClientConfiguration, S3ClientTestBase.awsS3Client, S3ClientTestBase.awsAsyncS3Client,  contextLogger);
    }

    @Test
    public void testPutAndGetObjectInputStreamRx() throws Exception {
        byte[] bytes = new byte[20];
        new Random().nextBytes(bytes);
        Single<PutObjectResponse> single = s3ClientUnderTest.putObject(S3TypeEnum.DYNAMIC, getTestName(), new ByteArrayInputStream(bytes));
        single.test().assertNoErrors().assertComplete();

        byte[][] resultBytes = new byte[1][1];
        Maybe<byte[]> maybe = s3ClientUnderTest.getObjectBytes(S3TypeEnum.DYNAMIC, testName.getMethodName());
        maybe.subscribe(b -> resultBytes[0] = b);
        Assert.assertArrayEquals(bytes, resultBytes[0]);
    }

    @Test
    public void testDoesObjectExistRx() throws Exception {
        byte[] bytes = new byte[20];
        new Random().nextBytes(bytes);
        Single<PutObjectResponse> single = s3ClientUnderTest.putObject(S3TypeEnum.DYNAMIC, testName.getMethodName(), new ByteArrayInputStream(bytes));
        single.test().assertNoErrors().assertComplete();

        TestSubscriber<Boolean> subscriber = new TestSubscriber<>();
        Single<Boolean> exists = s3ClientUnderTest.doesObjectExist(S3TypeEnum.DYNAMIC, testName.getMethodName());
        exists.test().assertValue(true);
    }

    @Test
    public void testPutAndGetStringRx() throws Exception {
        String inputString = "my input string";
        Single<PutObjectResponse> single = s3ClientUnderTest.putString(S3TypeEnum.DYNAMIC, testName.getMethodName(), inputString);
        single.test().assertNoErrors().assertComplete();

        Maybe<String> exists =  s3ClientUnderTest.getString(S3TypeEnum.DYNAMIC, testName.getMethodName());
        exists.test().assertSubscribed()
                .assertValue(inputString)
                .assertComplete()
                .assertNoErrors();
    }

    @Test
    public void testGetInputStreamRx() throws Exception {
        String inputString = RandomStringUtils.randomAlphabetic(31);
        Single<PutObjectResponse> single = s3ClientUnderTest.putString(S3TypeEnum.DYNAMIC, testName.getMethodName(), inputString);
        single.test().assertNoErrors().assertComplete();

        List<InputStream> fetchedStream = new ArrayList();
        Maybe<InputStream> maybe = s3ClientUnderTest.getInputStream(S3TypeEnum.DYNAMIC, testName.getMethodName());
        maybe.subscribe(is -> fetchedStream.add(is));
        byte[] bytes = fetchedStream.get(0).readAllBytes();
        String fetchedString = new String(bytes, StandardCharsets.UTF_8);

        Assert.assertTrue(fetchedString.equals(inputString));
    }

    @Test
    public void testUpdateStringRx() throws Exception {
        String inputString = RandomStringUtils.randomAlphabetic(31);
        Single<PutObjectResponse> single = s3ClientUnderTest.putString(S3TypeEnum.DYNAMIC, testName.getMethodName(), inputString);
        single.test().assertNoErrors().assertComplete();

        String updatedInputString = inputString + " booyah!";
        single = s3ClientUnderTest.updateString(S3TypeEnum.DYNAMIC, testName.getMethodName(), inputString + " booyah!");
        single.test().assertNoErrors().assertComplete();

        Maybe<String> exists =  s3ClientUnderTest.getString(S3TypeEnum.DYNAMIC, testName.getMethodName());
        exists.test().assertSubscribed()
                .assertValue(updatedInputString)
                .assertComplete()
                .assertNoErrors();
    }

    @Test
    public void testUpdateObjectRx() throws Exception {
        byte[] bytes = new byte[20];
        new Random().nextBytes(bytes);
        Single<PutObjectResponse> response = s3ClientUnderTest.putObject(S3TypeEnum.DYNAMIC, testName.getMethodName(), new ByteArrayInputStream(bytes));
        response.test().assertNoErrors().assertComplete();

        byte[] newBytes = new byte[10];
        new Random().nextBytes(bytes);
        Single<PutObjectResponse> single = s3ClientUnderTest.updateObject(S3TypeEnum.DYNAMIC, testName.getMethodName(), new ByteArrayInputStream(newBytes));
        single.test().assertNoErrors().assertComplete();


        byte[][] resultBytes = new byte[1][1];
        Maybe<byte[]> maybe = s3ClientUnderTest.getObjectBytes(S3TypeEnum.DYNAMIC, testName.getMethodName());
        maybe.subscribe(b -> resultBytes[0] = b);
        Assert.assertArrayEquals(newBytes, resultBytes[0]);
    }

    @Test
    public void testListObjectsInEmptyBucketRx() throws Exception {
        Maybe<ListObjectsV2Response> maybe = s3ClientUnderTest.listObjects(S3TypeEnum.DYNAMIC, "");
        maybe.test().assertResult();

        //verify good key but no objects
        Maybe<ListObjectsV2Response> maybe2 = s3ClientUnderTest.listObjects(S3TypeEnum.DYNAMIC, testName.getMethodName());
        ListObjectsV2Response[] response = {null};
        maybe2.doOnSuccess(s -> response[0]=s)
                .test()
                .assertNoErrors()
                .assertComplete();

        Assert.assertEquals(response[0].keyCount(), Integer.valueOf(0));
    }

    @Test
    public void testListObjectsInPopulatedBucketRx() throws Exception {
        int itemsInBucket=3;
        List<String> list = new ArrayList<>();
        for(int i=0; i<itemsInBucket; i++) {
            list.add(RandomStringUtils.randomAlphabetic(31));
            Single<PutObjectResponse> response = s3ClientUnderTest.putString(S3TypeEnum.DYNAMIC, testName.getMethodName() + "_" + String.valueOf(i), list.get(i));
            response.test().assertNoErrors().assertComplete();
        }

        Maybe<ListObjectsV2Response> maybe2 = s3ClientUnderTest.listObjects(S3TypeEnum.DYNAMIC, testName.getMethodName());
        ListObjectsV2Response[] response = {null};
        maybe2.doOnSuccess(s -> response[0]=s)
                .test()
                .assertNoErrors()
                .assertComplete();

        Assert.assertEquals(Integer.valueOf(itemsInBucket),response[0].keyCount());
    }

    @Test
    public void testMultipartUploadRx() throws Exception {
        //to do a multi-part upload at least 1 part must be >= 5MB
        byte[] bytesPart1 = new byte[1024*1024*5];
        new Random().nextBytes(bytesPart1);
        byte[] bytesPart2 = new byte[4000];
        new Random().nextBytes(bytesPart2);

        Single<CreateMultipartUploadResponse> start = s3ClientUnderTest.createMultipartUpload(S3TypeEnum.DYNAMIC,testName.getMethodName());
        String[] uploadId = new String[] {null};
        Throwable[] err = new Throwable[] {null};
        uploadId[0] = start.blockingGet().uploadId();
        Assert.assertTrue(uploadId[0] != null);

        List<CompletedPart> completedParts = new ArrayList<>();

        //upload part 1
        ByteBuffer part1ByteBuffer = ByteBuffer.wrap(bytesPart1);
        Integer[] partNumber1 = new Integer[] {null};
        Throwable[] err1 = new Throwable[] {null};
        Single<CompletedPart> part1 = s3ClientUnderTest.uploadPart(S3TypeEnum.DYNAMIC, testName.getMethodName(), part1ByteBuffer, 1, uploadId[0]);
        completedParts.add(part1.blockingGet());

        //upload part 2
        ByteBuffer part2ByteBuffer = ByteBuffer.wrap(bytesPart2);
        Integer[] partNumber2 = new Integer[] {null};
        Throwable[] err2 = new Throwable[] {null};
        Single<CompletedPart> part2 = s3ClientUnderTest.uploadPart(S3TypeEnum.DYNAMIC, testName.getMethodName(), part2ByteBuffer, 2, uploadId[0]);
        completedParts.add(part2.blockingGet());

        //mark completion
        Single<CompleteMultipartUploadResponse> lastStep = s3ClientUnderTest.completeMultipartUpload(S3TypeEnum.DYNAMIC,testName.getMethodName(),completedParts,uploadId[0]);
        CompleteMultipartUploadResponse lastResult = lastStep.blockingGet();
        Assert.assertEquals(Integer.valueOf(200), Integer.valueOf(lastResult.sdkHttpResponse().statusCode()));
    }

}