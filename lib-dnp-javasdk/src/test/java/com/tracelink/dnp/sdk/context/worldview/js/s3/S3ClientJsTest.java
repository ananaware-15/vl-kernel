package com.tracelink.dnp.sdk.context.worldview.js.s3;

import com.google.common.collect.Lists;
import com.google.common.collect.Maps;
import com.tracelink.dnp.api.context.rx.DnpContextRx;
import com.tracelink.dnp.api.context.worldview.rx.S3ClientRx;
import com.tracelink.dnp.api.context.worldview.rx.WorldviewClientRx;
import com.tracelink.dnp.api.context.worldview.s3.presignedUrl.S3PresignedRequest;
import com.tracelink.dnp.api.context.worldview.s3.presignedUrl.S3PresignedToGetRequest;
import com.tracelink.dnp.api.context.worldview.s3.presignedUrl.S3PresignedToPutRequest;
import com.tracelink.dnp.api.exceptions.BadRequestException;
import com.tracelink.dnp.api.exceptions.NotFoundException;
import com.tracelink.dnp.sdk.context.JsTestBase;
import com.tracelink.dnp.sdk.context.JsTestEntity;
import com.tracelink.dnp.sdk.context.js.DnpContextJs;
import com.tracelink.dnp.utils.functional.Try;
import com.tracelink.dnp.utils.parser.Json;
import com.tracelink.dnp.utils.parser.JsonObject;
import com.tracelink.dnp.utils.parser.TypeReferences;
import io.reactivex.Maybe;
import io.reactivex.Single;
import org.apache.commons.lang3.ArrayUtils;
import org.apache.commons.lang3.RandomStringUtils;
import org.apache.commons.lang3.RandomUtils;
import org.apache.commons.lang3.tuple.Pair;
import org.junit.Assert;
import org.junit.Before;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.junit.runners.BlockJUnit4ClassRunner;
import org.mockito.ArgumentCaptor;
import org.mockito.Mockito;
import org.powermock.api.mockito.PowerMockito;
import org.powermock.core.classloader.annotations.PowerMockIgnore;
import org.powermock.modules.junit4.PowerMockRunner;
import org.powermock.modules.junit4.PowerMockRunnerDelegate;
import software.amazon.awssdk.core.ResponseBytes;
import software.amazon.awssdk.services.s3.model.AbortMultipartUploadResponse;
import software.amazon.awssdk.services.s3.model.CommonPrefix;
import software.amazon.awssdk.services.s3.model.CompleteMultipartUploadResponse;
import software.amazon.awssdk.services.s3.model.CompletedPart;
import software.amazon.awssdk.services.s3.model.CreateMultipartUploadResponse;
import software.amazon.awssdk.services.s3.model.DeleteObjectResponse;
import software.amazon.awssdk.services.s3.model.DeleteObjectsResponse;
import software.amazon.awssdk.services.s3.model.DeletedObject;
import software.amazon.awssdk.services.s3.model.GetObjectResponse;
import software.amazon.awssdk.services.s3.model.HeadObjectResponse;
import software.amazon.awssdk.services.s3.model.ListObjectVersionsResponse;
import software.amazon.awssdk.services.s3.model.ListObjectsV2Response;
import software.amazon.awssdk.services.s3.model.ObjectVersion;
import software.amazon.awssdk.services.s3.model.Owner;
import software.amazon.awssdk.services.s3.model.PutObjectResponse;
import software.amazon.awssdk.services.s3.model.RequestCharged;
import software.amazon.awssdk.services.s3.model.S3Error;
import software.amazon.awssdk.services.s3.model.S3Object;
import software.amazon.awssdk.services.s3.model.ServerSideEncryption;

import java.net.http.HttpResponse;
import java.nio.ByteBuffer;
import java.nio.charset.Charset;
import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.util.Base64;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.atomic.AtomicReference;
import java.util.stream.Collectors;
import java.util.stream.IntStream;

import static com.tracelink.dnp.utils.DnpUtils.uuid;
import static org.hamcrest.Matchers.containsString;
import static org.hamcrest.Matchers.emptyOrNullString;
import static org.hamcrest.Matchers.is;
import static org.hamcrest.Matchers.not;
import static org.hamcrest.Matchers.nullValue;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertNotNull;
import static org.junit.Assert.assertThat;
import static org.junit.Assert.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyInt;
import static org.mockito.ArgumentMatchers.anyList;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.mock;

@RunWith(PowerMockRunner.class)
@PowerMockRunnerDelegate(BlockJUnit4ClassRunner.class)
@PowerMockIgnore({"com.sun.org.apache.xerces.*", "javax.xml.*", "org.xml.*", "javax.management.*",
        "javax.net.ssl.*", "javax.crypto.*"})
public class S3ClientJsTest extends JsTestBase {

    private static final String scriptLocation = "src/test/resources/js/context/worldview/s3/s3ClientTest.js";

    private final String eventKey = "folder/file.txt";
    private S3ClientRx s3Client;
    private JsTestEntity jsEntity;
    private MyTestData myTestData;

    public S3ClientJsTest() {
        super(scriptLocation);
    }

    @Before
    public void beforeEach() throws Exception {
        super.beforeEach();

        s3Client = PowerMockito.mock(S3ClientRx.class);

        WorldviewClientRx worldviewClientRx = PowerMockito.mock(WorldviewClientRx.class);
        PowerMockito.when(worldviewClientRx.s3()).thenReturn(s3Client);

        DnpContextRx contextSpy = Mockito.spy(dnpContext);
        PowerMockito.when(contextSpy.worldview()).thenReturn(worldviewClientRx);

        jsEntity = createEntity(new DnpContextJs(contextSpy, moduleContext));

        myTestData = new MyTestData(RandomUtils.nextInt(), uuid(), RandomStringUtils.randomAlphabetic(10));
    }

    @Test
    public void doesObjectExistTest() {
        PowerMockito.when(s3Client.doesObjectExist(any(), anyString(), any())).thenReturn(Single.just(true));

        String event = createEvent("doesObjectExist");
        jsEntity.asyncExecute(event)
                .doOnSuccess(resp -> {
                    assertThat(resp, is(not(emptyOrNullString())));
                    Map<String, Object> result = respToMap(resp);
                    assertThat(result.get("result"), is(true));
                })
                .test()
                .awaitCount(1)
                .assertNoErrors();

        ArgumentCaptor<String> msgCaptor = ArgumentCaptor.forClass(String.class);
        Mockito.verify(contextLogger, Mockito.times(1)).info(msgCaptor.capture());
        assertThat(msgCaptor.getAllValues().get(0), is("doesObjectExist: true"));
    }

    @Test
    public void headObjectTest() {
        Map<String, String> mockMetadata = new HashMap<>();
        mockMetadata.put("ownerId", "tracelink");
        mockMetadata.put("hello", "world");
        PowerMockito.when(s3Client.headObject(any(), anyString(), any()))
                .thenReturn(Maybe.just(HeadObjectResponse.builder()
                        .eTag("eTag")
                        .versionId("versionId")
                        .lastModified(Instant.now())
                        .contentLength((long) 100)
                        .metadata(mockMetadata)
                        .build()));

        String event = createEventWithData("headObject", myTestData);
        jsEntity.asyncExecute(event)
                .doOnSuccess(resp -> {
                    assertThat(resp, is(not(emptyOrNullString())));
                    Map<String, Object> respMap = respToMap(resp);
                    Map<String, Object> result = (Map<String, Object>) respMap.get("result");
                    assertEquals("eTag", result.get("eTag"));
                    assertEquals("versionId", result.get("versionId"));
                    assertEquals(100, result.get("contentLength"));
                    assertEquals(mockMetadata, result.get("metadata"));
                    assertNotNull(result.get("lastModified"));
                })
                .test()
                .awaitCount(1)
                .assertNoErrors();
    }

    @Test
    public void getTagsTest() {
        Map<String, String> mockTags = new HashMap<>();
        mockTags.put("test-tag-1", "test-tag-value-1");
        mockTags.put("test-tag-2", "test-tag-value-2");
        PowerMockito.when(s3Client.getTags(any(), anyString(), any())).thenReturn(Maybe.just(mockTags));

        String event = createEventWithData("getTags", myTestData);
        jsEntity.asyncExecute(event)
                .doOnSuccess(resp -> {
                    assertThat(resp, is(not(emptyOrNullString())));
                    Map<String, Object> result = respToMap(resp);
                    assertTrue(result.containsKey("result"));
                    Map<String, String> tags = (Map<String, String>) result.get("result");
                    assertEquals(mockTags.size(), tags.size());
                    mockTags.forEach((mockKey, mockVal) -> {
                        assertTrue(tags.containsKey(mockKey));
                        assertEquals(mockVal, tags.get(mockKey));
                    });
                })
                .test()
                .awaitCount(1)
                .assertNoErrors();
    }

    @Test
    public void getMetadataTest() {
        Map<String, String> mockMetadata = new HashMap<>();
        mockMetadata.put("test-metadata-1", "test-metadata-value-1");
        mockMetadata.put("test-metadata-2", "test-metadata-value-2");
        PowerMockito.when(s3Client.getMetadata(any(), anyString(), any())).thenReturn(Maybe.just(mockMetadata));

        String event = createEventWithData("getMetadata", myTestData);
        jsEntity.asyncExecute(event)
                .doOnSuccess(resp -> {
                    assertThat(resp, is(not(emptyOrNullString())));
                    Map<String, Object> result = respToMap(resp);
                    assertTrue(result.containsKey("result"));
                    Map<String, String> tags = (Map<String, String>) result.get("result");
                    assertEquals(mockMetadata.size(), tags.size());
                    mockMetadata.forEach((mockKey, mockVal) -> {
                        assertTrue(tags.containsKey(mockKey));
                        assertEquals(mockVal, tags.get(mockKey));
                    });
                })
                .test()
                .awaitCount(1)
                .assertNoErrors();
    }

    @Test
    public void getModeledObjectTest() {
        GetObjectResponse getObjectResponse = createGetObjectResponse();

        ResponseBytes<GetObjectResponse> responseBytes =
                ResponseBytes.fromByteArray(getObjectResponse,
                        myTestData.toString().getBytes(Charset.defaultCharset()));

        JsonObject getObjectJson = JsonObject.mapFrom(responseBytes.response().metadata())
                .map(json -> json.put("data", responseBytes.asUtf8String()))
                .get();

        PowerMockito.when(s3Client.getModeledObject(any(), anyString(), any())).thenAnswer(inv -> {
            String key = inv.getArgument(1);
            return key.equals(eventKey) ? Maybe.just(getObjectJson) : Maybe.empty();
        });

        String event = createEventWithData("getModeledObject", myTestData);
        jsEntity.asyncExecute(event)
                .doOnSuccess(resp -> {
                    assertThat(resp, is(not(emptyOrNullString())));
                    var result = respToMap(resp);
                    assertThat(result.get("good.metadata.contentEncoding"), is(getObjectResponse.contentEncoding()));
                    assertThat(result.get("good.metadata.contentLength"),
                            is(getObjectResponse.contentLength().toString()));
                    assertThat(result.get("good.metadata.eTag"), is(getObjectResponse.eTag()));
                    assertThat(respToMap((String) result.get("good.data")).get("name"), is(myTestData.name));
                })
                .test()
                .awaitCount(1)
                .assertNoErrors();
    }

    @Test
    public void getUnmodeledObjectAsBytesTest() {
        byte[] byteResponse = {72, 101, 108, 108, 111, 32, 102, 114, 111, 109, 32, 77, 111, 99, 107, 32, 83, 51, 33, (byte) 0xF0, (byte) 0xFF};
        PowerMockito.when(s3Client.getUnmodeledObjectAsBytes(any(), anyString(), any())).thenAnswer(inv -> {
            String key = inv.getArgument(1);
            return key.equals(eventKey) ? Maybe.just(byteResponse) : Maybe.empty();
        });

        String event = createEventWithData("getUnmodeledObjectAsBytes", myTestData);
        jsEntity.asyncExecute(event)
                .doOnSuccess(resp -> {
                    assertThat(resp, is(not(emptyOrNullString())));
                    var result = respToMap(resp);
                    byte[] goodBytes = toByteArray((List) result.get("good"));
                    assertThat(goodBytes, is(byteResponse));
                    assertThat(result.get("good.contentAsString"), is(new String(byteResponse, StandardCharsets.ISO_8859_1)));
                    assertThat(result.get("good.contentLength"), is(byteResponse.length));
                    assertThat(result.get("bad"), is(""));
                })
                .test()
                .awaitCount(1)
                .assertNoErrors();
    }

    @Test
    public void getStringTest() {
        final String getStringResponse = "Hello from Mock S3!";
        PowerMockito.when(s3Client.getUnmodeledObjectAsBytes(any(), anyString(), any())).thenAnswer(inv -> {
            String key = inv.getArgument(1);
            return key.equals(eventKey) ? Maybe.just(getStringResponse.getBytes()) : Maybe.empty();
        });

        String event = createEventWithData("getString", myTestData);
        jsEntity.asyncExecute(event)
                .doOnSuccess(resp -> {
                    assertThat(resp, is(not(emptyOrNullString())));
                    var result = respToMap(resp);
                    assertThat(result.get("good"), is(getStringResponse));
                    assertThat(result.get("bad"), is(""));
                })
                .test()
                .awaitCount(1)
                .assertNoErrors();
    }

    @Test
    public void putModeledObjectTest() {
        PutObjectResponse putObjectResponse = createPutObjectResponse();
        PowerMockito.when(s3Client.putModeledObject(any(), anyString(), any(), any())).thenReturn(Single.just(putObjectResponse));

        String event = createEventWithData("putModeledObject", myTestData);
        jsEntity.asyncExecute(event)
                .doOnSuccess(resp -> {
                    assertThat(resp, is(not(emptyOrNullString())));
                    var result = respToMap(resp);
                    assertThat(result.get("eTag"), is(putObjectResponse.eTag()));
                    assertThat(result.get("expiration"), is(putObjectResponse.expiration()));
                    assertThat(result.get("versionId"), is(putObjectResponse.versionId()));
                    var good = respToMap((String) result.get("good"));
                    assertThat(good.get("eTag"), is(putObjectResponse.eTag()));
                    assertThat(good.get("expiration"), is(putObjectResponse.expiration()));
                    assertThat(good.get("versionId"), is(putObjectResponse.versionId()));
                })
                .test()
                .awaitCount(1)
                .assertNoErrors();
    }

    @Test
    public void putUnmodeledObjectAsBytesTest() {
        PutObjectResponse putObjectResponse = createPutObjectResponse();
        PowerMockito.when(s3Client.putUnmodeledObjectAsBytes(any(), anyString(), any(), any()))
                .thenReturn(Single.just(putObjectResponse));

        JsS3Options s3Options = createS3Options();

        String event = createEvent("putUnmodeledObjectAsBytes",
                Pair.of("data", "test"),
                Pair.of("s3Options", s3Options));
        jsEntity.asyncExecute(event)
                .doOnSuccess(resp -> {
                    assertThat(resp, is(not(emptyOrNullString())));
                    var result = respToMap(resp);
                    System.out.println(result);
                    assertThat(result.get("eTag"), is(putObjectResponse.eTag()));
                    assertThat(result.get("expiration"), is(putObjectResponse.expiration()));
                    assertThat(result.get("versionId"), is(putObjectResponse.versionId()));
                    assertThat(result.get("dataToStore"), is("test"));
                    assertThat(JsonObject.of((Map<String, Object>) result.get("s3Options")),
                            is(JsonObject.mapFrom(s3Options).get()));
                    var good = respToMap((String) result.get("good"));
                    assertThat(good.get("eTag"), is(putObjectResponse.eTag()));
                    assertThat(good.get("expiration"), is(putObjectResponse.expiration()));
                    assertThat(good.get("versionId"), is(putObjectResponse.versionId()));
                })
                .test()
                .awaitCount(1)
                .assertNoErrors();
    }

    @Test
    public void getAndPutUnmodeledObjectAsBytes() {
        byte[] byteResponse = {72, 101, 108, 108, 111, 32, 102, 114, 111, 109, 32, 77, 111, 99, 107, 32, 83, 51, 33, (byte) 0xF0, (byte) 0xFF};
        PowerMockito.when(s3Client.getUnmodeledObjectAsBytes(any(), anyString(), any())).thenAnswer(inv -> {
            String key = inv.getArgument(1);
            return key.equals(eventKey) ? Maybe.just(byteResponse) : Maybe.empty();
        });
        PutObjectResponse putObjectResponse = createPutObjectResponse();
        PowerMockito.when(s3Client.putUnmodeledObjectAsBytes(any(), anyString(), any(), any())).thenAnswer(inv -> {
            byte[] arg = inv.getArgument(2);
            assertThat(arg, is(byteResponse));
            return Single.just(putObjectResponse);
        });

        String event = createEventWithData("getAndPutUnmodeledObjectAsBytes", myTestData);
        jsEntity.asyncExecute(event)
                .doOnSuccess(resp -> {
                    assertThat(resp, is(not(emptyOrNullString())));
                    var result = respToMap(resp);
                    System.out.println(result);
                    assertThat(result.get("versionId"), is(putObjectResponse.versionId()));
                    assertThat(result.get("eTag"), is(putObjectResponse.eTag()));
                    assertThat(result.get("expiration"), is(putObjectResponse.expiration()));
                })
                .test()
                .awaitCount(1)
                .assertNoErrors();
    }

    @Test
    public void putStringTest() {
        PutObjectResponse putObjectResponse = createPutObjectResponse();
        PowerMockito.when(s3Client.putUnmodeledObjectAsBytes(any(), anyString(), any(), any())).thenReturn(Single.just(putObjectResponse));

        String event = createEventWithData("putString", myTestData.toString());
        jsEntity.asyncExecute(event)
                .doOnSuccess(resp -> {
                    assertThat(resp, is(not(emptyOrNullString())));
                    var result = respToMap(resp);
                    assertThat(result.get("eTag"), is(putObjectResponse.eTag()));
                    assertThat(result.get("expiration"), is(putObjectResponse.expiration()));
                    assertThat(result.get("versionId"), is(putObjectResponse.versionId()));
                    var good = respToMap((String) result.get("good"));
                    assertThat(good.get("eTag"), is(putObjectResponse.eTag()));
                    assertThat(good.get("expiration"), is(putObjectResponse.expiration()));
                    assertThat(good.get("versionId"), is(putObjectResponse.versionId()));
                })
                .test()
                .awaitCount(1)
                .assertNoErrors();
    }

    @Test
    public void updateModeledObjectTest() {
        String errorText = "Not found";
        PutObjectResponse putObjectResponse = createPutObjectResponse();
        PowerMockito.when(s3Client.updateModeledObject(any(), anyString(), any(), any())).thenAnswer(inv -> {
            String key = inv.getArgument(1);
            return key.equals(eventKey)
                    ? Single.just(putObjectResponse)
                    : Single.error(new NotFoundException(errorText));
        });

        String event = createEventWithData("updateModeledObject", myTestData);
        jsEntity.asyncExecute(event)
                .doOnSuccess(resp -> {
                    assertThat(resp, is(not(emptyOrNullString())));
                    var result = respToMap(resp);
                    assertThat(result.get("bad").toString(), containsString(NotFoundException.class.getSimpleName()));
                    assertThat(result.get("bad").toString(), containsString(errorText));
                    assertThat(result.get("eTag"), is(putObjectResponse.eTag()));
                    assertThat(result.get("expiration"), is(putObjectResponse.expiration()));
                    assertThat(result.get("versionId"), is(putObjectResponse.versionId()));
                    var good = respToMap((String) result.get("good"));
                    assertThat(good.get("eTag"), is(putObjectResponse.eTag()));
                    assertThat(good.get("expiration"), is(putObjectResponse.expiration()));
                    assertThat(good.get("versionId"), is(putObjectResponse.versionId()));
                })
                .test()
                .awaitCount(1)
                .assertNoErrors();
    }

    @Test
    public void updateUnmodeledObjectAsBytesTest() {
        String errorText = "Not found";
        PutObjectResponse putObjectResponse = createPutObjectResponse();
        PowerMockito.when(s3Client.updateUnmodeledObjectAsBytes(any(), anyString(), any(), any())).thenAnswer(inv -> {
            String key = inv.getArgument(1);
            return key.equals(eventKey)
                    ? Single.just(putObjectResponse)
                    : Single.error(new NotFoundException(errorText));
        });

        JsS3Options s3Options = createS3Options();

        String event = createEvent("updateUnmodeledObjectAsBytes",
                Pair.of("data", myTestData.toString()),
                Pair.of("s3Options", s3Options));

        jsEntity.asyncExecute(event)
                .doOnSuccess(resp -> {
                    assertThat(resp, is(not(emptyOrNullString())));
                    var result = respToMap(resp);
                    assertThat(result.get("bad").toString(), containsString(NotFoundException.class.getSimpleName()));
                    assertThat(result.get("bad").toString(), containsString(errorText));
                    assertThat(result.get("eTag"), is(putObjectResponse.eTag()));
                    assertThat(result.get("expiration"), is(putObjectResponse.expiration()));
                    assertThat(result.get("versionId"), is(putObjectResponse.versionId()));
                    assertThat(result.get("dataToStore"), is(myTestData.toString()));
                    assertThat(JsonObject.of((Map<String, Object>) result.get("s3Options")),
                            is(JsonObject.mapFrom(s3Options).get()));
                    var good = respToMap((String) result.get("good"));
                    assertThat(good.get("eTag"), is(putObjectResponse.eTag()));
                    assertThat(good.get("expiration"), is(putObjectResponse.expiration()));
                    assertThat(good.get("versionId"), is(putObjectResponse.versionId()));
                })
                .test()
                .awaitCount(1)
                .assertNoErrors();
    }

    @Test
    public void updateStringTest() {
        String errorText = "Not found";
        PutObjectResponse putObjectResponse = createPutObjectResponse();
        PowerMockito.when(s3Client.updateUnmodeledObjectAsBytes(any(), anyString(), any(), any())).thenAnswer(inv -> {
            String key = inv.getArgument(1);
            return key.equals(eventKey)
                    ? Single.just(putObjectResponse)
                    : Single.error(new NotFoundException(errorText));
        });

        String event = createEventWithData("updateString", myTestData.toString());
        jsEntity.asyncExecute(event)
                .doOnSuccess(resp -> {
                    assertThat(resp, is(not(emptyOrNullString())));
                    var result = respToMap(resp);
                    assertThat(result.get("bad").toString(), containsString(NotFoundException.class.getSimpleName()));
                    assertThat(result.get("bad").toString(), containsString(errorText));
                    assertThat(result.get("eTag"), is(putObjectResponse.eTag()));
                    assertThat(result.get("expiration"), is(putObjectResponse.expiration()));
                    assertThat(result.get("versionId"), is(putObjectResponse.versionId()));
                    var good = respToMap((String) result.get("good"));
                    assertThat(good.get("eTag"), is(putObjectResponse.eTag()));
                    assertThat(good.get("expiration"), is(putObjectResponse.expiration()));
                    assertThat(good.get("versionId"), is(putObjectResponse.versionId()));
                })
                .test()
                .awaitCount(1)
                .assertNoErrors();
    }

    @Test
    public void listObjectsTest() {
        ListObjectsV2Response response1 = createListObjectsV2Response();
        PowerMockito.when(s3Client.listObjects(any(), anyString(), any())).thenAnswer(inv -> {
            String key = inv.getArgument(1);
            return key.equals(eventKey)
                    ? Maybe.just(response1)
                    : Maybe.empty();
        });

        ListObjectsV2Response response2 = createListObjectsV2Response();
        PowerMockito.when(s3Client.listNextBatchOfObjects(any(), anyString(), anyString(), any())).thenAnswer(inv -> {
            String token = inv.getArgument(2);
            return token.equals(response1.continuationToken())
                    ? Maybe.just(response2)
                    : Maybe.empty();
        });

        JsS3Options s3Options = createS3Options();

        String event = createEvent("list",
                Pair.of("data", myTestData),
                Pair.of("s3Options", s3Options));
        jsEntity.asyncExecute(event)
                .doOnSuccess(resp -> {
                    assertThat(resp, is(not(emptyOrNullString())));
                    var result = respToMap(resp);
                    assertThat(result.get("initial.contents[0].ownerId"), is(response1.contents().get(0).owner().id()));
                    assertThat(result.get("next.contents[0].ownerId"), is(response2.contents().get(0).owner().id()));

                    var initial = respToMap(result.get("initial").toString());
                    var next = respToMap(result.get("next").toString());
                    compareListObjectsV2Response(initial, response1);
                    compareListObjectsV2Response(next, response2);
                })
                .test()
                .awaitCount(1)
                .assertNoErrors();
    }

    @Test
    public void listObjectVersionsTest() {
        ListObjectVersionsResponse response = createListObjectVersionsResponse();
        PowerMockito.when(s3Client.listObjectVersions(any(), anyString(), any())).thenAnswer(inv -> {
            String key = inv.getArgument(1);
            return key.equals(eventKey)
                    ? Maybe.just(response)
                    : Maybe.empty();
        });

        JsS3Options s3Options = createS3Options();

        String event = createEvent("listObjectVersions",
                Pair.of("s3Options", s3Options));
        jsEntity.asyncExecute(event)
                .doOnSuccess(resp -> {
                    assertThat(resp, is(not(emptyOrNullString())));
                    var result = respToMap(resp);
                    assertThat(result.get("good"), is(not(nullValue())));
                    assertThat(result.get("good").toString(), is(not(emptyOrNullString())));
                    var good = respToMap(result.get("good").toString());
                    compareListObjectVersionsResponse(good, response);
                })
                .test()
                .awaitCount(1)
                .assertNoErrors();
    }

    @Test
    public void deleteObjectTest() {
        String errorText = "Not found";
        PowerMockito.when(s3Client.deleteObject(any(), anyString())).thenAnswer(inv -> {
            String key = inv.getArgument(1);
            return key.equals(eventKey) ? Single.just(true) : Single.error(new NotFoundException(errorText));
        });

        String event = createEventWithData("deleteObject", myTestData.toString());
        jsEntity.asyncExecute(event)
                .doOnSuccess(resp -> {
                    assertThat(resp, is(not(emptyOrNullString())));
                    var result = respToMap(resp);
                    assertThat(result.get("good"), is(true));
                    assertThat(result.get("bad").toString(), containsString(NotFoundException.class.getSimpleName()));
                    assertThat(result.get("bad").toString(), containsString(errorText));
                })
                .test()
                .awaitCount(1)
                .assertNoErrors();
    }

    @Test
    public void deleteObjectsTest() {
        String errorText = "Not found";
        PowerMockito.when(s3Client.deleteObjects(any(), anyList())).thenAnswer(inv -> {
            Object arg2 = inv.getArgument(1);
            String key = (String) ((List) arg2).get(0);
            return key.equals(eventKey) ? Single.just(Lists.newArrayList(eventKey)) :
                    Single.error(new NotFoundException(errorText));
        });

        String event = createEvent(List.of(
                Pair.of("type", "deleteObjects"),
                Pair.of("s3Type", "EPHEMERAL"),
                Pair.of("keys", Lists.newArrayList(eventKey))));
        jsEntity.asyncExecute(event)
                .doOnSuccess(resp -> {
                    assertThat(resp, is(not(emptyOrNullString())));
                    var result = respToMap(resp);
                    assertThat(result.get("good").toString(), containsString("{deleted=[" + eventKey + "]}"));
                    assertThat(result.get("bad").toString(), containsString(NotFoundException.class.getSimpleName()));
                    assertThat(result.get("bad").toString(), containsString(errorText));
                })
                .test()
                .awaitCount(1)
                .assertNoErrors();
    }

    @Test
    public void deleteObjectTestV2() {
        String errorText = "Not found";
        PowerMockito.when(s3Client.deleteObjectV2(any(), anyString(), any())).thenAnswer(inv -> {
            String key = inv.getArgument(1);
            DeleteObjectResponse response = DeleteObjectResponse.builder()
                    .deleteMarker(true)
                    .versionId("versionId")
                    .build();
            return key.equals(eventKey) ? Single.just(response) : Single.error(new NotFoundException(errorText));
        });

        String event = createEvent(List.of(
                Pair.of("type", "deleteObjectV2"),
                Pair.of("s3Type", "EPHEMERAL"),
                Pair.of("key", eventKey)));
        jsEntity.asyncExecute(event)
                .doOnSuccess(resp -> {
                    assertThat(resp, is(not(emptyOrNullString())));
                    Map<String, Object> result = respToMap(resp);
                    assertNotNull(result);
                    Map<String, Object> good = (Map<String, Object>) result.get("good");
                    assertNotNull(good);
                    assertEquals("versionId", good.get("versionId"));
                    assertEquals(true, good.get("deleteMarker"));
                })
                .test()
                .awaitCount(1)
                .assertNoErrors();

        String event2 = createEvent(List.of(
                Pair.of("type", "deleteObjectV2"),
                Pair.of("s3Type", "EPHEMERAL"),
                Pair.of("key", "invalidKey")));
        jsEntity.asyncExecute(event2)
                .test()
                .awaitCount(1)
                .assertErrorMessage(errorText);
    }

    @Test
    public void deleteObjectsV2Test() {
        String errorText = "Not found";
        String errorCode = "404";
        PowerMockito.when(s3Client.deleteObjectsV2(any(), anyList(), any())).thenAnswer(inv -> {
            Object arg2 = inv.getArgument(1);
            String key = (String) ((List) arg2).get(0);
            DeleteObjectsResponse response;
            if (key.equals(eventKey)) {
                response = DeleteObjectsResponse.builder()
                        .deleted(List.of(DeletedObject.builder()
                                .key(key)
                                .versionId("versionId")
                                .deleteMarker(true)
                                .deleteMarkerVersionId("versionId")
                                .build())).build();
            } else {
                response = DeleteObjectsResponse.builder().errors(List.of(S3Error.builder()
                        .key(key)
                        .versionId("versionId")
                        .message(errorText)
                        .code(errorCode)
                        .build()))
                        .build();
            }
            return Single.just(response);
        });

        String event = createEvent(List.of(
                Pair.of("type", "deleteObjectsV2"),
                Pair.of("s3Type", "EPHEMERAL"),
                Pair.of("keys", Lists.newArrayList(eventKey))));
        jsEntity.asyncExecute(event)
                .doOnSuccess(resp -> {
                    assertThat(resp, is(not(emptyOrNullString())));
                    Map<String, Object> result = respToMap(resp);
                    assertNotNull(result);
                    Map<String, Object> good = (Map<String, Object>) result.get("good");
                    assertNotNull(good);
                    List<Object> deleted = (List<Object>) good.get("deleted");
                    assertNotNull(deleted);
                    assertEquals(1, deleted.size());
                    Map<String, Object> deletedItem = (Map<String, Object>) deleted.get(0);
                    assertNotNull(deletedItem);
                    assertEquals(eventKey, deletedItem.get("key"));
                    assertEquals(true, deletedItem.get("deleteMarker"));
                    assertEquals("versionId", deletedItem.get("versionId"));
                    assertEquals("versionId", deletedItem.get("deleteMarkerVersionId"));
                })
                .test()
                .awaitCount(1)
                .assertNoErrors();

        String event2 = createEvent(List.of(
                Pair.of("type", "deleteObjectsV2"),
                Pair.of("s3Type", "EPHEMERAL"),
                Pair.of("keys", Lists.newArrayList("invalidKey"))));
        jsEntity.asyncExecute(event2)
                .doOnSuccess(resp -> {
                    assertThat(resp, is(not(emptyOrNullString())));
                    Map<String, Object> result = respToMap(resp);
                    assertNotNull(result);
                    Map<String, Object> good = (Map<String, Object>) result.get("good");
                    assertNotNull(good);
                    List<Object> errors = (List<Object>) good.get("errors");
                    assertNotNull(errors);
                    assertEquals(1, errors.size());
                    Map<String, Object> errorItem = (Map<String, Object>) errors.get(0);
                    assertNotNull(errorItem);
                    assertEquals("invalidKey", errorItem.get("key"));
                    assertEquals("versionId", errorItem.get("versionId"));
                    assertEquals(errorText, errorItem.get("message"));
                    assertEquals(errorCode, errorItem.get("code"));
                })
                .test()
                .awaitCount(1)
                .assertNoErrors();
    }

    @Test
    public void getPresignedTest() {
        String errorText = "Not found";
        String presignedUrl = "https://devkubvir-devtest03-dnp-dynamic.s3.amazonaws" +
                ".com/dynamic/default/s3ClientAppRx-Tester/test-json-object?response-content-disposition=attachment" +
                "%3B%20filename%3Dhello_world.txt&X-Amz-Algorithm=AWS4-HMAC-SHA256&X-Amz-Date=20201106T170647Z&X-Amz" +
                "-SignedHeaders=host&X-Amz-Expires=600&X-Amz-Credential=AKIA3NHCGESS7PZXS6WR%2F20201106%2Fus-east-1" +
                "%2Fs3%2Faws4_request&X-Amz-Signature=3705c0ed13ea44de40a05ae4e81ebd8d2e5c2288e06749ec899749b2dc1bc9d2";
        byte[] bytes = myTestData.toString().getBytes(StandardCharsets.UTF_8);

        PowerMockito.when(s3Client.getPresignedUrl(any(), anyString(), anyInt(), any())).thenReturn(Single.just(presignedUrl));
        PowerMockito.when(s3Client.getPresignedObjectBytes(anyString())).thenAnswer(inv -> {
            String url = inv.getArgument(0);
            return url.equals(presignedUrl) ? Single.just(bytes) : Single.error(new NotFoundException(errorText));
        });

        JsS3Options s3Options = createS3Options().withCustomFilenameForDownload("hello.txt");
        String event = createEvent("presigned",
                Pair.of("data", bytes),
                Pair.of("s3Options", s3Options));
        System.out.println(event);
        jsEntity.asyncExecute(event)
                .doOnSuccess(resp -> {
                    assertThat(resp, is(not(emptyOrNullString())));
                    var result = respToMap(resp);
                    assertThat(result.get("url"), is(presignedUrl));
                    assertTrue(result.get("url").toString().contains("response-content-disposition"));
                    byte[] objBytes = toByteArray((List) result.get("obj"));
                    var retrievedData = Json.decodeValue(new String(objBytes), MyTestData.class).get();
                    assertThat(retrievedData.name, is(myTestData.name));
                    assertThat(retrievedData.index, is(myTestData.index));
                    assertThat(retrievedData.value, is(myTestData.value));
                })
                .test()
                .awaitCount(1)
                .assertNoErrors();
    }

    @SuppressWarnings("unchecked")
    @Test
    public void getPresignedObjectStringNull() {
        PowerMockito.when(s3Client.getPresignedObjectBytes(any())).thenAnswer(inv ->
                Single.fromCallable(() -> {
                    throw new NullPointerException();
                }));

        String event = createEvent("getPresignedObjectString", Pair.of("url", null));
        jsEntity.asyncExecute(event)
                .test()
                .awaitCount(1)
                .assertError(BadRequestException.class)
                .assertError(ex -> ex.getMessage().equals(NullPointerException.class.getName()));
    }

    @Test
    public void generateAndPutPresignedTest() {
        String errorText = "Failed to write";
        final String dummyHttpBody = "dummyContent";
        String presignedUrl = "https://devkubvir-devtest03-dnp-dynamic.s3.amazonaws" +
                ".com/dynamic/default/tlqe-jswvtestapp/testFacts2xyz?X-Amz-Security-Token=FwoGZXIvYXdzEP%2F%2F%2F%2F" +
                "%2F%2F%2F%2F%2F%2F%2FwEaDAn1Ho7U%2BabuLuz4eiKGAcUvDEglMxRc4GdimxEpX0gM3phqe2CjVrzulyCCfJkAvl" +
                "%2BHLxQiZjHdhK8ljrAlTmpw8dcA" +
                "%2F5t6mboP5x3Mvcr5Nu5HeoroWHpoxwY7rVAS5w0JZy08RAoHiku8nrPDbgwxeDHiI0jZ9m3Hc1uhge1KMCxv8LVF19ZnKZweL" +
                "%2BhDSu3BT1pjKNXDgooGMigUu%2FC4UrpeHyqASRMbCU4IQNdBQnLJshTYGYqHhiEUpE7uoxsZ6BNr&X-Amz-Algorithm=AWS4" +
                "-HMAC-SHA256&X-Amz-Date=20210914T170638Z&X-Amz-SignedHeaders=host%3Bx-amz-server-side-encryption&X" +
                "-Amz-Expires=600&X-Amz-Credential=ASIA4PSPCSVGI5DEUXMP%2F20210914%2Fus-east-1%2Fs3%2Faws4_request&X" +
                "-Amz-Signature=9229f09d1d6cd5fdcc0fa2d586852e4dfa5ea03f5055f25355045dcdf1fdf28c";
        byte[] bytes = myTestData.toString().getBytes(StandardCharsets.UTF_8);

        PowerMockito.when(s3Client.generatePresignedUrl(any())).thenReturn(Single.just(presignedUrl));
        PowerMockito.when(s3Client.putPresignedObjectBytes(anyString(), any(), any())).thenAnswer(inv -> {
            String url = inv.getArgument(0);
            HttpResponse<String> httpResponse = mock(HttpResponse.class);
            Mockito.when(httpResponse.statusCode()).thenReturn(200);
            Mockito.when(httpResponse.body()).thenReturn(dummyHttpBody);

            return url.equals(presignedUrl) ? Single.just(httpResponse) : Single.error(new Exception(errorText));
        });

        String event = createEvent("putPresignedObject",
                Pair.of("requestType", "PUT_OBJECT"),
                Pair.of("data", bytes));
        System.out.println(event);
        jsEntity.asyncExecute(event)
                .doOnSuccess(resp -> {
                    assertThat(resp, is(not(emptyOrNullString())));
                    var result = respToMap(resp);
                    assertThat(result.get("url"), is(presignedUrl));
                    assertThat(result.get("statusCode"), is(200));
                    assertThat(result.get("httpBody"), is(dummyHttpBody));
                })
                .test()
                .awaitCount(1)
                .assertNoErrors();

    }

    @Test
    public void createMultipartUploadTest() {
        CreateMultipartUploadResponse createMultipartUploadResponse = createMultipartUploadResponse();

        PowerMockito.when(s3Client.createMultipartUpload(any(), anyString())).thenAnswer(inv -> {
            String key = inv.getArgument(1);
            return key.equals(eventKey) ? Single.just(createMultipartUploadResponse)
                    : Single.error(new RuntimeException("createMultipartUpload BadKey"));
        });

        String event = createEvent("createMultipartUpload");
        jsEntity.asyncExecute(event)
                .doOnSuccess(resp -> {
                    assertThat(resp, is(not(emptyOrNullString())));
                    var result = respToMap(resp);
                    assertThat(result.get("abortDate"), is(createMultipartUploadResponse.abortDate().toString()));
                    assertThat(result.get("abortRuleId"), is(createMultipartUploadResponse.abortRuleId()));
                    assertThat(result.get("bucket"), is(createMultipartUploadResponse.bucket()));
                    assertThat(result.get("key"), is(createMultipartUploadResponse.key()));
                    assertThat(result.get("requestCharged"),
                            is(createMultipartUploadResponse.requestChargedAsString()));
                    assertThat(result.get("serverSideEncryption"),
                            is(createMultipartUploadResponse.serverSideEncryptionAsString()));
                    assertThat(result.get("sseCustomerAlgorithm"),
                            is(createMultipartUploadResponse.sseCustomerAlgorithm()));
                    assertThat(result.get("sseCustomerKeyMD5"), is(createMultipartUploadResponse.sseCustomerKeyMD5()));
                    assertThat(result.get("uploadId"), is(createMultipartUploadResponse.uploadId()));
                    var jsUploadResponse = respToMap((String) result.get("good"));
                    assertThat(jsUploadResponse.get("abortDate"),
                            is(createMultipartUploadResponse.abortDate().toString()));
                    assertThat(jsUploadResponse.get("abortRuleId"), is(createMultipartUploadResponse.abortRuleId()));
                    assertThat(jsUploadResponse.get("bucket"), is(createMultipartUploadResponse.bucket()));
                    assertThat(jsUploadResponse.get("key"), is(createMultipartUploadResponse.key()));
                    assertThat(jsUploadResponse.get("requestCharged"),
                            is(createMultipartUploadResponse.requestChargedAsString()));
                    assertThat(jsUploadResponse.get("serverSideEncryption"),
                            is(createMultipartUploadResponse.serverSideEncryptionAsString()));
                    assertThat(jsUploadResponse.get("sseCustomerAlgorithm"),
                            is(createMultipartUploadResponse.sseCustomerAlgorithm()));
                    assertThat(jsUploadResponse.get("sseCustomerKeyMD5"),
                            is(createMultipartUploadResponse.sseCustomerKeyMD5()));
                    assertThat(jsUploadResponse.get("uploadId"), is(createMultipartUploadResponse.uploadId()));
                })
                .test()
                .awaitCount(1)
                .assertNoErrors();
    }

    @Test
    public void uploadPartTest() {
        CompletedPart completedPart = CompletedPart.builder()
                .partNumber(1)
                .eTag("tag1")
                .build();

        PowerMockito.when(s3Client.uploadPart(any(), anyString(), any(ByteBuffer.class), anyInt(), anyString())).thenAnswer(inv -> {
            String key = inv.getArgument(1);
            return key.equals(eventKey) ? Single.just(completedPart)
                    : Single.error(new RuntimeException("uploadPart BadKey"));
        });

        String event = createEvent("uploadPart",
                Pair.of("buffer", ByteBuffer.wrap("test".getBytes())),
                Pair.of("partNumber", 1),
                Pair.of("uploadId", "testId"));
        jsEntity.asyncExecute(event)
                .doOnSuccess(resp -> {
                    assertThat(resp, is(not(emptyOrNullString())));
                    var result = respToMap(resp);
                    assertThat(result.get("partNumber"), is(completedPart.partNumber()));
                    assertThat(result.get("eTag"), is(completedPart.eTag()));
                    var jsUploadResponse = respToMap((String) result.get("good"));
                    assertThat(jsUploadResponse.get("partNumber"), is(completedPart.partNumber()));
                    assertThat(jsUploadResponse.get("eTag"), is(completedPart.eTag()));
                })
                .test()
                .awaitCount(1)
                .assertNoErrors();
    }

    @Test
    public void completeMultipartUploadTest() {
        CompleteMultipartUploadResponse completeResponse = CompleteMultipartUploadResponse.builder()
                .location("my-location")
                .key(eventKey)
                .expiration("never")
                .eTag("testTag")
                .serverSideEncryption(ServerSideEncryption.AES256)
                .versionId("1")
                .ssekmsKeyId("just a key")
                .requestCharged(RequestCharged.REQUESTER)
                .build();

        PowerMockito.when(s3Client.completeMultipartUpload(any(), anyString(), any(List.class), anyString())).thenAnswer(inv -> {
            String key = inv.getArgument(1);
            return key.equals(eventKey) ? Single.just(completeResponse)
                    : Single.error(new RuntimeException("completeMultipartUpload BadKey"));
        });

        JsCompletedPart completedPart1 = new JsCompletedPart()
                .withPartNumber(1)
                .withgetEtag("testTag");

        JsCompletedPart completedPart2 = new JsCompletedPart()
                .withPartNumber(2)
                .withgetEtag("testTag");

        String event = createEvent("completeMultipartUpload",
                Pair.of("parts", Lists.newArrayList(completedPart1, completedPart2)),
                Pair.of("uploadId", "testId"));
        jsEntity.asyncExecute(event)
                .doOnSuccess(resp -> {
                    assertThat(resp, is(not(emptyOrNullString())));
                    var result = respToMap(resp);
                    assertThat(result.get("location"), is(completeResponse.location()));
                    assertThat(result.get("key"), is(completeResponse.key()));
                    assertThat(result.get("expiration"), is(completeResponse.expiration()));
                    assertThat(result.get("eTag"), is(completeResponse.eTag()));
                    assertThat(result.get("serverSideEncryption"), is(completeResponse.serverSideEncryptionAsString()));
                    assertThat(result.get("versionId"), is(completeResponse.versionId()));
                    assertThat(result.get("ssekmsKeyId"), is(completeResponse.ssekmsKeyId()));
                    assertThat(result.get("requestCharged"), is(completeResponse.requestChargedAsString()));
                    var jsCompleteResponse = respToMap((String) result.get("good"));
                    assertThat(jsCompleteResponse.get("location"), is(completeResponse.location()));
                    assertThat(jsCompleteResponse.get("key"), is(completeResponse.key()));
                    assertThat(jsCompleteResponse.get("expiration"), is(completeResponse.expiration()));
                    assertThat(jsCompleteResponse.get("eTag"), is(completeResponse.eTag()));
                    assertThat(jsCompleteResponse.get("serverSideEncryption"),
                            is(completeResponse.serverSideEncryptionAsString()));
                    assertThat(jsCompleteResponse.get("versionId"), is(completeResponse.versionId()));
                    assertThat(jsCompleteResponse.get("ssekmsKeyId"), is(completeResponse.ssekmsKeyId()));
                    assertThat(jsCompleteResponse.get("requestCharged"), is(completeResponse.requestChargedAsString()));
                })
                .test()
                .awaitCount(1)
                .assertNoErrors();
    }

    @Test
    public void abortMultipartUploadTest() {
        AbortMultipartUploadResponse abortMultipartUploadResponse = AbortMultipartUploadResponse.builder()
                .requestCharged(RequestCharged.REQUESTER)
                .build();

        PowerMockito.when(s3Client.abortMultipartUpload(any(), anyString(), anyString())).thenAnswer(inv -> {
            String key = inv.getArgument(1);
            return key.equals(eventKey) ? Single.just(abortMultipartUploadResponse)
                    : Single.error(new RuntimeException("abortMultipartUpload BadKey"));
        });

        String event = createEvent("abortMultipartUpload",
                Pair.of("uploadId", "testId"));
        jsEntity.asyncExecute(event)
                .doOnSuccess(resp -> {
                    assertThat(resp, is(not(emptyOrNullString())));
                    var result = respToMap(resp);
                    assertThat(result.get("requestCharged"), is(abortMultipartUploadResponse.requestChargedAsString()));
                    var jsUploadResponse = respToMap((String) result.get("good"));
                    assertThat(jsUploadResponse.get("requestCharged"),
                            is(abortMultipartUploadResponse.requestChargedAsString()));
                })
                .test()
                .awaitCount(1)
                .assertNoErrors();
    }

    @Test
    public void generatePresignedUrlTest_Get() {
        String mockPresignedUrl = "mock-presigned-url-to-get-object";
        PowerMockito.when(s3Client.generatePresignedUrl(any())).thenAnswer(inv -> {
            Assert.assertEquals(1, inv.getArguments().length);
            Assert.assertTrue(inv.getArgument(0) instanceof S3PresignedToGetRequest);

            S3PresignedToGetRequest request = inv.getArgument(0);
            Assert.assertEquals("DYNAMIC", request.getS3Type().toString());
            Assert.assertEquals("testObject", request.getKeyRelative());
            Assert.assertEquals(10, request.getSignatureValidityInMins());
            Assert.assertNotNull(request.getUrlParams());
            Assert.assertEquals("contentDisposition", request.getUrlParams().getContentDisposition());
            Assert.assertEquals("contentType", request.getUrlParams().getContentType());
            return Single.just(mockPresignedUrl);
        });

        String event = createEvent("generatePresignedUrl",
                Pair.of("requestType", "GET_OBJECT"));
        jsEntity.asyncExecute(event)
                .doOnSuccess(resp -> {
                    assertThat(resp, is(not(emptyOrNullString())));
                    assertThat(resp, is(mockPresignedUrl));
                })
                .doOnError(Throwable::printStackTrace)
                .test()
                .awaitCount(1)
                .assertNoErrors();
    }

    @Test
    public void generatePresignedUrlV2Test() {
        String mockPresignedUrlToGet = "mock-presigned-url-to-get-object";
        String mockPresignedUrlToPut = "mock-presigned-url-to-put-object";
        PowerMockito.when(s3Client.generatePresignedUrlV2(any())).thenAnswer(inv -> {
            S3PresignedRequest request = inv.getArgument(0);
            Assert.assertEquals("DYNAMIC", request.getS3Type().toString());
            Assert.assertEquals("testObject", request.getKeyRelative());
            Assert.assertEquals(10, request.getSignatureValidityInMins());
            Assert.assertNotNull(request.getUrlParams());
            Assert.assertEquals("contentDisposition", request.getUrlParams().getContentDisposition());
            Assert.assertEquals("contentType", request.getUrlParams().getContentType());
            if (request instanceof S3PresignedToGetRequest) {
                return Single.just(mockPresignedUrlToGet);
            } else if (request instanceof S3PresignedToPutRequest) {
                return Single.just(mockPresignedUrlToPut);
            } else {
                return Single.error(new BadRequestException("unsupported request type"));
            }
        });

        String event = createEvent("generatePresignedUrlV2", Pair.of("requestType", "GET_OBJECT"));
        jsEntity.asyncExecute(event)
                .doOnSuccess(resp -> {
                    assertThat(resp, is(not(emptyOrNullString())));
                    assertThat(resp, is(mockPresignedUrlToGet));
                })
                .doOnError(throwable -> {
                    throwable.printStackTrace();
                })
                .test()
                .awaitCount(1)
                .assertNoErrors();

        String event2 = createEvent("generatePresignedUrlV2", Pair.of("requestType", "PUT_OBJECT"));
        jsEntity.asyncExecute(event2)
                .doOnSuccess(resp -> {
                    assertThat(resp, is(not(emptyOrNullString())));
                    assertThat(resp, is(mockPresignedUrlToPut));
                })
                .doOnError(throwable -> {
                    throwable.printStackTrace();
                })
                .test()
                .awaitCount(1)
                .assertNoErrors();
    }

    @Test
    public void copyObject() {
        PutObjectResponse putObjectResponse = createPutObjectResponse();

        PowerMockito.when(s3Client.copyObject(any(), anyString(), any(), anyString(), any())).thenAnswer(inv -> {
            return Single.just(putObjectResponse);
        });

        String event = createEvent("copyObject",
                Pair.of("sourceS3Type", "DYNAMIC"),
                Pair.of("sourceKeyRelative", "sourceKey"),
                Pair.of("destinationS3Type", "DYNAMIC"),
                Pair.of("destinationKeyRelative", "destinationKey"));
        jsEntity.asyncExecute(event)
                .doOnSuccess(resp -> {
                    assertThat(resp, is(not(emptyOrNullString())));
                    var result = respToMap((resp));
                    Map<String, String> good = (Map<String, String>) result.get("good");
                    assertEquals(good.get("eTag"), "my-tag");
                })
                .doOnError(Throwable::printStackTrace)
                .test()
                .awaitCount(1)
                .assertNoErrors();
    }

    @Test
    public void copyPresignedUrlObject() {
        PutObjectResponse putObjectResponse = createPutObjectResponse();

        PowerMockito.when(s3Client.copyPresignedURLObject(any(), any(), any())).thenAnswer(inv -> {
            return Single.just(putObjectResponse);
        });

        String event = createEvent("copyPresignedUrlObject",
                Pair.of("sourcePresignedUrl", "presigned-url-of-some-object"),
                Pair.of("destinationS3Type", "DYNAMIC"),
                Pair.of("destinationKeyRelative", "destinationKey"));
        jsEntity.asyncExecute(event)
                .doOnSuccess(resp -> {
                    assertThat(resp, is(not(emptyOrNullString())));
                    var result = respToMap((resp));
                    Map<String, String> good = (Map<String, String>) result.get("good");
                    assertEquals(good.get("eTag"), "my-tag");
                })
                .doOnError(Throwable::printStackTrace)
                .test()
                .awaitCount(1)
                .assertNoErrors();
    }

    @Test   // TODO: Remove when TL-29686 is fixed
    public void testIncorrectGetAndPut() {
        AtomicReference<Byte[]> putBytes = new AtomicReference<>();
        PutObjectResponse putObjectResponse = createPutObjectResponse();
        PowerMockito.when(s3Client.putUnmodeledObjectAsBytes(any(), anyString(), any(), any())).thenAnswer(inv -> {
            byte[] bytes = inv.getArgument(2);
            Byte[] byteObject = ArrayUtils.toObject(bytes);
            putBytes.set(byteObject);
            return Single.just(putObjectResponse);
        });
        PowerMockito.when(s3Client.getUnmodeledObjectAsBytes(any(), anyString(), any())).thenAnswer(inv -> {
            return Maybe.fromCallable(() -> ArrayUtils.toPrimitive(putBytes.get()));
        });

        String event = createEventWithData("testIncorrectGetAndPut", myTestData);
        jsEntity.asyncExecute(event)
                .doOnSuccess(resp -> {
                    assertThat(resp, is(not(emptyOrNullString())));
                    var result = respToMap(resp);
                    System.out.println(result);
                    assertThat(result.get("getArray.contentAsString"), is("Hello from JavaScript!"));
                    assertThat(result.get("get.contentLength"), is(22));
                    var put = respToMap(result.get("put").toString());
                    assertThat(put.get("versionId"), is(putObjectResponse.versionId()));
                    assertThat(put.get("eTag"), is(putObjectResponse.eTag()));
                    assertThat(put.get("expiration"), is(putObjectResponse.expiration()));
                })
                .test()
                .awaitCount(1)
                .assertNoErrors();
    }

    private String createEventWithData(String type, Object data) {
        return createEvent(type, Pair.of("data", data));
    }

    private String createEvent(String type, Pair<String, Object>... elements) {
        List<Pair<String, Object>> coreList = Lists.newArrayList(
                Pair.of("type", type),
                Pair.of("s3Type", "EPHEMERAL"),
                Pair.of("key", eventKey));
        if (ArrayUtils.isNotEmpty(elements)) {
            coreList.addAll(Lists.newArrayList(elements));
        }
        return createEvent(coreList);
    }

    private String createEvent(List<Pair<String, Object>> elements) {
        Map<String, Object> event = Maps.newHashMap();
        elements.forEach(el -> event.put(el.getLeft(), el.getRight()));
        return Json.encode(event).orElse("");
    }

    private static GetObjectResponse createGetObjectResponse() {
        Map<String, String> meta = Map.of("deleteMarker", "false",
                "contentEncoding", "application/json",
                "contentLanguage", "en-us",
                "contentLength", "45",
                "eTag", "my-tag"
        );
        GetObjectResponse response = GetObjectResponse.builder()
                .deleteMarker(false)
                .contentEncoding("application/json")
                .contentLanguage("en-us")
                .contentLength(45L)
                .eTag("my-tag")
                .expiration(Instant.now().toString())
                .requestCharged(RequestCharged.REQUESTER)
                .versionId(uuid())
                .metadata(meta)
                .build();
        return response;
    }

    private PutObjectResponse createPutObjectResponse() {
        return PutObjectResponse.builder()
                .eTag("my-tag")
                .expiration(Instant.now().toString())
                .requestCharged(RequestCharged.REQUESTER)
                .versionId(uuid())
                .build();
    }

    private ListObjectsV2Response createListObjectsV2Response() {
        List<S3Object> contents = IntStream.range(0, 3)
                .mapToObj(i -> S3Object.builder()
                        .key("key-" + i)
                        .lastModified(Instant.now())
                        .eTag("tag-" + i)
                        .size(50L)
                        .storageClass("storageClass")
                        .owner(Owner.builder().id(uuid()).displayName("Me-" + i).build())
                        .build())
                .collect(Collectors.toList());

        return ListObjectsV2Response.builder()
                .isTruncated(true)
                .contents(contents)
                .maxKeys(100)
                .delimiter("/")
                .name("my-stuff")
                .commonPrefixes(CommonPrefix.builder().prefix("commonPrefix").build())
                .encodingType("application/json")
                .keyCount(contents.size())
                .continuationToken(uuid())
                .nextContinuationToken(uuid())
                .startAfter(uuid())
                .build();
    }

    private ListObjectVersionsResponse createListObjectVersionsResponse() {
        List<ObjectVersion> versions = IntStream.range(0, 3)
                .mapToObj(i -> ObjectVersion.builder()
                        .isLatest(true)
                        .versionId(uuid())
                        .key("key-" + i)
                        .lastModified(Instant.now())
                        .eTag("tag-" + i)
                        .size(50L)
                        .storageClass("storageClass")
                        .owner(Owner.builder().id(uuid()).displayName("Me-" + i).build())
                        .build())
                .collect(Collectors.toList());

        return ListObjectVersionsResponse.builder()
                .isTruncated(true)
                .versions(versions)
                .maxKeys(100)
                .delimiter("/")
                .name("my-stuff")
                .commonPrefixes(CommonPrefix.builder().prefix("commonPrefix").build())
                .encodingType("application/json")
                .versionIdMarker(uuid())
                .keyMarker(uuid())
                .nextKeyMarker(uuid())
                .nextVersionIdMarker(uuid())
                .build();
    }

    private CreateMultipartUploadResponse createMultipartUploadResponse() {
        return CreateMultipartUploadResponse.builder()
                .abortDate(Instant.now())
                .abortRuleId("abortRuleTest")
                .bucket("EPHEMERAL")
                .key(eventKey)
                .requestCharged(RequestCharged.REQUESTER)
                .serverSideEncryption(ServerSideEncryption.AES256)
                .sseCustomerAlgorithm("AES256")
                .sseCustomerKeyMD5("my_key")
                .uploadId(uuid())
                .build();
    }

    private JsS3Options createS3Options() {
        return new JsS3Options()
                .withMaxKeysToList(10)
                .withMetadataForUnmodeledObject(Map.of("f1", "v1"))
                .withCustomFilenameForDownload("test-file-name")
                .withVersionId("versionId")
                .withVersionIds(List.of("versionId"))
                .withKeyMarker("keyMarker")
                .withVersionIdMarker("versionIdMarker");
    }

    private void compareListObjectsV2Response(Map<String, Object> map, ListObjectsV2Response response) {
        assertThat(map.get("isTruncated"), is(response.isTruncated()));
        assertThat(map.get("name"), is(response.name()));
        assertThat(map.get("prefix"), is(response.prefix()));
        assertThat(map.get("delimiter"), is(response.delimiter()));
        assertThat(map.get("maxKeys"), is(response.maxKeys()));
        assertThat(map.get("encodingType"), is(response.encodingTypeAsString()));
        assertThat(map.get("keyCount"), is(response.keyCount()));
        assertThat(map.get("continuationToken"), is(response.continuationToken()));
        assertThat(map.get("nextContinuationToken"), is(response.nextContinuationToken()));
        assertThat(map.get("startAfter"), is(response.startAfter()));

        List<String> commonPrefixes = response.commonPrefixes().stream()
                .map(CommonPrefix::prefix).collect(Collectors.toList());
        assertThat(map.get("commonPrefixes"), is(commonPrefixes));

        List<Map<String, Object>> contents = response.contents().stream()
                .map(JsListObject::fromAwsResponse)
                .map(Json::encode)
                .filter(Try::isSuccess)
                .map(Try::get)
                .map(json -> Json.decodeValue(json, TypeReferences.MAP_STRING_OBJECT))
                .filter(Try::isSuccess)
                .map(Try::get)
                .collect(Collectors.toList());
        assertThat(map.get("contents"), is(contents));
    }

    private void compareListObjectVersionsResponse(Map<String, Object> map, ListObjectVersionsResponse response) {
        assertThat(map.get("isTruncated"), is(response.isTruncated()));
        assertThat(map.get("name"), is(response.name()));
        assertThat(map.get("prefix"), is(response.prefix()));
        assertThat(map.get("delimiter"), is(response.delimiter()));
        assertThat(map.get("maxKeys"), is(response.maxKeys()));
        assertThat(map.get("encodingType"), is(response.encodingTypeAsString()));
        assertThat(map.get("keyMarker"), is(response.keyMarker()));
        assertThat(map.get("nextKeyMarker"), is(response.nextKeyMarker()));
        assertThat(map.get("versionIdMarker"), is(response.versionIdMarker()));
        assertThat(map.get("nextVersionIdMarker"), is(response.nextVersionIdMarker()));

        List<String> commonPrefixes = response.commonPrefixes().stream()
                .map(CommonPrefix::prefix).collect(Collectors.toList());
        assertThat(map.get("commonPrefixes"), is(commonPrefixes));

        List<Map<String, Object>> versions = response.versions().stream()
                .map(JsObjectVersion::fromAwsResponse)
                .map(Json::encode)
                .filter(Try::isSuccess)
                .map(Try::get)
                .map(json -> Json.decodeValue(json, TypeReferences.MAP_STRING_OBJECT))
                .filter(Try::isSuccess)
                .map(Try::get)
                .collect(Collectors.toList());
        assertThat(map.get("versions"), is(versions));

        List<Map<String, Object>> deleteMarkers = response.deleteMarkers().stream()
                .map(JsDeleteMarkerEntry::fromAwsResponse)
                .map(Json::encode)
                .filter(Try::isSuccess)
                .map(Try::get)
                .map(json -> Json.decodeValue(json, TypeReferences.MAP_STRING_OBJECT))
                .filter(Try::isSuccess)
                .map(Try::get)
                .collect(Collectors.toList());
        assertThat(map.get("deleteMarkers"), is(deleteMarkers));
    }

    private Map<String, Object> respToMap(String resp) {
        return Json.decodeValue(resp, TypeReferences.MAP_STRING_OBJECT).orElse(Maps.newHashMap());
    }

    private byte[] toByteArray(List<Object> objectList) {
        Object[] arrayOfObjects = objectList.toArray();
        byte[] resultBytes = new byte[arrayOfObjects.length];
        for (int i = 0; i < arrayOfObjects.length; i++) {
            resultBytes[i] = ((Integer) arrayOfObjects[i]).byteValue();
        }
        return resultBytes;
    }

    @Test
    public void putUnmodeledObjestAsBase64EncodedTest() {
        PutObjectResponse putObjectResponse = createPutObjectResponse();
        PowerMockito.when(s3Client.putUnmodeledObjectAsBase64Encoded(any(), anyString(), any(), any()))
                .thenReturn(Single.just(putObjectResponse));

        JsS3Options s3Options = createS3Options();

        String event = createEvent("putUnmodeledObjectAsBase64Encoded",
                Pair.of("data", "testBase64"),
                Pair.of("s3Options", s3Options));
        jsEntity.asyncExecute(event)
                .doOnSuccess(resp -> {
                    assertThat(resp, is(not(emptyOrNullString())));
                    var result = respToMap(resp);
                    System.out.println(result);
                    assertThat(result.get("eTag"), is(putObjectResponse.eTag()));
                    assertThat(result.get("expiration"), is(putObjectResponse.expiration()));
                    assertThat(result.get("versionId"), is(putObjectResponse.versionId()));
                    assertThat(result.get("dataToStore"), is("testBase64"));
                    assertThat(JsonObject.of((Map<String, Object>) result.get("s3Options")),
                            is(JsonObject.mapFrom(s3Options).get()));
                    var good = respToMap((String) result.get("good"));
                    assertThat(good.get("eTag"), is(putObjectResponse.eTag()));
                    assertThat(good.get("expiration"), is(putObjectResponse.expiration()));
                    assertThat(good.get("versionId"), is(putObjectResponse.versionId()));
                })
                .test()
                .awaitCount(1)
                .assertNoErrors();
    }

    @Test
    public void updateUnmodeledObjectAsBase64EncodedTest() {
        String errorText = "Not found";
        PutObjectResponse putObjectResponse = createPutObjectResponse();
        PowerMockito.when(s3Client.updateUnmodeledObjectAsBase64Encoded(any(), anyString(), any(), any())).thenAnswer(inv -> {
            String key = inv.getArgument(1);
            return key.equals(eventKey)
                    ? Single.just(putObjectResponse)
                    : Single.error(new NotFoundException(errorText));
        });

        JsS3Options s3Options = createS3Options();

        String event = createEvent("updateUnmodeledObjectAsBase64Encoded",
                Pair.of("data", myTestData.toString()),
                Pair.of("s3Options", s3Options));

        jsEntity.asyncExecute(event)
                .doOnSuccess(resp -> {
                    assertThat(resp, is(not(emptyOrNullString())));
                    var result = respToMap(resp);
                    assertThat(result.get("bad").toString(), containsString(NotFoundException.class.getSimpleName()));
                    assertThat(result.get("bad").toString(), containsString(errorText));
                    assertThat(result.get("eTag"), is(putObjectResponse.eTag()));
                    assertThat(result.get("expiration"), is(putObjectResponse.expiration()));
                    assertThat(result.get("versionId"), is(putObjectResponse.versionId()));
                    assertThat(result.get("dataToStore"), is(myTestData.toString()));
                    assertThat(JsonObject.of((Map<String, Object>) result.get("s3Options")),
                            is(JsonObject.mapFrom(s3Options).get()));
                    var good = respToMap((String) result.get("good"));
                    assertThat(good.get("eTag"), is(putObjectResponse.eTag()));
                    assertThat(good.get("expiration"), is(putObjectResponse.expiration()));
                    assertThat(good.get("versionId"), is(putObjectResponse.versionId()));
                })
                .test()
                .awaitCount(1)
                .assertNoErrors();
    }

    @Test
    public void getUnmodeledObjectAsBase64EncodedTest() {
        final String getStringResponse = "Hello from Mock S3!";
        String base64EncodedResponse = Base64.getEncoder().encodeToString(getStringResponse.getBytes());
        PowerMockito.when(s3Client.getUnmodeledObjectAsBase64Encoded(any(), anyString(), any())).thenAnswer(inv -> {
            String key = inv.getArgument(1);
            return key.equals(eventKey) ? Maybe.just(base64EncodedResponse) : Maybe.empty();
        });

        String event = createEventWithData("getUnmodeledObjectAsBase64Encoded", myTestData);
        jsEntity.asyncExecute(event)
                .doOnSuccess(resp -> {
                    assertThat(resp, is(not(emptyOrNullString())));
                    var result = respToMap(resp);
                    System.out.println("Result==>\n" + result);
                    String goodBase64Encoded = result.get("good").toString();
                    assertThat(goodBase64Encoded, is(base64EncodedResponse));
                    assertThat(result.get("good.contentAsString"), is(getStringResponse));
                    assertThat(result.get("good.contentLength"), is(base64EncodedResponse.length()));
                    assertThat(result.get("bad"), is(""));
                })
                .test()
                .awaitCount(1)
                .assertNoErrors();
    }

    @Test
    public void getPresignedObjectBase64EncodedTest() {
        String errorText = "Not found";
        String presignedUrl = "https://devkubvir-devtest03-dnp-dynamic.s3.amazonaws" +
                ".com/dynamic/default/s3ClientAppRx-Tester/test-json-object?response-content-disposition=attachment" +
                "%3B%20filename%3Dhello_world.txt&X-Amz-Algorithm=AWS4-HMAC-SHA256&X-Amz-Date=20201106T170647Z&X-Amz" +
                "-SignedHeaders=host&X-Amz-Expires=600&X-Amz-Credential=AKIA3NHCGESS7PZXS6WR%2F20201106%2Fus-east-1" +
                "%2Fs3%2Faws4_request&X-Amz-Signature=3705c0ed13ea44de40a05ae4e81ebd8d2e5c2288e06749ec899749b2dc1bc9d2";
        String base64String = Base64.getEncoder().encodeToString(myTestData.toString().getBytes());

        PowerMockito.when(s3Client.getPresignedUrl(any(), anyString(), anyInt(), any())).thenReturn(Single.just(presignedUrl));
        PowerMockito.when(s3Client.getPresignedObjectAsBase64Encoded(anyString())).thenAnswer(inv -> {
            String url = inv.getArgument(0);
            return url.equals(presignedUrl) ? Single.just(base64String) :
                    Single.error(new NotFoundException(errorText));
        });

        JsS3Options s3Options = createS3Options().withCustomFilenameForDownload("hello.txt");
        String event = createEvent("getPresignedObjectBase64Encoded",
                Pair.of("data", base64String),
                Pair.of("s3Options", s3Options));
        jsEntity.asyncExecute(event)
                .doOnSuccess(resp -> {
                    assertThat(resp, is(not(emptyOrNullString())));
                    var result = respToMap(resp);
                    assertThat(result.get("url"), is(presignedUrl));
                    assertTrue(result.get("url").toString().contains("response-content-disposition"));
                    String objBase64 = result.get("obj").toString();
                    System.out.println("objBase64=>" + objBase64);
                    byte[] objBytes = Base64.getDecoder().decode(objBase64);
                    var retrievedData = Json.decodeValue(new String(objBytes), MyTestData.class).get();
                    assertThat(retrievedData.name, is(myTestData.name));
                    assertThat(retrievedData.index, is(myTestData.index));
                    assertThat(retrievedData.value, is(myTestData.value));
                })
                .test()
                .awaitCount(1)
                .assertNoErrors();
    }

    @SuppressWarnings("unused")
    private static class MyTestData {
        private int index;
        private String name;
        private String value;

        public MyTestData() {
        }

        public MyTestData(int index, String name, String value) {
            this.index = index;
            this.name = name;
            this.value = value;
        }

        public int getIndex() {
            return index;
        }

        public void setIndex(int index) {
            this.index = index;
        }

        public String getName() {
            return name;
        }

        public void setName(String name) {
            this.name = name;
        }

        public String getValue() {
            return value;
        }

        public void setValue(String value) {
            this.value = value;
        }

        @Override
        public String toString() {
            return Json.encode(this).orElse("");
        }
    }

    @Test
    public void createFileAttachmentJsonTest() {
        String event = createEvent("createFileAttachmentJson",
                Pair.of("fileName", "someFile"),
                Pair.of("fileExtension", ".txt"),
                Pair.of("mimeType", "text/plain"),
                Pair.of("s3FileReference", "/folder/file")
                );

        String fileAttachmentJson = "{\"fileName\": \"someFile\",\"fileExtension\": \".txt\",\"mimeType\": \"text/plain\",\"s3FileReference\": \"/folder/file\",\"fileStatus\": \"UPLOADED\"}";

        PowerMockito.when(s3Client.createFileAttachmentJson(anyString(), anyString(), anyString(), anyString())).thenReturn(fileAttachmentJson);

        jsEntity.asyncExecute(event)
                .doOnSuccess(resp -> {
                    var result = respToMap(resp);
                    assertEquals(fileAttachmentJson, result.get("result"));
                })
                .test()
                .awaitCount(1)
                .assertNoErrors();
    }
}
