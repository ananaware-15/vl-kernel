package com.tracelink.dnp.sdk.handlers.events.generic;


import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.api.context.rx.DnpContextRx;
import com.tracelink.dnp.api.context.transport.rx.EventClientRx;
import com.tracelink.dnp.api.context.transport.rx.TransportClientRx;
import com.tracelink.dnp.api.context.worldview.rx.S3ClientRx;
import com.tracelink.dnp.api.context.worldview.rx.WorldviewClientRx;
import com.tracelink.dnp.api.context.worldview.tldb.S3TypeEnum;
import com.tracelink.dnp.api.exceptions.AccessDeniedException;
import com.tracelink.dnp.api.exceptions.BadRequestException;
import com.tracelink.dnp.api.exceptions.ForbiddenException;
import com.tracelink.dnp.sdk.context.worldview.TLDBDelegator;
import com.tracelink.dnp.sdk.context.worldview.utils.S3Utils;
import com.tracelink.dnp.sdk.models.GenericTLObject;
import com.tracelink.dnp.testutils.UnitTestUtils;
import com.tracelink.dnp.utils.parser.Json;
import io.reactivex.Maybe;
import io.reactivex.Single;
import org.junit.Before;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.junit.runners.BlockJUnit4ClassRunner;
import org.mockito.Mock;
import org.mockito.Mockito;
import org.powermock.api.mockito.PowerMockito;
import org.powermock.core.classloader.annotations.PowerMockIgnore;
import org.powermock.core.classloader.annotations.PrepareForTest;
import org.powermock.modules.junit4.PowerMockRunner;
import org.powermock.modules.junit4.PowerMockRunnerDelegate;
import software.amazon.awssdk.services.s3.model.DeleteObjectResponse;
import software.amazon.awssdk.services.s3.model.ListObjectsV2Response;
import software.amazon.awssdk.services.s3.model.PutObjectResponse;
import software.amazon.awssdk.services.s3.model.RequestCharged;
import software.amazon.awssdk.services.s3.model.S3Object;

import java.nio.charset.StandardCharsets;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;
import java.util.stream.Collectors;

import static com.tracelink.dnp.sdk.handlers.events.generic.GenericDownloadEventHandlerRx.PENDING_EXTENSION;
import static com.tracelink.dnp.sdk.handlers.events.generic.GenericDownloadEventHandlerRx.SUCCESS_EXTENSION;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertNotNull;
import static org.junit.Assert.assertNull;
import static org.junit.Assert.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyInt;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.ArgumentMatchers.isA;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.spy;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.when;

@RunWith(PowerMockRunner.class)
@PowerMockRunnerDelegate(BlockJUnit4ClassRunner.class)
@PrepareForTest({S3Utils.class, TLDBDelegator.class, GenericDownloadEventHandlerRx.class})
@PowerMockIgnore({"com.sun.org.apache.xerces.*", "javax.xml.*", "org.xml.*", "javax.management.*"})
public class GenericDownloadEventHandlerRxTest {

    @Mock
    protected DnpContextRx context;

    @Mock
    protected ContextLogger contextLogger;

    protected GenericTLObject entryObject;
    private static final WorldviewClientRx worldview = mock(WorldviewClientRx.class);
    private static final String URL_CONTENTS = "urlcontents";
    private static final Long COPY_TIME_MS = 3 * 1000L;
    private static final S3ClientRx s3 = mock(S3ClientRx.class);
    private static final ConcurrentHashMap<String, byte[]> s3Contents = new ConcurrentHashMap<>();
    private static final String S3_FILE_REFERENCE = "path/to/some/file.txt";
    private static final String REQUEST_ID = "2d3dfb9a-2e9f-45a1-ac00-26d5e3467c91";
    private static final TransportClientRx transportClient = mock(TransportClientRx.class);
    private static final EventClientRx eventClient = mock(EventClientRx.class);
    @Before
    public void before() throws Exception {
        Mockito.clearInvocations(s3);
    }

    @Before
    public void beforeEach() {
        context = mock(DnpContextRx.class);

        contextLogger = spy(UnitTestUtils.createUnitTestLogger(getClass()));
        when(context.log()).thenReturn(contextLogger);

        when(context.worldview()).thenReturn(worldview);
        when(worldview.s3()).thenReturn(s3);

        when(context.transport()).thenReturn(transportClient);
        when(context.transport().events()).thenReturn(eventClient);

        entryObject = new GenericTLObject()
                .with("requestId", REQUEST_ID)
                .with("clientData", "test")
                .with("objectId", "abc")
                .with("s3FileReference", S3_FILE_REFERENCE);

        s3Contents.clear();

        PowerMockito.mockStatic(S3Utils.class);

        when(S3Utils.getObjectSize(any(), isA(S3TypeEnum.class), anyString())).thenReturn(Single.just(1000L));

        when(s3.getUnmodeledObjectAsBytes(isA(S3TypeEnum.class), anyString())).thenAnswer(i -> {
            var bucket = i.getArgument(0, S3TypeEnum.class).name();
            var path = i.getArgument(1, String.class);
            var key =  bucket + ":" + path;
            var content = s3Contents.get(key);
            if (content != null) {
                context.log().info("Retrieved S3 object: {}", key);
            } else {
                context.log().info("No S3 object found: {}", key);
            }
            return content == null ? Maybe.empty() : Maybe.just(content);
        });

        var response1 = new GenericTLObject()
                .with("objectId", "abc");

        when(context.transport().events().send(anyString(), isA(GenericTLObject.class)))
                .thenReturn(Json.encode(response1).toSingle());

        when(s3.listObjects(isA(S3TypeEnum.class), anyString(), any())).thenAnswer(i -> {
            var bucket = i.getArgument(0, S3TypeEnum.class).name();
            var path = i.getArgument(1, String.class);
            var contents = s3Contents.keySet().stream()
                    .filter(key -> key.startsWith(bucket))
                    .filter(key -> key.contains(path))
                    .map(key -> "dynamic/default/tlqe-appservices-testapp/ownerid=00000000-0000-0000-0000-000000000000/" + key)
                    .map(key -> S3Object.builder().key(key).build())
                    .collect(Collectors.toList());
            var response = ListObjectsV2Response.builder()
                    .contents(contents)
                    .build();
            return Maybe.just(response);
        });

        var mockTags = Map.of("objectId", "abc");
        when(s3.getTags(isA(S3TypeEnum.class), anyString())).thenAnswer(i -> {
            var key = i.getArgument(1, String.class);
            context.log().info("Mock tags for {}: {}", key,  mockTags);
            return Maybe.just(mockTags);
        });

        when(S3Utils.getObjectTags(any(), isA(S3TypeEnum.class), anyString())).thenAnswer(i -> {
            var key = i.getArgument(2, String.class);
            context.log().info("Mock tags for {}: {}", key,  mockTags);
            return Single.just(mockTags);

        });

        when(S3Utils.getPresignedUrl(any(), any(),
                any(), any(), anyInt())).thenReturn(Single.just("http://unittest"));

        when(s3.copyObject(eq(S3TypeEnum.STATIC), anyString(), eq(S3TypeEnum.TRANSFER), anyString())).thenAnswer(i -> {
            Thread.sleep(COPY_TIME_MS);
            var bucket = i.getArgument(2, S3TypeEnum.class).name();
            var path = i.getArgument(3, String.class);
            var key = bucket + ":" + path;
            context.log().info("Mock copyObject {}", key);
            s3Contents.put(key, new byte[0]);
            return Single.just(PutObjectResponse.builder()
                    .eTag("my-tag")
                    .requestCharged(RequestCharged.REQUESTER)
                    .versionId("2d3dfb9a-2e9f-45a1-ac00-26d5e3467c91")
                    .build());
        });

        when(s3.doesObjectExist(isA(S3TypeEnum.class), any())).thenAnswer(i -> {
            var bucket = i.getArgument(0, S3TypeEnum.class).name();
            var path = i.getArgument(1, String.class);
            var key = bucket + ":" + path;
            var match = s3Contents.entrySet().stream()
                    .filter(e -> e.getKey().equals(key))
                    .findFirst();
            context.log().info("ObjectExists {} {}", match.isPresent(), key);
            return Single.just(match.isPresent());
        });

        when(S3Utils.getPresignedUrl(any(), any(),
                any(), any(), anyInt())).thenReturn(Single.just("http://unittest"));

        when(s3.copyPresignedURLObject(anyString(), isA(S3TypeEnum.class), any())).thenAnswer(i -> {
            var bucket = i.getArgument(1, S3TypeEnum.class).name();
            var path = i.getArgument(2, String.class);
            var key = bucket + ":" + path;
            context.log().debug("Copied PresignedUrl {}", key);
            s3Contents.put(key, new byte[0]);
            return Single.just(PutObjectResponse.builder().build());
        });

        when(s3.putModeledObject(isA(S3TypeEnum.class), any(), any())).thenAnswer(i -> {
            var bucket = i.getArgument(0, S3TypeEnum.class).name();
            var path = i.getArgument(1, String.class);
            var bytes = i.getArgument(2, byte[].class);
            var key = bucket + ":" + path;
            Thread.sleep(COPY_TIME_MS);
            context.log().debug("Stored {}", key);
            s3Contents.put(key, bytes);
            return Single.just(PutObjectResponse.builder().build());
        });

        when(s3.putUnmodeledObjectAsBytes(isA(S3TypeEnum.class), any(), any())).thenAnswer(i -> {
            var bucket = i.getArgument(0, S3TypeEnum.class).name();
            var path = i.getArgument(1, String.class);
            var bytes = i.getArgument(2, byte[].class);
            var key = bucket + ":" + path;
            context.log().debug("Stored {}", key);
            s3Contents.put(key, new byte[0]);
            return Single.just(PutObjectResponse.builder().build());
        });

        when(s3.deleteObjectV2(isA(S3TypeEnum.class), anyString())).thenAnswer(i -> {
            var bucket = i.getArgument(0, S3TypeEnum.class).name();
            var path = i.getArgument(1, String.class);
            var key = bucket + ":" + path;
            context.log().debug("Deleted {}", key);
            s3Contents.remove(key);
            return Single.just(DeleteObjectResponse.builder().build());
        });
    }

    @Test
    public void processEventSuccess() {
        String dataObject = "test:test:v1";

        GenericDownloadEventHandlerRx downloadEventHandlerRx = new GenericDownloadEventHandlerRx(dataObject);

        downloadEventHandlerRx.processEvent(context, entryObject)
                .test()
                .assertNoErrors();

        Mockito.verify(context.worldview().s3(), times(1)).listObjects(isA(S3TypeEnum.class), anyString(), any());
    }

    @Test
    public void processEventForStaticFile() {
        String dataObject = "test:test";
        GenericDownloadEventHandlerRx downloadEventHandlerRx = new GenericDownloadEventHandlerRx(dataObject);
        when(s3.listObjects(isA(S3TypeEnum.class), anyString(), any())).thenAnswer(i -> {
            var response = ListObjectsV2Response.builder().build();
            return Maybe.just(response);
        });
        when(S3Utils.getObjectSize(any(), isA(S3TypeEnum.class), anyString())).thenReturn(Single.just(1000L));

        downloadEventHandlerRx.processEvent(context, entryObject)
                .test()
                .assertNoErrors();
        Mockito.verify(context.worldview().s3(), times(1)).listObjects(isA(S3TypeEnum.class), anyString(), any());
        Mockito.verify(context.worldview().s3(), times(2)).doesObjectExist(isA(S3TypeEnum.class), anyString());
        Mockito.verify(context.worldview().s3(), times(1)).putUnmodeledObjectAsBytes(isA(S3TypeEnum.class), anyString(), any());
        Mockito.verify(context.worldview().s3(), times(1)).copyObject(eq(S3TypeEnum.STATIC), anyString(),
                eq(S3TypeEnum.TRANSFER), anyString());

    }

    @Test
    public void processEventForSuccessAndOriginalFile() {
        String dataObject = "test:test";
        GenericDownloadEventHandlerRx downloadEventHandlerRx = new GenericDownloadEventHandlerRx(dataObject);
        when(s3.listObjects(isA(S3TypeEnum.class), anyString(), any())).thenAnswer(i -> {
            var response = ListObjectsV2Response.builder()
                    .contents(List.of(
                            S3Object.builder().key("dynamic/default/tlqe-appservices-testapp/ownerid=00000000-0000-0000-0000-000000000000/test.json/2d3dfb9a-2e9f-45a1-ac00-26d5e3467c91").build(),
                            S3Object.builder().key("dynamic/default/tlqe-appservices-testapp/ownerid=00000000-0000-0000-0000-000000000000/test.json/2d3dfb9a-2e9f-45a1-ac00-26d5e3467c91.success").build()))
                    .build();
            return Maybe.just(response);
        });

        downloadEventHandlerRx.processEvent(context, entryObject)
                .test()
                .assertNoErrors();
        Mockito.verify(context.worldview().s3(), times(1)).listObjects(isA(S3TypeEnum.class), anyString(), any());

    }

    @Test
    public void processValidationFailed() {
        String dataObject = "test:test";

        GenericDownloadEventHandlerRx downloadEventHandlerRx = new GenericDownloadEventHandlerRx(dataObject);

        GenericTLObject obj = new GenericTLObject();
        downloadEventHandlerRx.processEvent(context, obj)
                .test()
                .assertError(BadRequestException.class);
    }

    @Test
    public void processEventForErrorFile() {
        String dataObject = "test:test";

        GenericDownloadEventHandlerRx downloadEventHandlerRx = new GenericDownloadEventHandlerRx(dataObject);
        when(s3.listObjects(isA(S3TypeEnum.class), anyString(), any())).thenAnswer(i -> {
            var response = ListObjectsV2Response.builder()
                    .contents(List.of(
                            S3Object.builder().key("dynamic/default/tlqe-appservices-testapp/ownerid=00000000-0000-0000-0000-000000000000/2d3dfb9a-2e9f-45a1-ac00-26d5e3467c91.err").build()))
                    .build();
            return Maybe.just(response);
        });

        when(s3.getUnmodeledObjectAsBytes(isA(S3TypeEnum.class), anyString()))
                .thenReturn(Maybe.just("Error in download".getBytes(StandardCharsets.UTF_8)));

        downloadEventHandlerRx.processEvent(context, entryObject)
                .test()
                .assertError(Exception.class);

        Mockito.verify(context.worldview().s3(), times(1)).listObjects(isA(S3TypeEnum.class), anyString(), any());
        Mockito.verify(context.worldview().s3(), times(1)).getUnmodeledObjectAsBytes(isA(S3TypeEnum.class), anyString());

    }


    @Test
    public void processEventForPendingFile() {
        String dataObject = "test:test";
        GenericDownloadEventHandlerRx downloadEventHandlerRx = new GenericDownloadEventHandlerRx(dataObject);

        when(s3.listObjects(isA(S3TypeEnum.class), anyString(), any())).thenAnswer(i -> {
            var response = ListObjectsV2Response.builder()
                    .contents(List.of(
                            S3Object.builder().key("dynamic/default/tlqe-appservices-testapp/ownerid=00000000-0000-0000-0000-000000000000/2d3dfb9a-2e9f-45a1-ac00-26d5e3467c91.pending").build()))
                    .build();
            return Maybe.just(response);
        });

        downloadEventHandlerRx.processEvent(context, entryObject)
                .test()
                .assertNoErrors()
                .assertValue(value -> value.get(GenericDownloadEventHandlerRx.FILE_STATUS).toString().equals("PENDING"));

        Mockito.verify(context.worldview().s3(), times(1)).listObjects(isA(S3TypeEnum.class), anyString(), any());

    }

    @Test
    public void processEventObjectIdNotMatch() {
        String dataObject = "test:test";
        GenericDownloadEventHandlerRx downloadEventHandlerRx = new GenericDownloadEventHandlerRx(dataObject);
        when(S3Utils.getObjectTags(any(), any(), any())).thenReturn(Single.defer(() -> {
            Map<String,String> map = new HashMap<>();

            map.put("objectId", "xyz");
            return Single.just(map);
        }));

        when(s3.listObjects(isA(S3TypeEnum.class), anyString(), any())).thenAnswer(i -> {
            var response = ListObjectsV2Response.builder().build();
            return Maybe.just(response);
        });


        downloadEventHandlerRx.processEvent(context, entryObject)
                .test()
                .assertError(ForbiddenException.class);

        Mockito.verify(context.worldview().s3(), times(1)).listObjects(isA(S3TypeEnum.class), anyString(), any());

    }

    @Test
    public void processEventFullSequenceSync() {
        String dataObject = "test:test";
        AtomicLong startTime = new AtomicLong();
        GenericDownloadEventHandlerRx downloadEventHandlerRx = new GenericDownloadEventHandlerRx(dataObject);
        downloadEventHandlerRx.processEvent(context, entryObject)
                .doOnSubscribe(disp -> startTime.set(System.currentTimeMillis()))
                .test()
                .assertNoErrors()
                .assertValue(value -> {
                    assertEquals("COMPLETE", value.get(GenericDownloadEventHandlerRx.FILE_STATUS));
                    assertNull(value.get(GenericDownloadEventHandlerRx.ERROR_MESSAGE));
                    assertNotNull(value.get(GenericDownloadEventHandlerRx.DOWNLOAD_PRESIGNED_URL));
                    assertTrue(System.currentTimeMillis() - startTime.get() > COPY_TIME_MS);
                    return true;
                })
                .dispose();
    }

    @Test
    public void processEventFullSequenceSyncUnauthorized() {
        String dataObject = "test:test";
        AtomicLong startTime = new AtomicLong();
        GenericDownloadEventHandlerRx downloadEventHandlerRx = new GenericDownloadEventHandlerRx(dataObject);
        when(context.transport().events().send(anyString(), isA(GenericTLObject.class)))
                .thenReturn(Single.error(new AccessDeniedException("Test")));
        downloadEventHandlerRx.processEvent(context, entryObject)
                .doOnSubscribe(disp -> startTime.set(System.currentTimeMillis()))
                .test()
                .assertError(ForbiddenException.class)
                .dispose();
    }





    @Test
    public void processEventFullSequenceAsync() throws InterruptedException {
        String dataObject = "test:test";
        AtomicLong startTime = new AtomicLong();
        GenericDownloadEventHandlerRx downloadEventHandlerRx = new GenericDownloadEventHandlerRx(dataObject);

        when(S3Utils.getObjectSize(any(), isA(S3TypeEnum.class), anyString())).thenReturn(Single.just(GenericDownloadEventHandlerRx.SYNCHRONOUS_FILE_SIZE_LIMIT + 1));

        downloadEventHandlerRx.processEvent(context, entryObject)
                .doOnSubscribe(disp -> startTime.set(System.currentTimeMillis()))
                .doOnSubscribe(disp -> context.log().info("Initial call to download handler"))
                .doOnSuccess(value -> context.log().info("Initial call to download handler completed"))
                .test()
                .assertNoErrors()
                .assertValue(value -> {
                    assertTrue(System.currentTimeMillis() - startTime.get() < COPY_TIME_MS);
                    assertEquals("PENDING", value.get(GenericDownloadEventHandlerRx.FILE_STATUS));
                    assertNull(value.get(GenericDownloadEventHandlerRx.ERROR_MESSAGE));
                    assertNull(value.get(GenericDownloadEventHandlerRx.DOWNLOAD_PRESIGNED_URL));
                    return true;
                })
                .await(1000, TimeUnit.MILLISECONDS);

        assertTrue(s3Contents.containsKey("TRANSFER:" + REQUEST_ID + ".pending"));
        assertEquals(1, s3Contents.size());

        downloadEventHandlerRx.processEvent(context, entryObject)
                .doOnSubscribe(disp -> context.log().info("Second to download handler"))
                .doOnSuccess(value -> context.log().info("Second call to download handler completed"))
                .test()
                .assertNoErrors()
                .assertValue(value -> {
                    assertTrue(System.currentTimeMillis() - startTime.get() < COPY_TIME_MS);
                    assertEquals("PENDING", value.get(GenericDownloadEventHandlerRx.FILE_STATUS));
                    assertNull(value.get(GenericDownloadEventHandlerRx.ERROR_MESSAGE));
                    assertNull(value.get(GenericDownloadEventHandlerRx.DOWNLOAD_PRESIGNED_URL));
                    return true;
                })
                .dispose();

        assertTrue(s3Contents.containsKey("TRANSFER:" + REQUEST_ID + PENDING_EXTENSION));
        assertEquals(1, s3Contents.size());

        Thread.sleep(COPY_TIME_MS + 1000);

        assertEquals(2, s3Contents.size());
        assertTrue(s3Contents.containsKey("TRANSFER:" + REQUEST_ID ));
        assertTrue(s3Contents.containsKey("TRANSFER:" + REQUEST_ID + SUCCESS_EXTENSION));


        downloadEventHandlerRx.processEvent(context, entryObject)
                .doOnSubscribe(disp -> context.log().info("Final call to download handler"))
                .doOnSuccess(value -> context.log().info("Final call to download handler completed"))
                .test()
                .assertNoErrors()
                .assertValue(value -> {
                    assertTrue(System.currentTimeMillis() - startTime.get() > COPY_TIME_MS);
                    assertEquals("COMPLETE", value.get(GenericDownloadEventHandlerRx.FILE_STATUS));
                    assertNull(value.get(GenericDownloadEventHandlerRx.ERROR_MESSAGE));
                    assertNotNull(value.get(GenericDownloadEventHandlerRx.DOWNLOAD_PRESIGNED_URL));
                    return true;
                })
                .dispose();
    }

}
