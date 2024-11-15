package com.tracelink.dnp.sdk.handlers.events.generic;

import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.api.context.rx.DnpContextRx;
import com.tracelink.dnp.api.context.worldview.rx.S3ClientRx;
import com.tracelink.dnp.api.context.worldview.rx.WorldviewClientRx;
import com.tracelink.dnp.api.context.worldview.tldb.S3TypeEnum;
import com.tracelink.dnp.api.exceptions.ForbiddenException;
import com.tracelink.dnp.sdk.context.worldview.TLDBDelegator;
import com.tracelink.dnp.sdk.context.worldview.rx.S3ClientRxImpl;
import com.tracelink.dnp.sdk.context.worldview.utils.S3Utils;
import com.tracelink.dnp.sdk.models.GenericTLObject;
import com.tracelink.dnp.testutils.UnitTestUtils;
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
import software.amazon.awssdk.services.s3.model.*;

import java.io.FileNotFoundException;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;
import java.util.stream.Collectors;

import static com.tracelink.dnp.sdk.handlers.events.generic.GenericDownloadEventHandlerRx.PENDING_EXTENSION;
import static com.tracelink.dnp.sdk.handlers.events.generic.GenericDownloadEventHandlerRx.SUCCESS_EXTENSION;
import static org.junit.Assert.*;
import static org.junit.Assert.assertNull;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyInt;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.ArgumentMatchers.isA;
import static org.mockito.Mockito.*;
import static org.mockito.Mockito.when;

@RunWith(PowerMockRunner.class)
@PowerMockRunnerDelegate(BlockJUnit4ClassRunner.class)
@PrepareForTest({S3Utils.class, TLDBDelegator.class, GenericAddAttachmentEventHandlerRx.class})
@PowerMockIgnore({"com.sun.org.apache.xerces.*", "javax.xml.*", "org.xml.*", "javax.management.*"})
public class GenericAddAttachmentEventHandlerRxTest {

    @Mock
    protected DnpContextRx context;

    @Mock
    protected ContextLogger contextLogger;

    protected GenericTLObject entryObject;
    private static final WorldviewClientRx worldview = mock(WorldviewClientRx.class);
    private static final String URL_CONTENTS = "urlcontents";
    private static final Long COPY_TIME_MS = 3 * 1000L;
    private static final S3ClientRx s3 = mock(S3ClientRx.class);
    private static final S3ClientRx s3Imp = mock(S3ClientRxImpl.class);
    private static final ConcurrentHashMap<String, byte[]> s3Contents = new ConcurrentHashMap<>();
    private static final String REQUEST_ID = "2d3dfb9a-2e9f-45a1-ac00-26d5e3467c91";
    @Before
    public void before() throws Exception {
        Mockito.clearInvocations(s3);
        Mockito.clearInvocations(s3Imp);
    }

    @Before
    public void beforeEach() {
        context = mock(DnpContextRx.class);

        contextLogger = spy(UnitTestUtils.createUnitTestLogger(getClass()));
        when(context.log()).thenReturn(contextLogger);

        when(context.worldview()).thenReturn(worldview);
        when(worldview.s3()).thenReturn(s3);

        entryObject = new GenericTLObject()
                .with("requestId", REQUEST_ID)
                .with("clientData", "test");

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

        when(s3Imp.listObjects(isA(S3TypeEnum.class), anyString(), any())).thenAnswer(i -> {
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

        when(s3.copyObject(eq(S3TypeEnum.QUARANTINE), anyString(), eq(S3TypeEnum.STATIC), anyString())).thenAnswer(i -> {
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

        when(s3Imp.copyObject(eq(S3TypeEnum.QUARANTINE), anyString(), eq(S3TypeEnum.STATIC), anyString())).thenAnswer(i -> {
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

        when(s3.putUnmodeledObjectAsBytes(isA(S3TypeEnum.class), any(), any())).thenAnswer(i -> {
            var bucket = i.getArgument(0, S3TypeEnum.class).name();
            var path = i.getArgument(1, String.class);
            var bytes = i.getArgument(2, byte[].class);
            var key = bucket + ":" + path;
            context.log().debug("Stored {}", key);
            s3Contents.put(key, new byte[0]);
            return Single.just(PutObjectResponse.builder().build());
        });

        when(s3Imp.putUnmodeledObjectAsBytes(isA(S3TypeEnum.class), any(), any())).thenAnswer(i -> {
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

        when(s3Imp.deleteObjectV2(isA(S3TypeEnum.class), anyString())).thenAnswer(i -> {
            var bucket = i.getArgument(0, S3TypeEnum.class).name();
            var path = i.getArgument(1, String.class);
            var key = bucket + ":" + path;
            context.log().debug("Deleted {}", key);
            s3Contents.remove(key);
            return Single.just(DeleteObjectResponse.builder().build());
        });
    }

    @Test
    public void processEventSuccessStatus() {
        String dataObject = "test:test:v1";

        GenericAddAttachmentEventHandlerRx addAttachmentEventHandlerRx = new GenericAddAttachmentEventHandlerRx(dataObject);

        when(s3.listObjects(isA(S3TypeEnum.class), anyString(), any())).thenAnswer(i -> {
            var response = ListObjectsV2Response.builder()
                    .contents(List.of(
                            S3Object.builder().key("dynamic/default/tlqe-appservices-testapp/ownerid=00000000-0000-0000-0000-000000000000/test.json/2d3dfb9a-2e9f-45a1-ac00-26d5e3467c91").build(),
                            S3Object.builder().key("dynamic/default/tlqe-appservices-testapp/ownerid=00000000-0000-0000-0000-000000000000/test.json/2d3dfb9a-2e9f-45a1-ac00-26d5e3467c91.success").build()))
                    .build();
            return Maybe.just(response);
        });
        addAttachmentEventHandlerRx.processEvent(context, entryObject)
                .test()
                .assertNoErrors()
                .assertValue(value -> value.get(GenericAddAttachmentEventHandlerRx.FILE_STATUS).toString().equals(GenericAddAttachmentEventHandlerRx.UPLOADED_STATUS));


        Mockito.verify(context.worldview().s3(), times(1)).listObjects(isA(S3TypeEnum.class), anyString(), any());
    }


    @Test
    public void processEventRequestIdNotPresent() {
        String dataObject = "test:test:v1";

        GenericAddAttachmentEventHandlerRx addAttachmentEventHandlerRx = new GenericAddAttachmentEventHandlerRx(dataObject);

        GenericTLObject entryObj = new GenericTLObject()
                .with("clientData", "test");

        addAttachmentEventHandlerRx.processEvent(context, entryObj)
                .test()
                .assertNoErrors()
                .assertValue(value -> {
                    assertNotNull(value.get(GenericAddAttachmentEventHandlerRx.REQUEST_ID));
                    return true;
                });

    }

    @Test
    public void processEventFileNotFound() {
        String dataObject = "test:test:v1";

        GenericAddAttachmentEventHandlerRx addAttachmentEventHandlerRx = new GenericAddAttachmentEventHandlerRx(dataObject);

        when(s3Imp.doesObjectExist(eq(S3TypeEnum.QUARANTINE), any())).thenAnswer(i -> Single.just(Boolean.FALSE));

        addAttachmentEventHandlerRx.processEvent(context, entryObject)
                .test()
                .assertError(FileNotFoundException.class);

        Mockito.verify(context.worldview().s3(), times(1)).listObjects(isA(S3TypeEnum.class), anyString(), any());
    }


    @Test
    public void processEventTransferringStatus() {
        String dataObject = "test:test:v1";

        GenericAddAttachmentEventHandlerRx addAttachmentEventHandlerRx = new GenericAddAttachmentEventHandlerRx(dataObject);

        when(s3.listObjects(isA(S3TypeEnum.class), anyString(), any())).thenAnswer(i -> {
            var response = ListObjectsV2Response.builder()
                    .contents(List.of(
                            S3Object.builder().key("dynamic/default/tlqe-appservices-testapp/ownerid=00000000-0000-0000-0000-000000000000/test.json/2d3dfb9a-2e9f-45a1-ac00-26d5e3467c91.transferring").build()))
                    .build();
            return Maybe.just(response);
        });
        addAttachmentEventHandlerRx.processEvent(context, entryObject)
                .test()
                .assertNoErrors()
                .assertValue(value -> value.get(GenericAddAttachmentEventHandlerRx.FILE_STATUS).toString().equals(GenericAddAttachmentEventHandlerRx.UPLOADING_STATUS));


        Mockito.verify(context.worldview().s3(), times(1)).listObjects(isA(S3TypeEnum.class), anyString(), any());
    }


    @Test
    public void processEventNoAvScanTag() {
        String dataObject = "test:test:v1";

        GenericAddAttachmentEventHandlerRx addAttachmentEventHandlerRx = new GenericAddAttachmentEventHandlerRx(dataObject);

        when(s3.doesObjectExist(eq(S3TypeEnum.QUARANTINE), any())).thenAnswer(i -> Single.just(Boolean.TRUE));

        addAttachmentEventHandlerRx.processEvent(context, entryObject)
                .test()
                .assertNoErrors()
                .assertValue(value -> value.get(GenericAddAttachmentEventHandlerRx.FILE_STATUS).toString().equals(GenericAddAttachmentEventHandlerRx.UPLOADING_STATUS));

        Mockito.verify(context.worldview().s3(), times(1)).listObjects(isA(S3TypeEnum.class), anyString(), any());
    }

    @Test()
    public void processEventAvScanNotClean() {
        String dataObject = "test:test:v1";

        GenericAddAttachmentEventHandlerRx addAttachmentEventHandlerRx = new GenericAddAttachmentEventHandlerRx(dataObject);

        when(s3.doesObjectExist(eq(S3TypeEnum.QUARANTINE), any())).thenAnswer(i -> Single.just(Boolean.TRUE));
        when(s3.doesObjectExist(eq(S3TypeEnum.EPHEMERAL), any())).thenAnswer(i -> Single.just(Boolean.FALSE));

        when(S3Utils.getObjectTags(any(), any(), any())).thenReturn(Single.defer(() -> {
            Map<String,String> map = new HashMap<>();

            map.put("av-scan", "infected");
            return Single.just(map);
        }));

        addAttachmentEventHandlerRx.processEvent(context, entryObject)
                .test()
                .assertError(ForbiddenException.class);

        Mockito.verify(context.worldview().s3(), times(1)).listObjects(isA(S3TypeEnum.class), anyString(), any());
        Mockito.verify(context.worldview().s3(), times(1)).doesObjectExist(isA(S3TypeEnum.class), anyString());
        Mockito.verify(context.worldview().s3(), times(1)).putUnmodeledObjectAsBytes(isA(S3TypeEnum.class), anyString(), any());

    }

    @Test()
    public void processEventAvScanClean() {
        String dataObject = "test:test:v1";

        GenericAddAttachmentEventHandlerRx addAttachmentEventHandlerRx = new GenericAddAttachmentEventHandlerRx(dataObject);

        when(s3Imp.doesObjectExist(eq(S3TypeEnum.QUARANTINE), any())).thenAnswer(i -> Single.just(Boolean.TRUE));
        when(s3Imp.doesObjectExist(eq(S3TypeEnum.STATIC), any())).thenAnswer(i -> Single.just(Boolean.FALSE));
        when(s3Imp.doesObjectExist(eq(S3TypeEnum.EPHEMERAL), any())).thenAnswer(i -> Single.just(Boolean.FALSE));

        when(S3Utils.getObjectTags(any(), any(), any())).thenReturn(Single.defer(() -> {
            Map<String,String> map = new HashMap<>();

            map.put("av-scan", "clean");
            return Single.just(map);
        }));
        when(worldview.s3()).thenReturn(s3Imp);

        addAttachmentEventHandlerRx.processEvent(context, entryObject)
                .test()
                .assertNoErrors()
                .assertValue(value -> value.get(GenericAddAttachmentEventHandlerRx.FILE_STATUS).toString().equals(GenericAddAttachmentEventHandlerRx.UPLOADED_STATUS));

        Mockito.verify(context.worldview().s3(), times(1)).listObjects(isA(S3TypeEnum.class), anyString(), any());
        Mockito.verify(context.worldview().s3(), times(3)).doesObjectExist(isA(S3TypeEnum.class), anyString());
        Mockito.verify(context.worldview().s3(), times(1)).putUnmodeledObjectAsBytes(isA(S3TypeEnum.class), anyString(), any());
        Mockito.verify(context.worldview().s3(), times(1)).copyObject(isA(S3TypeEnum.class), anyString(),isA(S3TypeEnum.class),  any());

    }

    @Test()
    public void processEventAvScanCleanAsync() throws InterruptedException {

        String dataObject = "test:test:v1";
        AtomicLong startTime = new AtomicLong();
        GenericAddAttachmentEventHandlerRx addAttachmentEventHandlerRx = new GenericAddAttachmentEventHandlerRx(dataObject);
        when(S3Utils.getObjectSize(any(), isA(S3TypeEnum.class), anyString())).thenReturn(Single.just(GenericAddAttachmentEventHandlerRx.SYNCHRONOUS_FILE_SIZE_LIMIT + 1));

        when(s3Imp.doesObjectExist(eq(S3TypeEnum.QUARANTINE), any())).thenAnswer(i -> Single.just(Boolean.TRUE));
        when(s3Imp.doesObjectExist(eq(S3TypeEnum.STATIC), any())).thenAnswer(i -> Single.just(Boolean.FALSE));
        when(s3Imp.doesObjectExist(eq(S3TypeEnum.EPHEMERAL), any())).thenAnswer(i -> Single.just(Boolean.FALSE));

        when(S3Utils.getObjectTags(any(), any(), any())).thenReturn(Single.defer(() -> {
            Map<String,String> map = new HashMap<>();

            map.put("av-scan", "clean");
            return Single.just(map);
        }));
        when(worldview.s3()).thenReturn(s3Imp);

        addAttachmentEventHandlerRx.processEvent(context, entryObject)
                .doOnSubscribe(disp -> startTime.set(System.currentTimeMillis()))
                .doOnSubscribe(disp -> context.log().info("Initial call to attach handler"))
                .doOnSuccess(value -> context.log().info("Initial call to attach handler completed"))
                .test()
                .assertNoErrors()
                .assertValue(value -> {
                    assertEquals(GenericAddAttachmentEventHandlerRx.UPLOADING_STATUS, value.get(GenericAddAttachmentEventHandlerRx.FILE_STATUS));
                    return true;
                })
                .await(1000, TimeUnit.MILLISECONDS);

        assertTrue(s3Contents.containsKey("EPHEMERAL:" + REQUEST_ID + GenericAddAttachmentEventHandlerRx.TRANSFERRING_EXTENSION));
        assertEquals(1, s3Contents.size());

        addAttachmentEventHandlerRx.processEvent(context, entryObject)
                .doOnSubscribe(disp -> context.log().info("Second to attach handler"))
                .doOnSuccess(value -> context.log().info("Second call to attach handler completed"))
                .test()
                .assertNoErrors()
                .assertValue(value -> {
                    assertEquals(GenericAddAttachmentEventHandlerRx.UPLOADING_STATUS, value.get(GenericAddAttachmentEventHandlerRx.FILE_STATUS));
                    return true;
                })
                .dispose();

        assertTrue(s3Contents.containsKey("EPHEMERAL:" + REQUEST_ID + GenericAddAttachmentEventHandlerRx.TRANSFERRING_EXTENSION));
        assertEquals(1, s3Contents.size());

        Thread.sleep(COPY_TIME_MS + 1000);

        assertEquals(2, s3Contents.size());
        assertTrue(s3Contents.containsKey("STATIC:" + REQUEST_ID ));
        assertTrue(s3Contents.containsKey("EPHEMERAL:" + REQUEST_ID + GenericAddAttachmentEventHandlerRx.SUCCESS_EXTENSION));


        addAttachmentEventHandlerRx.processEvent(context, entryObject)
                .doOnSubscribe(disp -> context.log().info("Final call to download handler"))
                .doOnSuccess(value -> context.log().info("Final call to download handler completed"))
                .test()
                .assertNoErrors()
                .assertValue(value -> {
                    assertTrue(System.currentTimeMillis() - startTime.get() > COPY_TIME_MS);
                    assertEquals("UPLOADED", value.get(GenericAddAttachmentEventHandlerRx.FILE_STATUS));
                    return true;
                })
                .dispose();
    }



}
