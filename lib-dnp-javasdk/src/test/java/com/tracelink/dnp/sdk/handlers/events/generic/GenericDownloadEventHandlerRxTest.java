package com.tracelink.dnp.sdk.handlers.events.generic;


import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.api.context.rx.DnpContextRx;
import com.tracelink.dnp.api.context.worldview.rx.S3ClientRx;
import com.tracelink.dnp.api.context.worldview.rx.WorldviewClientRx;
import com.tracelink.dnp.api.context.worldview.tldb.S3TypeEnum;
import com.tracelink.dnp.api.exceptions.BadRequestException;
import com.tracelink.dnp.api.exceptions.ForbiddenException;
import com.tracelink.dnp.api.exceptions.NotFoundException;
import com.tracelink.dnp.sdk.context.worldview.TLDBDelegator;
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

import java.nio.charset.StandardCharsets;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

import static org.mockito.ArgumentMatchers.*;
import static org.mockito.Mockito.*;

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

    private static final S3ClientRx s3 = mock(S3ClientRx.class);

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

        entryObject = new GenericTLObject()
                .with("requestId", "http://unittest/2d3dfb9a-2e9f-45a1-ac00-26d5e3467c91")
                .with("clientData", "test")
                .with("objectId", "abc")
                .with("s3FileReference", "http://unittest/static/default/tlqe-appservices-testapp/ownerid=00000000-0000-0000-0000-000000000000/test");


        when(s3.listObjects(isA(S3TypeEnum.class), anyString(), any())).thenAnswer(i -> {
            var response = ListObjectsV2Response.builder()
                    .contents(List.of(
                            S3Object.builder().key("dynamic/default/tlqe-appservices-testapp/ownerid=00000000-0000-0000-0000-000000000000/2d3dfb9a-2e9f-45a1-ac00-26d5e3467c91.success").build()))
                    .build();
            return Maybe.just(response);
        });

        PowerMockito.mockStatic(S3Utils.class);

        Map<String, String> mockTags = new HashMap<>();
        mockTags.put("objectId", "abc");
        when(s3.getTags(isA(S3TypeEnum.class), anyString())).thenReturn(Maybe.just(mockTags));

        when(S3Utils.getObjectTags(any(), isA(S3TypeEnum.class), anyString()))
                .thenReturn(Single.just(mockTags));

        when(s3.doesObjectExist(isA(S3TypeEnum.class), anyString())).thenReturn(Single.just(Boolean.FALSE));
        when(S3Utils.getPresignedUrl(any(), any(),
                any(), any(), anyInt())).thenReturn(Single.just("http://unittest"));
        when(s3.copyObject(eq(S3TypeEnum.STATIC), anyString(),
                eq(S3TypeEnum.TRANSFER), anyString())).thenAnswer(inv -> Single.just(PutObjectResponse.builder()
                        .eTag("my-tag")
                        .requestCharged(RequestCharged.REQUESTER)
                        .versionId("2d3dfb9a-2e9f-45a1-ac00-26d5e3467c91")
                        .build()));

        when(s3.putUnmodeledObjectAsBytes(any(), any(), any())).thenReturn(Single.just(PutObjectResponse.builder().build()));

    }

    @Test
    public void processEventSuccess() {
        String dataObject = "test:test";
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
                            S3Object.builder().key("dynamic/default/tlqe-appservices-testapp/ownerid=00000000-0000-0000-0000-000000000000/2d3dfb9a-2e9f-45a1-ac00-26d5e3467c91").build(),
                            S3Object.builder().key("dynamic/default/tlqe-appservices-testapp/ownerid=00000000-0000-0000-0000-000000000000/2d3dfb9a-2e9f-45a1-ac00-26d5e3467c91.success").build()))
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
                .assertValue(value -> value.get("errorMessage").toString().equals("Error in download"));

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
                .assertValue(value -> value.get("fileStatus").toString().equals("PENDING"));

        Mockito.verify(context.worldview().s3(), times(1)).listObjects(isA(S3TypeEnum.class), anyString(), any());

    }

    @Test
    public void processEventForAsyncFlow() {
        String dataObject = "test:test";
        GenericDownloadEventHandlerRx downloadEventHandlerRx = new GenericDownloadEventHandlerRx(dataObject);
        when(s3.listObjects(isA(S3TypeEnum.class), anyString(), any())).thenAnswer(i -> {
            var response = ListObjectsV2Response.builder().build();
            return Maybe.just(response);
        });
        when(S3Utils.getObjectSize(any(), isA(S3TypeEnum.class), anyString())).thenReturn(Single.just(210000L));
        when(s3.deleteObjectV2(isA(S3TypeEnum.class), anyString())).thenAnswer(inv -> {
            DeleteObjectResponse response = DeleteObjectResponse.builder()
                    .deleteMarker(true)
                    .versionId("versionId")
                    .build();
            return Single.just(response);
        });

        when(s3.copyObject(eq(S3TypeEnum.STATIC), anyString(),
                eq(S3TypeEnum.TRANSFER), anyString())).thenAnswer(inv -> {
            Thread.sleep(1000);
            return Single.just(PutObjectResponse.builder()
                    .eTag("my-tag")
                    .requestCharged(RequestCharged.REQUESTER)
                    .versionId("2d3dfb9a-2e9f-45a1-ac00-26d5e3467c91")
                    .build());
        });

        downloadEventHandlerRx.processEvent(context, entryObject)
                .test()
                .assertNoErrors();

        Mockito.verify(context.worldview().s3(), times(1)).listObjects(isA(S3TypeEnum.class), anyString(), any());
        Mockito.verify(context.worldview().s3(), times(1)).deleteObjectV2(isA(S3TypeEnum.class), anyString());
        Mockito.verify(context.worldview().s3(), times(1)).headObject(isA(S3TypeEnum.class), anyString());
        Mockito.verify(context.worldview().s3(), times(2)).doesObjectExist(isA(S3TypeEnum.class), anyString());
        Mockito.verify(context.worldview().s3(), times(2)).putUnmodeledObjectAsBytes(isA(S3TypeEnum.class), anyString(), any());
        Mockito.verify(context.worldview().s3(), times(1)).copyObject(eq(S3TypeEnum.STATIC), anyString(), eq(S3TypeEnum.TRANSFER), anyString());
    }

    @Test
    public void processEventObjectIdNotMatch() {
        String dataObject = "test:test";
        when(S3Utils.getObjectTags(any(), any(), any())).thenReturn(Single.defer(() -> {
            Map<String,String> map = new HashMap<>();

            map.put("objectId", "xyz");
            return Single.just(map);
        }));

        when(s3.listObjects(isA(S3TypeEnum.class), anyString(), any())).thenAnswer(i -> {
            var response = ListObjectsV2Response.builder().build();
            return Maybe.just(response);
        });

        GenericDownloadEventHandlerRx downloadEventHandlerRx = new GenericDownloadEventHandlerRx(dataObject);

        downloadEventHandlerRx.processEvent(context, entryObject)
                .test()
                .assertError(ForbiddenException.class);

        Mockito.verify(context.worldview().s3(), times(1)).listObjects(isA(S3TypeEnum.class), anyString(), any());

    }


}
