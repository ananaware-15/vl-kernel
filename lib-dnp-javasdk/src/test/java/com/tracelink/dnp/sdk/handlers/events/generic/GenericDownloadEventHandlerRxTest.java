package com.tracelink.dnp.sdk.handlers.events.generic;


import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.api.context.rx.DnpContextRx;
import com.tracelink.dnp.api.context.worldview.rx.S3ClientRx;
import com.tracelink.dnp.api.context.worldview.rx.WorldviewClientRx;
import com.tracelink.dnp.api.context.worldview.tldb.S3TypeEnum;
import com.tracelink.dnp.api.context.worldview.tldb.result.ReadResult;
import com.tracelink.dnp.api.context.worldview.tldb.result.ReadResultEntry;
import com.tracelink.dnp.api.exceptions.BadRequestException;
import com.tracelink.dnp.api.exceptions.ForbiddenException;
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
import software.amazon.awssdk.services.s3.model.ListObjectsV2Response;
import software.amazon.awssdk.services.s3.model.PutObjectResponse;
import software.amazon.awssdk.services.s3.model.S3Object;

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

        ReadResult readResult = mock(ReadResult.class);

        ReadResultEntry readResultEntry = mock(ReadResultEntry.class);

        when(context.worldview()).thenReturn(worldview);
        when(worldview.s3()).thenReturn(s3);

        entryObject = new GenericTLObject()
                .with("requestId", "2d3dfb9a-2e9f-45a1-ac00-26d5e3467c91")
                .with("clientData", "test")
                .with("objectId", "abc")
                .with("s3FileReference", "filePath");


        when(s3.listObjects(isA(S3TypeEnum.class), anyString(), any())).thenAnswer(i -> {
            var response = ListObjectsV2Response.builder()
                    .contents(List.of(
                            S3Object.builder().key("dynamic/default/tlqe-appservices-testapp/ownerid=00000000-0000-0000-0000-000000000000/2d3dfb9a-2e9f-45a1-ac00-26d5e3467c91.success").build()))
                    .build();
            return Maybe.just(response);
        });

        PowerMockito.mockStatic(S3Utils.class);
        when(S3Utils.getObjectTags(any(), any(), any())).thenReturn(Single.defer(() -> {
            Map<String,String> map = new HashMap<>();

            map.put("objectId", "abc");
            return Single.just(map);
        }));

        when(s3.doesObjectExist(any(), any())).thenReturn(Single.just(Boolean.TRUE));
        when(S3Utils.getPresignedUrl(any(), any(),
                any(), any(), anyInt())).thenReturn(Single.just("http://unittest"));
        when(s3.copyObject(any(), any(), any(), any())).thenReturn(Single.just(PutObjectResponse.builder().build()));

        when(s3.putModeledObject(any(), any(), any())).thenReturn(Single.just(PutObjectResponse.builder().build()));

    }

    @Test
    public void processEventSuccess() {
        String dataObject = "test:test";
        GenericDownloadEventHandlerRx downloadEventHandlerRx = new GenericDownloadEventHandlerRx(dataObject);

        downloadEventHandlerRx.processEvent(context, entryObject)
                .test()
                .assertNoErrors();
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

        when(s3.getUnmodeledObjectAsBytes(any(), any()))
                .thenReturn(Maybe.just("Error in download".getBytes(StandardCharsets.UTF_8)));

        downloadEventHandlerRx.processEvent(context, entryObject)
                .test()
                .assertValue(value -> value.get("errorMessage").toString().equals("Error in download"));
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
    }


}
