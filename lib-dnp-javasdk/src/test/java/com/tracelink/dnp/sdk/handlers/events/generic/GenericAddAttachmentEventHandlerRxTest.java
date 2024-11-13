package com.tracelink.dnp.sdk.handlers.events.generic;

import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.api.context.rx.DnpContextRx;
import com.tracelink.dnp.api.context.worldview.rx.S3ClientRx;
import com.tracelink.dnp.api.context.worldview.rx.WorldviewClientRx;
import com.tracelink.dnp.api.context.worldview.tldb.S3TypeEnum;
import com.tracelink.dnp.sdk.context.worldview.TLDBDelegator;
import com.tracelink.dnp.sdk.context.worldview.utils.S3Utils;
import com.tracelink.dnp.sdk.models.GenericTLObject;
import com.tracelink.dnp.testutils.UnitTestUtils;
import io.reactivex.Maybe;
import io.reactivex.Single;
import org.junit.Before;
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

import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.stream.Collectors;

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
    private static final ConcurrentHashMap<String, byte[]> s3Contents = new ConcurrentHashMap<>();
    private static final String REQUEST_ID = "2d3dfb9a-2e9f-45a1-ac00-26d5e3467c91";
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

        when(s3.copyPresignedURLObject(anyString(), isA(S3TypeEnum.class), any())).thenAnswer(i -> {
            var bucket = i.getArgument(1, S3TypeEnum.class).name();
            var path = i.getArgument(2, String.class);
            var key = bucket + ":" + path;
            context.log().debug("Copied PresignedUrl {}", key);
            s3Contents.put(key, new byte[0]);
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


}
