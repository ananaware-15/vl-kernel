/*
 * Copyright (C) 2023. TraceLink Inc.
 * All rights reserved.
 * www.tracelink.com
 */

package com.tracelink.dnp.sdk.mpf.utils;

import com.fasterxml.jackson.core.type.TypeReference;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.api.context.transport.rx.EventClientRx;
import com.tracelink.dnp.api.context.transport.rx.TransportClientRx;
import com.tracelink.dnp.api.context.worldview.tldb.S3TypeEnum;
import com.tracelink.dnp.api.exceptions.MPFBadRequestException;
import com.tracelink.dnp.pojos.applicationmanager.fetchmessagetypesresponsev2.MessageType;
import com.tracelink.dnp.sdk.authzclient.VaultKeyLoader;
import com.tracelink.dnp.sdk.authzclient.VaultKeyLoaderImpl;
import com.tracelink.dnp.sdk.authzclient.token.TLAuthzTokenClient;
import com.tracelink.dnp.sdk.authzclient.token.TLAuthzTokenFactory;
import com.tracelink.dnp.sdk.context.MPFTestBaseHelper;
import com.tracelink.dnp.sdk.context.ModuleContext;
import com.tracelink.dnp.sdk.context.rx.DnpContextRxImpl;
import com.tracelink.dnp.sdk.context.transport.rx.EventClientRxImpl;
import com.tracelink.dnp.sdk.context.transport.rx.TransportClientRxImpl;
import com.tracelink.dnp.sdk.metrics.DefaultMetricRegistry;
import com.tracelink.dnp.sdk.metrics.MetricTestUtils;
import com.tracelink.dnp.sdk.models.GenericTLObject;
import com.tracelink.dnp.sdk.mpf.message.v2.Message;
import com.tracelink.dnp.sdk.mpf.message.v2.MessageStackEntry;
import com.tracelink.dnp.sdk.mpf.utils.pojos.PresignedUrlTestClass;
import com.tracelink.dnp.sdk.utils.GlobalConstants;
import com.tracelink.dnp.utils.parser.Json;
import io.reactivex.Maybe;
import io.reactivex.Single;
import io.vertx.core.json.JsonObject;
import io.vertx.reactivex.core.Vertx;
import org.joda.time.DateTime;
import org.junit.AfterClass;
import org.junit.Before;
import org.junit.BeforeClass;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.junit.runners.BlockJUnit4ClassRunner;
import org.powermock.api.mockito.PowerMockito;
import org.powermock.core.classloader.annotations.PowerMockIgnore;
import org.powermock.core.classloader.annotations.PrepareForTest;
import org.powermock.modules.junit4.PowerMockRunner;
import org.powermock.modules.junit4.PowerMockRunnerDelegate;
import software.amazon.awssdk.core.ResponseBytes;
import software.amazon.awssdk.services.s3.model.CopyObjectResponse;
import software.amazon.awssdk.services.s3.model.GetObjectAttributesResponse;
import software.amazon.awssdk.services.s3.model.GetObjectResponse;
import software.amazon.awssdk.services.s3.model.PutObjectResponse;

import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.regex.Pattern;
import java.util.stream.Collectors;

import static com.tracelink.dnp.sdk.mpf.utils.MPFBaseUtil.VERSION_ID;
import static com.tracelink.dnp.sdk.mpf.utils.MPFS3Helper.PRESIGNED_URL_COPY_FAILED;
import static com.tracelink.dnp.sdk.mpf.utils.MPFS3Helper.PRESIGNED_URL_GENERATE_FAILED;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyBoolean;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.ArgumentMatchers.isNull;
import static org.mockito.Mockito.doReturn;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.spy;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;
import static org.powermock.api.mockito.PowerMockito.doNothing;
import static org.powermock.api.mockito.PowerMockito.mockStatic;
import static org.powermock.api.mockito.PowerMockito.whenNew;

/**
 * Test class for MPFS3Helper.
 * <p>
 * Create 10JUN2020
 *
 * @author jlaske
 */
@RunWith(PowerMockRunner.class)
@PowerMockRunnerDelegate(BlockJUnit4ClassRunner.class)
@PowerMockIgnore({"javax.management.*", "javax.net.ssl.*", "javax.xml.*", "com.sun.org.apache.xerces.*", "org.xml.*"})
@PrepareForTest({MPFS3Helper.class, MPFS3Client.class, TLAuthzTokenFactory.class, VaultKeyLoader.class,
        DefaultMetricRegistry.class})
public class MPFS3HelperTest extends MPFTestBaseHelper {

    private static final String MOCK_DEPLOYMENT_ID = "mockDeploymentId";
    private static final String MOCK_MODULE_NAME = "ammodule";
    private static final String MOCK_PROVIDER = "tracelink";
    private static final String MOCK_BUILD_NAME = "ambuild";
    private static final String MOCK_APPLICATION_NAME = "application-manager";

    private static final String MOCK_S3_BUCKET = "platinum-olymtest01-dnp-dynamic";
    private static final String MOCK_SEED_FILE_PATH = "seeddata/applicationmanagerdep-seed.json";
    private static final String MOCK_INITIAL_OUTBOUND_DATASPACE = "default";
    private static final String MOCK_INITIAL_OWNER = GlobalConstants.PROMETHEUS_OWNER_ID;
    private static final String MOCK_PRESIGNED_URL = "generated pre-signed url";
    private static final String MOCK_TRANSFER_PRESIGNED_URL = "transfer/dataspace/mpf-system/"
            + MPFS3Helper.getDateFromEpochTime(DateTime.now()
            .getMillis()) + "/ownerId/dfdfsasd";

    public static final String MESSAGE_SERVICE = "application-manager:messageService1";
    public static final String MESSAGE_TYPE = "application-manager:messageType1:v1";
    public static final String PAYLOAD_SCHEMA_NAME = "application-manager:objectType:v1";
    public static final String DATASPACE = "dataspace";
    public static final String APP_NAME = "app-name";
    public static final String LICENSE_PLATE = "licensePlate";
    public static final String LOCALIZATION_CODE = "localizationCode";
    public static final String OWNER_ID = "ownerId";
    public static final String NETWORK_NODE_ID = "networkNodeId";
    private static final String messageProcessingId = "123456789";
    int historySize = 2;
    int stackSize = 2;

    private static ModuleContext moduleContext;
    private static ContextLogger contextLogger;
    private static MPFS3Client mpfs3Client;
    private static MPFS3Helper spiedMpfs3Helper;
    private static Vertx vertx;

    @BeforeClass
    public static void before() {
        System.out.println("*************************************************************");
        System.out.println("**** Begin Test " + MPFS3HelperTest.class);
        System.out.println("**** Any warning and errors after this point are expected");
        System.out.println("*************************************************************");
    }

    @AfterClass
    public static void after() {
        System.out.println("*************************************************************");
        System.out.println("**** End Test " + MPFS3HelperTest.class);
        System.out.println("*************************************************************");
    }

    @Before
    public void beforeEach() throws Exception {
        super.init();
        JsonObject config = new JsonObject(getMockDefaultConfigMap());
        moduleContext = ModuleContext.builder(config).build();
        contextLogger = mock(ContextLogger.class);
        vertx = mock(Vertx.class);
        doNothing().when(contextLogger).info(anyString(), any(Object.class));

        DnpContextRxImpl contextMock = mock(DnpContextRxImpl.class);

        TransportClientRx transportMock = mock(TransportClientRxImpl.class);
        when(contextMock.transport()).thenReturn(transportMock);

        EventClientRx eventMock = mock(EventClientRxImpl.class);
        when(transportMock.events()).thenReturn(eventMock);

        VaultKeyLoaderImpl mockVaultLoader = PowerMockito.mock(VaultKeyLoaderImpl.class);
        PowerMockito.whenNew(VaultKeyLoaderImpl.class).withAnyArguments().thenReturn(mockVaultLoader);

        TLAuthzTokenFactory mockFactory = mock(TLAuthzTokenFactory.class);
        mockStatic(TLAuthzTokenFactory.class);
        when(TLAuthzTokenFactory.getInstance()).thenReturn(mockFactory);

        TLAuthzTokenClient mockTokenClient = mock(TLAuthzTokenClient.class);
        when(mockFactory.getTokenClient(any())).thenReturn(Single.just(mockTokenClient));

        vertx = mock(Vertx.class);

        MetricTestUtils.setupRegistry();

        mpfs3Client = mock(MPFS3Client.class);
        when(mpfs3Client.putObjectAsBytes(anyString(), any(), any(S3TypeEnum.class))).thenReturn(getMockSinglePutObjectResponse());
        when(mpfs3Client.copyPresignedUrl(anyString(), anyString(), anyString())).thenReturn(Single.just(1L));
        when(mpfs3Client.generatePresignedUrl(anyString())).thenReturn(MOCK_PRESIGNED_URL);
        when(mpfs3Client.readV2MessageFromS3(anyString(), anyString()))
                .thenReturn(Single.just(ResponseBytes.fromByteArray(GetObjectResponse.builder().build(), getMockMaybeBytes().blockingGet())));
        when(mpfs3Client.getObjectAttributes(anyString())).thenReturn(getMockSingleGetObjectAttributesResponse());
        whenNew(MPFS3Client.class).withAnyArguments().thenReturn(mpfs3Client);
        MPFS3Helper mpfs3Helper = new MPFS3Helper(contextLogger, moduleContext, vertx);
        when(mpfs3Client.copyObjectFromUri(eq(S3TypeEnum.STATIC), anyString(), eq(S3TypeEnum.TRANSFER), anyString()))
                .thenReturn(getMockSingleCopyObjectResponse());
        spiedMpfs3Helper = spy(mpfs3Helper);
    }

    @Test
    public void testGetAndDecodeS3FileAdditionalFields() {
        Message requestMessage = MPFBaseUtil.createMockActivityMessage(contextLogger);
        Message messageWithAdditionalFields =
                io.vertx.core.json.Json.decodeValue(MPFBaseUtil.createMockV2MessageJsonStringWithAdditionalFields(requestMessage), Message.class);

        spiedMpfs3Helper
                .getAndDecodeS3File(parentEntry, requestMessage.getContext().getHeaders(), true, contextLogger)
                .doOnSuccess(s -> System.out.println("retrieve succeeded: message: " + Json.encode(s).get()))
                .doOnError(e -> System.out.println("error encountered: " + e))
                .test()
                .assertNoErrors()
                .assertValue(mi -> message.getMessageProcessingId().equals(mi.getMessageProcessingId()));
        String key = MPFS3Helper.generateKey(parentEntry.getMessageProcessingId(),
                parentEntry.getOwnerId(),
                parentEntry.getMessageProcessingStartedTime(),
                parentEntry.getDataspace(), S3TypeEnum.STATIC);
        verify(mpfs3Client, times(1)).readV2MessageFromS3(eq(key), isNull());
    }

    @Test
    public void testRetrieveAndDecodeMessageFromS3() {
        Message requestMessage = MPFBaseUtil.createMockActivityMessage(contextLogger);
        MessageStackEntry parentEntry = MessageUtils.getLatestMessageStackEntry(requestMessage);
        Message message = MPFBaseUtil.createMockParentDeciderMessage(contextLogger, requestMessage, false);
        when(mpfs3Client.readV2MessageFromS3(anyString(), isNull()))
                .thenReturn(Single.just(ResponseBytes.fromByteArray(GetObjectResponse.builder().build(),
                        Json.encode(message).get().getBytes())));

        spiedMpfs3Helper
                .getAndDecodeS3File(parentEntry, requestMessage.getContext().getHeaders(), true, contextLogger)
                .doOnSuccess(s -> System.out.println("retrieve succeeded: message: " + Json.encode(s).get()))
                .doOnError(e -> System.out.println("error encountered: " + e))
                .test()
                .assertNoErrors()
                .assertValue(mi -> message.getMessageProcessingId().equals(mi.getMessageProcessingId()));
        String key = MPFS3Helper.generateKey(parentEntry.getMessageProcessingId(),
                parentEntry.getOwnerId(),
                parentEntry.getMessageProcessingStartedTime(),
                parentEntry.getDataspace(), S3TypeEnum.STATIC);
        verify(mpfs3Client, times(1)).readV2MessageFromS3(eq(key), isNull());
    }

    @Test
    public void testRetrieveAndDecodeMessageVersionFromS3() {
        Message requestMessage = MPFBaseUtil.createMockActivityMessage(contextLogger);
        MessageStackEntry parentEntry = MessageUtils.getLatestMessageStackEntry(requestMessage);
        Message message = MPFBaseUtil.createMockParentDeciderMessage(contextLogger, requestMessage, false);
        when(mpfs3Client.readV2MessageFromS3(anyString(), isNull()))
                .thenReturn(Single.just(ResponseBytes.fromByteArray(GetObjectResponse.builder().build(),
                        Json.encode(message).get().getBytes())));

        spiedMpfs3Helper
                .getAndDecodeS3File(parentEntry, requestMessage.getContext().getHeaders(), true, contextLogger)
                .doOnSuccess(s -> System.out.println("retrieve succeeded: message: " + Json.encode(s).get()))
                .doOnError(e -> System.out.println("error encountered: " + e))
                .test()
                .assertNoErrors()
                .assertValue(mi -> message.getMessageProcessingId().equals(mi.getMessageProcessingId()));
        String key = MPFS3Helper.generateKey(parentEntry.getMessageProcessingId(),
                parentEntry.getOwnerId(),
                parentEntry.getMessageProcessingStartedTime(),
                parentEntry.getDataspace(), S3TypeEnum.STATIC);
        verify(mpfs3Client, times(1)).readV2MessageFromS3(eq(key), isNull());
    }

    @Test
    public void testRetrieveAndDecodeVersionedMessageFromS3() {
        Message requestMessage = MPFBaseUtil.createMockActivityMessage(contextLogger);
        MessageStackEntry parentEntry = MessageUtils.getLatestMessageStackEntry(requestMessage);
        Message message = MPFBaseUtil.createMockParentDeciderMessage(contextLogger, requestMessage, false);
        when(mpfs3Client.readV2MessageFromS3(anyString(), eq(VERSION_ID)))
                .thenReturn(Single.just(ResponseBytes.fromByteArray(GetObjectResponse.builder().build(),
                        Json.encode(message).get().getBytes())));

        spiedMpfs3Helper.getAndDecodeS3File(parentEntry, requestMessage.getContext().getHeaders(), false,
                        contextLogger)
                .doOnSuccess(s -> System.out.println("retrieve succeeded: message: " + Json.encode(s).get()))
                .doOnError(e -> System.out.println("error encountered: " + e))
                .test()
                .assertNoErrors()
                .assertValue(mi -> message.getMessageProcessingId().equals(mi.getMessageProcessingId()));
        String key = MPFS3Helper.generateKey(parentEntry.getMessageProcessingId(),
                parentEntry.getOwnerId(),
                parentEntry.getMessageProcessingStartedTime(),
                parentEntry.getDataspace(), S3TypeEnum.STATIC);
        verify(mpfs3Client, times(1)).readV2MessageFromS3(eq(key), eq(parentEntry.getS3VersionId()));
    }

    @Test
    public void testRetrieveAndDecodeMessageWithAdditionalFieldsFromS3() {
        Message requestMessage = MPFBaseUtil.createMockDeciderResponseMessage(contextLogger);
        Message message = MPFBaseUtil.createMockParentDeciderMessage(contextLogger, requestMessage, false);
        String messageAsStringWithAdditionalFields =
                MPFBaseUtil.createMockV2MessageJsonStringWithAdditionalFields(message);
        when(mpfs3Client.readV2MessageFromS3(anyString(), isNull()))
                .thenReturn(Single.just(ResponseBytes.fromByteArray(GetObjectResponse.builder().build(),
                        messageAsStringWithAdditionalFields.getBytes())));
        spiedMpfs3Helper
                .getAndDecodeS3File(MessageUtils.getLatestMessageStackEntry(requestMessage),
                        requestMessage.getContext().getHeaders(), true, contextLogger)
                .doOnSuccess(s -> System.out.println("retrieve succeeded: message: " + Json.encode(s).get()))
                .doOnError(e -> System.out.println("error encountered: " + e))
                .test()
                .assertNoErrors()
                .assertValue(msg -> message.getMessageProcessingId().equals(msg.getMessageProcessingId()))
                .assertValue(msg -> message.getMessageProcessingStartedTime() == msg.getMessageProcessingStartedTime());
    }

    @Test
    public void testRetrieveAndDecodeMessageWithAdditionalFieldsFromS3_messageKey() {
        Message message = MPFBaseUtil.createMockErrorMessage(contextLogger);
        String messageAsStringWithAdditionalFields =
                MPFBaseUtil.createMockV2MessageJsonStringWithAdditionalFields(message);
        when(mpfs3Client.readV2MessageFromS3(anyString(), isNull()))
                .thenReturn(Single.just(ResponseBytes.fromByteArray(GetObjectResponse.builder().build(),
                        messageAsStringWithAdditionalFields.getBytes())));
        spiedMpfs3Helper
                .getAndDecodeS3File(message.determineS3MessageKey(), contextLogger)
                .doOnSuccess(s -> System.out.println("retrieve succeeded: message: " + Json.encode(s).get()))
                .doOnError(e -> System.out.println("error encountered: " + e))
                .test()
                .assertNoErrors()
                .assertValue(msg -> message.getMessageProcessingId().equals(msg.getMessageProcessingId()))
                .assertValue(msg -> message.getMessageProcessingStartedTime() == msg.getMessageProcessingStartedTime())
                .assertValue(msg -> Json.encode(msg).get().equals(Json.encode(message).get()));
    }

    @Test
    public void testRetrieveAndDecodeMessageWithAdditionalFieldsFromS3_s3Client() {
        Message message = MPFBaseUtil.createMockErrorMessage(contextLogger);
        String messageAsStringWithAdditionalFields =
                MPFBaseUtil.createMockV2MessageJsonStringWithAdditionalFields(message);
        when(mpfs3Client.readV2MessageFromS3(anyString(), isNull()))
                .thenReturn(Single.just(ResponseBytes.fromByteArray(GetObjectResponse.builder().build(),
                        messageAsStringWithAdditionalFields.getBytes())));
        String messageKey = MPFS3Helper.generateKey(message.getMessageProcessingId(),
                message.getContext().getHeaders().getContext().getOwnerId(),
                message.getMessageProcessingStartedTime(),
                message.getContext().getHeaders().getDataspace(), S3TypeEnum.STATIC);
        spiedMpfs3Helper
                .getAndDecodeS3File(messageKey, contextLogger)
                .doOnSuccess(s -> System.out.println("retrieve succeeded: message: " + Json.encode(s).get()))
                .doOnError(e -> System.out.println("error encountered: " + e))
                .test()
                .assertNoErrors()
                .assertValue(msg -> message.getMessageProcessingId().equals(msg.getMessageProcessingId()))
                .assertValue(msg -> message.getMessageProcessingStartedTime() == msg.getMessageProcessingStartedTime())
                .assertValue(msg -> Json.encode(msg).get().equals(Json.encode(message).get()));
    }

    @Test
    public void testCopyPresignedUrlsToMPFS3Location() {
        PresignedUrlTestClass originalPayload = MPFBaseUtil.createMockTlObjectWithPresignedUrls(MOCK_NON_MPF_PRESIGNED_URL);
        Message message = MPFBaseUtil.createMockDeciderMessage(contextLogger, originalPayload)
                .withPayloadSchemaName(PAYLOAD_SCHEMA_NAME + ".json");
        Map<String, Object> payload = new ObjectMapper().convertValue(Json.IMPL.decodeValueRelaxed(Json.encode(originalPayload).get(),
                GenericTLObject.class).get(), new TypeReference<>() {});
        List<String> presignedUrls = MPFBaseUtil.getPresignedUrlTestClassFieldNames();

        spiedMpfs3Helper
                .copyPresignedUrlsToMPFS3Location(presignedUrls, payload, message.getPayloadSchemaName(),
                        message, contextLogger)
                .doOnComplete(() -> {
                    String updatedPayloadString = Json.encode(payload).get();
                    PresignedUrlTestClass updatedPayload = Json.decodeValue(updatedPayloadString,
                            PresignedUrlTestClass.class).get();
                    compareUris(message, updatedPayloadString, false, message.getS3MessageKey());
                    assertTrue(checkPresignedUrlFieldsForUpdatedPayload(originalPayload, updatedPayload,
                            message.getS3MessageKey(), false));
                })
                .test()
                .assertNoErrors();

        verify(mpfs3Client, times(37)).copyPresignedUrl(anyString(), anyString(), anyString(), anyBoolean());
    }

    @Test
    public void testCopyPresignedUrlsToMPFS3LocationTransfer() {
        PresignedUrlTestClass originalPayload = MPFBaseUtil.createMockTlObjectWithPresignedUrls(MOCK_MPF_PRESIGNED_URL_URI);
        Message message = MPFBaseUtil.createMockDeciderMessage(contextLogger, originalPayload)
                .withPayloadSchemaName(PAYLOAD_SCHEMA_NAME + ".json");
        Map<String, Object> payload = new ObjectMapper().convertValue(Json.IMPL.decodeValueRelaxed(Json.encode(originalPayload).get(),
                GenericTLObject.class).get(), new TypeReference<>() {});
        List<String> presignedUrls = MPFBaseUtil.getPresignedUrlTestClassFieldNames();

        spiedMpfs3Helper
                .copyPresignedUrlsToMPFS3TransferLocation(presignedUrls, payload, message.getPayloadSchemaName(),
                        mpfs3Client, contextLogger, message)
                .doOnComplete(() -> {
                    String updatedPayloadString = Json.encode(payload).get();
                    PresignedUrlTestClass updatedPayload = Json.decodeValue(updatedPayloadString,
                            PresignedUrlTestClass.class).get();
                    compareUris(message, updatedPayloadString, false, message.getS3MessageKey()
                            .replace("static", "transfer"));
                    assertTrue(checkPresignedUrlFieldsForUpdatedPayload(originalPayload, updatedPayload,
                            message.getS3MessageKey().replace("static", "transfer"), false));
                })
                .test()
                .assertNoErrors();

        verify(mpfs3Client, times(37)).copyObjectFromUri(any(S3TypeEnum.class), anyString(),
                any(S3TypeEnum.class), anyString());
    }

    @Test
    public void testCopyPresignedUrlsToMPFS3TransferLocation() {
        PresignedUrlTestClass originalPayload = MPFBaseUtil.createMockTlObjectWithPresignedUrls(MOCK_NON_MPF_TRANSFER_PRESIGNED_URL);
        Message message = MPFBaseUtil.createMockDeciderMessage(contextLogger, originalPayload)
                .withPayloadSchemaName(PAYLOAD_SCHEMA_NAME + ".json");
        message.setDestinationTLRegion("other-region");
        Map<String, Object> payload = new ObjectMapper().convertValue(Json.IMPL.decodeValueRelaxed(Json.encode(originalPayload).get(),
                GenericTLObject.class).get(), new TypeReference<>() {});
        List<String> presignedUrls = MPFBaseUtil.getPresignedUrlTestClassFieldNames();

        spiedMpfs3Helper
                .copyPresignedUrlsToMPFS3Location(presignedUrls, payload, message.getPayloadSchemaName(),
                        message, mpfs3Client,
                        contextLogger)
                .doOnComplete(() -> {
                    String updatedPayloadString = Json.encode(payload).get();
                    PresignedUrlTestClass updatedPayload = Json.decodeValue(updatedPayloadString,
                            PresignedUrlTestClass.class).get();
                    compareUris(message, updatedPayloadString, false, message.determineS3MessageKey()
                            .replace(S3TypeEnum.STATIC.toString().toLowerCase(),
                                    S3TypeEnum.TRANSFER.toString().toLowerCase()));
                    checkPresignedUrlFieldsForUpdatedPayload(originalPayload, updatedPayload,
                            message.determineS3MessageKey()
                                    .replace(S3TypeEnum.STATIC.toString().toLowerCase(),
                                            S3TypeEnum.TRANSFER.toString().toLowerCase()),
                            false);
                })
                .test()
                .assertNoErrors();

        verify(mpfs3Client, times(74)).copyPresignedUrl(anyString(), anyString(), anyString(), anyBoolean());
    }

    @Test
    public void testCopyPresignedUrlsToMPFS3Location_response() {
        PresignedUrlTestClass originalPayload = MPFBaseUtil.createMockTlObjectWithPresignedUrls(MOCK_NON_MPF_PRESIGNED_URL);
        Message message = MPFBaseUtil.createMockDeciderMessage(contextLogger, originalPayload)
                .withPayloadSchemaName(PAYLOAD_SCHEMA_NAME + ".json").withMessageClass(
                        MessageType.MessageClass.DECIDER_RESPONSE);
        Map<String, Object> payload = new ObjectMapper().convertValue(Json.IMPL.decodeValueRelaxed(Json.encode(originalPayload).get(),
                GenericTLObject.class).get(), new TypeReference<>() {});
        List<String> presignedUrls = MPFBaseUtil.getPresignedUrlTestClassFieldNames();
        message.withMessageClass(MessageType.MessageClass.DECIDER_RESPONSE);
        spiedMpfs3Helper
                .copyPresignedUrlsToMPFS3Location(presignedUrls, payload, message.getPayloadSchemaName(),
                        message, contextLogger)
                .doOnComplete(() -> {
                    String updatedPayloadString = Json.encode(payload).get();
                    PresignedUrlTestClass updatedPayload = Json.decodeValue(updatedPayloadString,
                            PresignedUrlTestClass.class).get();
                    compareUris(message, updatedPayloadString, true, message.getS3MessageKey());
                    assertTrue(checkPresignedUrlFieldsForUpdatedPayload(originalPayload, updatedPayload,
                            message.getS3MessageKey(), true));
                })
                .test()
                .assertNoErrors();
    }

    @Test
    public void testReuseMPFS3PresignedUrls() {
        PresignedUrlTestClass originalPayload = MPFBaseUtil.createMockTlObjectWithPresignedUrls(MOCK_MPF_PRESIGNED_URL);
        Message message = MPFBaseUtil.createMockDeciderMessage(contextLogger, originalPayload)
                .withPayloadSchemaName(PAYLOAD_SCHEMA_NAME + ".json");
        Map<String, Object> payload = Json.IMPL.decodeValueRelaxed(Json.encode(originalPayload).get(),
                GenericTLObject.class).get();
        List<String> presignedUrls = MPFBaseUtil.getPresignedUrlTestClassFieldNames();
        doReturn(true).when(spiedMpfs3Helper).isMPFS3Location(MOCK_MPF_PRESIGNED_URL_URI);

        spiedMpfs3Helper
                .copyPresignedUrlsToMPFS3Location(presignedUrls, payload, message.getPayloadSchemaName(),
                        message, contextLogger)
                .doOnComplete(() -> {
                    // 37 presignedUrls * 5L each = 65L;
                    assertTrue(message.getTotalMessageSize() == 185L);
                    assertTrue(Json.decodeValue(Json.encode(payload).get(),
                                    PresignedUrlTestClass.class).get()
                            .equals(MPFBaseUtil.createMockTlObjectWithPresignedUrls(MOCK_MPF_PRESIGNED_URL_URI)));
                })
                .test()
                .assertNoErrors();

    }

    @Test
    public void testPartialReuseMPFS3PresignedUrls() {
        PresignedUrlTestClass originalPayload = MPFBaseUtil.createMockTlObjectWithPresignedUrls(MOCK_MPF_PRESIGNED_URL);
        Message message = MPFBaseUtil.createMockDeciderMessage(contextLogger, originalPayload)
                .withPayloadSchemaName(PAYLOAD_SCHEMA_NAME + ".json");
        GenericTLObject genericPayload = Json.IMPL.decodeValueRelaxed(Json.encode(originalPayload).get(),
                GenericTLObject.class).get();
        List<String> presignedUrls = MPFBaseUtil.getPresignedUrlTestClassFieldNames();
        doReturn(false, true).when(spiedMpfs3Helper).isStaticMPFS3Location(MOCK_MPF_PRESIGNED_URL_URI);
        spiedMpfs3Helper

                .copyPresignedUrlsToMPFS3Location(presignedUrls, genericPayload, message.getPayloadSchemaName(),
                        message, contextLogger)
                .doOnComplete(() -> {
                    // partial reuse. 36 presignedUrls * 5 = 180L + 1L from the 1 copy being done.
                    assertTrue(message.getTotalMessageSize() == 181L);
                    assertTrue(Json.decodeValue(Json.encode(genericPayload).get(),
                                    PresignedUrlTestClass.class).get()
                            .withMypresignedurl(getExpectedMPFS3Location("|mypresignedurl",
                                    message.getS3MessageKey(), false))
                            .equals(MPFBaseUtil.createMockTlObjectWithPresignedUrls(MOCK_MPF_PRESIGNED_URL_URI)
                                    .withMypresignedurl(getExpectedMPFS3Location("|mypresignedurl",
                                    message.getS3MessageKey(), false))));
                })
                .test()
                .assertNoErrors();
    }

    private void compareUris(Message message, String updatedPayloadString, boolean isResponse) {
        List<String> expectedPresignedUrlValues = MPFBaseUtil.getPresignedUrlTestClassFieldNames()
                .stream().map(presignedUrl ->
                        getExpectedMPFS3Location(presignedUrl, destinationS3Key, isResponse))
                .collect(Collectors.toList());
        AtomicBoolean foundAll = new AtomicBoolean(true);
        expectedPresignedUrlValues.forEach(expectedValue -> {
            if (!expectedValue.contains("doubleNestedFieldArray")) {
                if (!updatedPayloadString.contains(expectedValue)) {
                    System.out.println(expectedValue + " not found on payload");
                    foundAll.set(false);
                }
            }
        });
        assertTrue(foundAll.get());
        String response = isResponse ? "-response" : "";

        assertTrue(updatedPayloadString.contains(destinationS3Key + response + "-data-nestedFieldArray-testPresignedUrl[0]"));
        assertTrue(updatedPayloadString.contains(destinationS3Key + response + "-data-nestedFieldArray-anotherPresignedUrl[0]"));
        assertTrue(updatedPayloadString.contains(destinationS3Key + response + "-data-nestedFieldArray-macpresignedUrl[0]"));
        assertTrue(updatedPayloadString.contains(destinationS3Key + response + "-data-nestedFieldArray-us_presignedurl[0]"));
        assertTrue(updatedPayloadString.contains(destinationS3Key + response + "-data-nestedFieldArray-testPresignedUrl[1]"));
        assertTrue(updatedPayloadString.contains(destinationS3Key + response + "-data-nestedFieldArray-anotherPresignedUrl[1]"));
        assertTrue(updatedPayloadString.contains(destinationS3Key + response + "-data-nestedFieldArray-macpresignedUrl[1]"));
        assertTrue(updatedPayloadString.contains(destinationS3Key + response + "-data-nestedFieldArray-us_presignedurl[1]"));
        assertTrue(updatedPayloadString.contains(destinationS3Key + response + "-data-doubleNestedFieldArray-nestedFields[0]-testPresignedUrl[0]"));
        assertTrue(updatedPayloadString.contains(destinationS3Key + response + "-data-doubleNestedFieldArray-nestedFields[0]-anotherPresignedUrl[0]"));
        assertTrue(updatedPayloadString.contains(destinationS3Key + response + "-data-doubleNestedFieldArray-nestedFields[0]-macpresignedUrl[0]"));
        assertTrue(updatedPayloadString.contains(destinationS3Key + response + "-data-doubleNestedFieldArray-nestedFields[0]-us_presignedurl[0]"));
        assertTrue(updatedPayloadString.contains(destinationS3Key + response + "-data-doubleNestedFieldArray-nestedFields[0]-testPresignedUrl[1]"));
        assertTrue(updatedPayloadString.contains(destinationS3Key + response + "-data-doubleNestedFieldArray-nestedFields[0]-anotherPresignedUrl[1]"));
        assertTrue(updatedPayloadString.contains(destinationS3Key + response + "-data-doubleNestedFieldArray-nestedFields[0]-macpresignedUrl[1]"));
        assertTrue(updatedPayloadString.contains(destinationS3Key + response + "-data-doubleNestedFieldArray-nestedFields[0]-us_presignedurl[1]"));
        assertTrue(updatedPayloadString.contains(destinationS3Key + response + "-data-doubleNestedFieldArray-nestedFields[1]-testPresignedUrl[0]"));
        assertTrue(updatedPayloadString.contains(destinationS3Key + response + "-data-doubleNestedFieldArray-nestedFields[1]-anotherPresignedUrl[0]"));
        assertTrue(updatedPayloadString.contains(destinationS3Key + response + "-data-doubleNestedFieldArray-nestedFields[1]-macpresignedUrl[0]"));
        assertTrue(updatedPayloadString.contains(destinationS3Key + response + "-data-doubleNestedFieldArray-nestedFields[1]-us_presignedurl[0]"));
        assertTrue(updatedPayloadString.contains(destinationS3Key + response + "-data-doubleNestedFieldArray-nestedFields[1]-testPresignedUrl[1]"));
        assertTrue(updatedPayloadString.contains(destinationS3Key + response + "-data-doubleNestedFieldArray-nestedFields[1]-anotherPresignedUrl[1]"));
        assertTrue(updatedPayloadString.contains(destinationS3Key + response + "-data-doubleNestedFieldArray-nestedFields[1]-macpresignedUrl[1]"));
        assertTrue(updatedPayloadString.contains(destinationS3Key + response + "-data-doubleNestedFieldArray-nestedFields[1]-us_presignedurl[1]"));
    }

    @Test
    public void testCopyPresignedUrlsToMPFS3TransferLocation_wvS3Client() {
        PresignedUrlTestClass originalPayload = MPFBaseUtil.createMockTlObjectWithPresignedUrls(MOCK_NON_MPF_TRANSFER_PRESIGNED_URL);
        Message message = MPFBaseUtil.createMockDeciderMessage(contextLogger, originalPayload)
                .withPayloadSchemaName(PAYLOAD_SCHEMA_NAME + ".json");
        message.setDestinationTLRegion("other-region");
        GenericTLObject genericPayload = Json.IMPL.decodeValueRelaxed(Json.encode(originalPayload).get(),
                GenericTLObject.class).get();
        List<String> presignedUrls = MPFBaseUtil.getPresignedUrlTestClassFieldNames();
        spiedMpfs3Helper
                .copyPresignedUrlsToMPFS3Location(presignedUrls, genericPayload, message.getPayloadSchemaName(),
                        message, s3ClientRx, contextLogger)
                .test()
                .assertNoErrors()
                .assertValue(updatedPayloadString -> {
                    compareUris(message, updatedPayloadString, false, message.determineS3MessageKey()
                            .replace(S3TypeEnum.STATIC.toString().toLowerCase(),
                                    S3TypeEnum.TRANSFER.toString().toLowerCase()));
                    PresignedUrlTestClass updatedPayload = Json.decodeValue(updatedPayloadString,
                            PresignedUrlTestClass.class).get();
                    return checkPresignedUrlFieldsForUpdatedPayload(originalPayload, updatedPayload,
                            message.determineS3MessageKey()
                                    .replace(S3TypeEnum.STATIC.toString().toLowerCase(),
                                            S3TypeEnum.TRANSFER.toString().toLowerCase()),
                            false);
                });
    }

    @Test
    public void testCopyPresignedUrlsToMPFS3LocationFailure() {
        PresignedUrlTestClass originalPayload = MPFBaseUtil.createMockTlObjectWithPresignedUrls(MOCK_NON_MPF_PRESIGNED_URL);
        Message message = MPFBaseUtil.createMockDeciderMessage(contextLogger, originalPayload);
        GenericTLObject genericPayload = Json.IMPL.decodeValueRelaxed(Json.encode(originalPayload).get(),
                GenericTLObject.class).get();
        List<String> presignedUrls = MPFBaseUtil.getPresignedUrlTestClassFieldNames();
        when(mpfs3Client.copyPresignedUrl(anyString(), anyString(), anyString(), anyBoolean()))
                .thenReturn(Single.error(new IllegalArgumentException("Invalid presignedUrl")))
                .thenReturn(Single.just(5L));

        spiedMpfs3Helper
                .copyPresignedUrlsToMPFS3Location(presignedUrls, genericPayload, message.getPayloadSchemaName(),
                        message, contextLogger)
                .test()
                .assertFailureAndMessage(MPFBadRequestException.class, String.format(PRESIGNED_URL_COPY_FAILED,
                        presignedUrls.get(0), message.getPayloadSchemaName()));
    }

    @Test
    public void testCopyPresignedUrlFileToS3Transfer() {
        PresignedUrlTestClass originalPayload = MPFBaseUtil.createMockTlObjectWithPresignedUrls(MOCK_NON_MPF_TRANSFER_PRESIGNED_URL);
        Message message = MPFBaseUtil.createMockDeciderMessage(contextLogger, originalPayload)
                .withPayloadSchemaName(PAYLOAD_SCHEMA_NAME + ".json");
        GenericTLObject genericPayload = Json.IMPL.decodeValueRelaxed(Json.encode(originalPayload).get(),
                GenericTLObject.class).get();
        List<String> presignedUrls = MPFBaseUtil.getPresignedUrlTestClassFieldNames();

        spiedMpfs3Helper
                .copyPresignedUrlsToMPFS3TransferLocation(presignedUrls, genericPayload,
                        message.getPayloadSchemaName(), mpfs3Client, contextLogger, message)
                .doOnComplete(() -> {
                    List<String> expectedPresignedUrlValues =
                            MPFBaseUtil.getPresignedUrlTestClassFieldNames().stream().map(presignedUrl ->
                                            getExpectedMPFS3Location(presignedUrl, message.getS3MessageKey(), false))
                                    .collect(Collectors.toList());
                    String updatedPayloadString = Json.encode(genericPayload).get();
                    PresignedUrlTestClass updatedPayload = Json.decodeValue(updatedPayloadString,
                            PresignedUrlTestClass.class).get();
                    assertTrue(expectedPresignedUrlValues.stream().allMatch(updatedPayloadString::contains)
                            && checkPresignedUrlFieldsForUpdatedPayload(originalPayload, updatedPayload,
                            message.getS3MessageKey(), false));
                });
    }

    @Test
    public void testInvalidPresignedUrlFailure() {
        Message message = MPFBaseUtil.createMockDeciderMessage(contextLogger);
        GenericTLObject genericPayload = Json.IMPL.decodeValueRelaxed(message.getPayload(),
                GenericTLObject.class).get();
        String fieldName = "field1";
        genericPayload.put(fieldName, "invalidPresignedUrl");
        List<String> presignedUrls = List.of(fieldName);

        spiedMpfs3Helper
                .copyPresignedUrlsToMPFS3Location(presignedUrls, genericPayload, message.getPayloadSchemaName(),
                        message, contextLogger)
                .test()
                .assertFailureAndMessage(MPFBadRequestException.class, String.format(PRESIGNED_URL_COPY_FAILED,
                        fieldName, message.getPayloadSchemaName()));
    }


    @Test
    public void testInvalidNestedFieldFailure() {
        Message message = MPFBaseUtil.createMockDeciderMessage(contextLogger);
        GenericTLObject genericPayload = Json.IMPL.decodeValueRelaxed(message.getPayload(),
                GenericTLObject.class).get();
        GenericTLObject innerObject = new GenericTLObject();
        String fieldName = "field1";
        String fieldPath = "data|" + fieldName;
        innerObject.put(fieldName, "invalidPresignedUrl");
        genericPayload.put("data", innerObject);
        List<String> presignedUrls = List.of(fieldPath);

        spiedMpfs3Helper
                .copyPresignedUrlsToMPFS3Location(presignedUrls, genericPayload, message.getPayloadSchemaName(),
                        message, contextLogger)
                .test()
                .assertFailureAndMessage(MPFBadRequestException.class, String.format(PRESIGNED_URL_COPY_FAILED,
                        fieldPath, message.getPayloadSchemaName()));
    }

    @Test
    public void testGeneratePresignedUrlsFromMPFS3Location() {
        PresignedUrlTestClass originalPayload = MPFBaseUtil.createMockTlObjectWithPresignedUrls(
                "static/1234/mpf-system/12345678/mpfs3/location");
        Message message = MPFBaseUtil.createMockDeciderMessage(contextLogger, originalPayload)
                .withPayloadSchemaName(PAYLOAD_SCHEMA_NAME + ".json");
        GenericTLObject genericPayload = Json.IMPL.decodeValueRelaxed(Json.encode(originalPayload).get(),
                GenericTLObject.class).get();
        List<String> presignedUrls = MPFBaseUtil.getPresignedUrlTestClassFieldNames();

        spiedMpfs3Helper.generatePresignedUrlsFromMPFS3Location(presignedUrls, genericPayload,
                        message.getPayloadSchemaName())
                .test()
                .assertNoErrors()
                .assertValue(updatedPayloadString -> {
                    verify(mpfs3Client, times(37)).generatePresignedUrl(anyString());
                    return Json.decodeValue(updatedPayloadString, PresignedUrlTestClass.class).get()
                            .equals(MPFBaseUtil.createMockTlObjectWithPresignedUrls(MOCK_PRESIGNED_URL));
                });
    }

    @Test
    public void testGeneratePresignedUrlsNotFromMPFS3Location() {
        PresignedUrlTestClass originalPayload = MPFBaseUtil.createMockTlObjectWithPresignedUrls(
                "http://www.testurl.com/static/1234/mpf-system/mpfs3/location");
        Message message = MPFBaseUtil.createMockDeciderMessage(contextLogger, originalPayload)
                .withPayloadSchemaName(PAYLOAD_SCHEMA_NAME + ".json");
        GenericTLObject genericPayload = Json.IMPL.decodeValueRelaxed(Json.encode(originalPayload).get(),
                GenericTLObject.class).get();
        List<String> presignedUrls = MPFBaseUtil.getPresignedUrlTestClassFieldNames();

        spiedMpfs3Helper.generatePresignedUrlsFromMPFS3Location(presignedUrls, genericPayload,
                        message.getPayloadSchemaName())
                .test()
                .assertNoErrors()
                .assertValue(updatedPayloadString -> {
                    verify(mpfs3Client, times(0)).generatePresignedUrl(anyString());
                    return !Json.decodeValue(updatedPayloadString, PresignedUrlTestClass.class).get()
                            .equals(MPFBaseUtil.createMockTlObjectWithPresignedUrls(MOCK_PRESIGNED_URL));
                });
    }

    @Test
    public void testGeneratePresignedUrlsToMPFS3LocationFailure() throws Exception {
        PresignedUrlTestClass originalPayload = MPFBaseUtil.createMockTlObjectWithPresignedUrls(
                "static/1234/mpf-system/12345678/mpfs3/location");
        Message message = MPFBaseUtil.createMockDeciderMessage(contextLogger, originalPayload);
        GenericTLObject genericPayload = Json.IMPL.decodeValueRelaxed(Json.encode(originalPayload).get(),
                GenericTLObject.class).get();
        List<String> presignedUrls = MPFBaseUtil.getPresignedUrlTestClassFieldNames();
        when(mpfs3Client.generatePresignedUrl(anyString()))
                .thenThrow(new IllegalArgumentException("Invalid presignedUrl"))
                .thenReturn("pre-signed url");

        spiedMpfs3Helper.generatePresignedUrlsFromMPFS3Location(presignedUrls, genericPayload,
                        message.getPayloadSchemaName())
                .doOnError(err -> System.out.println(err.getMessage()))
                .test()
                .assertFailureAndMessage(MPFBadRequestException.class, String.format(PRESIGNED_URL_GENERATE_FAILED,
                        presignedUrls.get(0), message.getPayloadSchemaName()));
    }

    private boolean checkPresignedUrlFieldsForUpdatedPayload(PresignedUrlTestClass originalPayload,
                                                             PresignedUrlTestClass updatedPayload,
                                                             String s3MessageKey,
                                                             boolean isResponse) {
        boolean areUpdatesCorrect = updatedPayload.getMypresignedurl()
                .equals(getExpectedMPFS3Location("mypresignedurl", s3MessageKey, isResponse))
                && updatedPayload.getData().getNestedField2().getUspresignedurl()
                .equals(getExpectedMPFS3Location("data|nestedField2|us_presignedurl", s3MessageKey, isResponse))
                && updatedPayload.getData().getTestPRESIGNEDURL()
                .equals(getExpectedMPFS3Location("data|testPRESIGNEDURL", s3MessageKey, isResponse));
        boolean areNonUpdatesCorrect = updatedPayload.getId().equals(originalPayload.getId())
                && updatedPayload.getData().getPresignedUrlNot().equals(originalPayload.getData().getPresignedUrlNot())
                && updatedPayload.getData().getNestedField().getField2()
                .equals(originalPayload.getData().getNestedField2().getField2());
        return areUpdatesCorrect && areNonUpdatesCorrect;
    }

    private String getExpectedMPFS3Location(String presignedUrl, String s3MessageKey, boolean isResponse) {
        return String.format("%s-%s%s", s3MessageKey, isResponse ? "response-" : "",
                presignedUrl.replaceAll(Pattern.quote(MPFPayloadScanner.CLASS_SEPARATOR), "-"));
    }

    @Test
    public void testSaveMessageToS3() {
        Message message = MPFBaseUtil.createMockDeciderMessage(contextLogger);
        String expectedVersionId = "testSaveMessageToS3-versionId";
        when(mpfs3Client.putObjectAsBytes(anyString(), any(), any(S3TypeEnum.class)))
                .thenReturn(Single.just(PutObjectResponse.builder().versionId(expectedVersionId).build()));

        spiedMpfs3Helper
                .saveMPFMessageToS3(message, message.determineS3MessageKey())
                .doOnSuccess(s -> System.out.println("save succeeded: message id: " + Json.encode(s).get()))
                .doOnError(e -> System.out.println("error encountered: " + e))
                .test()
                .assertNoErrors()
                .assertValue(messageKey -> message.determineS3MessageKey().equals(messageKey));
        verify(mpfs3Client, times(1))
                .putObjectAsBytes(eq(message.determineS3MessageKey()), any(), eq(S3TypeEnum.STATIC));
        assertEquals(expectedVersionId, message.getS3VersionId());
    }

    @Test
    public void testSaveMessageToS3Transfer() {
        Message message = MPFBaseUtil.createMockDeciderMessage(contextLogger);
        String expectedVersionId = "testSaveMessageToS3-versionId";
        String expectedMessageKey = message.determineS3MessageKey()
                .replace(S3TypeEnum.STATIC.toString().toLowerCase(), S3TypeEnum.TRANSFER.toString().toLowerCase());
        when(mpfs3Client.putObjectAsBytes(anyString(), any(), any(S3TypeEnum.class)))
                .thenReturn(Single.just(PutObjectResponse.builder().versionId(expectedVersionId).build()));

        spiedMpfs3Helper
                .saveMPFMessageToTransferS3(message)
                .doOnSuccess(s -> System.out.println("save succeeded: message id: " + Json.encode(s).get()))
                .doOnError(e -> System.out.println("error encountered: " + e))
                .test()
                .assertNoErrors()
                .assertValue(val -> val.equals(expectedMessageKey));
        verify(mpfs3Client, times(1))
                .putObjectAsBytes(eq(expectedMessageKey), any(), eq(S3TypeEnum.TRANSFER));
        assertEquals(expectedVersionId, message.getS3VersionId());
    }

    /**************
     * Helper methods
     */

        private static Map<String, Object> getMockDefaultConfigMap() {
            Map<String, Object> defaultConfigMap = new HashMap<>();
            Map<String, Object> moduleConfigMap = new HashMap<>();
            moduleConfigMap.put("s3bucket", MOCK_S3_BUCKET);
            moduleConfigMap.put("seedFilePath", MOCK_SEED_FILE_PATH);
            moduleConfigMap.put("initialOutboundDataSpace", MOCK_INITIAL_OUTBOUND_DATASPACE);
            moduleConfigMap.put("initialOwner", MOCK_INITIAL_OWNER);
            defaultConfigMap.put("deploymentId", MOCK_DEPLOYMENT_ID);
            defaultConfigMap.put("moduleName", MOCK_MODULE_NAME);
            defaultConfigMap.put("provider", MOCK_PROVIDER);
            defaultConfigMap.put("buildName", MOCK_BUILD_NAME);
            defaultConfigMap.put("appName", MOCK_APPLICATION_NAME);
            defaultConfigMap.put("moduleConfigMap", moduleConfigMap);
            return defaultConfigMap;
        }

        private static Single<PutObjectResponse> getMockSinglePutObjectResponse() {
            PutObjectResponse putObjectResponse = PutObjectResponse.builder()
                    .eTag("123")
                    .versionId(VERSION_ID)
                    .build();
            return Single.just(putObjectResponse);
        }

        private static Single<GetObjectAttributesResponse> getMockSingleGetObjectAttributesResponse() {
            GetObjectAttributesResponse response = GetObjectAttributesResponse.builder()
                    .objectSize(5L).build();
            return Single.just(response);
        }

    private static Single<CopyObjectResponse> getMockSingleCopyObjectResponse() {
        CopyObjectResponse copyObjectResponse = CopyObjectResponse.builder()
                .versionId(VERSION_ID)
                .build();
        return Single.just(copyObjectResponse);
    }

    private static Maybe<byte[]> getMockMaybeBytes() {
        return Maybe.just(messageInternalAsString.getBytes());
    }

        private static Maybe<byte[]> getMockEmptyMaybeBytes() {
            return Maybe.empty();
        }

        static String messageInternalAsString = "{\n"
                + "\t\"mpfContextInternal\": {\n"
                + "\t\t\"messageProcessingId\": \"123456789\",\n"
                + "\t\t\"mpfHistoryInternal\": {\n"
                + "\t\t\t\"history\": [{\n"
                + "\t\t\t\t\"sequenceNumber\": 1,\n"
                + "\t\t\t\t\"mpfHeader\": {\n"
                + "\t\t\t\t\t\"inputMessageType\": \"application-manager:messageType1:v1\",\n"
                + "\t\t\t\t\t\"messageKeyId\": \"1\",\n"
                + "\t\t\t\t\t\"messageClass\": \"DECIDER_REQUEST\",\n"
                + "\t\t\t\t\t\"destinationMessageService\": \"application-manager:messageService1\",\n"
                + "\t\t\t\t\t\"payloadSchemaName\": \"application-manager:objectType:v1\",\n"
                + "\t\t\t\t\t\"publishTime\": 1,\n"
                + "\t\t\t\t\t\"consumedTime\": 0,\n"
                + "\t\t\t\t\t\"needSkip\": false\n"
                + "\t\t\t\t},\n"
                + "\t\t\t\t\"publishTime\": 1,\n"
                + "\t\t\t\t\"consumedTime\": 1,\n"
                + "\t\t\t\t\"processTime\": 1\n"
                + "\t\t\t}, {\n"
                + "\t\t\t\t\"sequenceNumber\": 2,\n"
                + "\t\t\t\t\"mpfHeader\": {\n"
                + "\t\t\t\t\t\"inputMessageType\": \"application-manager:messageType1:v1\",\n"
                + "\t\t\t\t\t\"messageKeyId\": \"1\",\n"
                + "\t\t\t\t\t\"messageClass\": \"DECIDER_REQUEST\",\n"
                + "\t\t\t\t\t\"destinationMessageService\": \"application-manager:messageService1\",\n"
                + "\t\t\t\t\t\"payloadSchemaName\": \"application-manager:objectType:v1\",\n"
                + "\t\t\t\t\t\"publishTime\": 1,\n"
                + "\t\t\t\t\t\"consumedTime\": 0,\n"
                + "\t\t\t\t\t\"needSkip\": false\n"
                + "\t\t\t\t},\n"
                + "\t\t\t\t\"publishTime\": 1,\n"
                + "\t\t\t\t\"consumedTime\": 1,\n"
                + "\t\t\t\t\"processTime\": 1\n"
                + "\t\t\t}]\n"
                + "\t\t},\n"
                + "\t\t\"mpfStackInternal\": {\n"
                + "\t\t\t\"stack\": [{\n"
                + "\t\t\t\t\"sequenceNumber\": 1,\n"
                + "\t\t\t\t\"messageClass\": \"DECIDER_REQUEST\",\n"
                + "\t\t\t\t\"inputMessgeType\": \"application-manager:messageType1:v1\",\n"
                + "\t\t\t\t\"returnMessageService\": \"application-manager:messageService1\"\n"
                + "\t\t\t}, {\n"
                + "\t\t\t\t\"sequenceNumber\": 2,\n"
                + "\t\t\t\t\"messageClass\": \"FACT\",\n"
                + "\t\t\t\t\"inputMessgeType\": \"application-manager:messageType1:v1\",\n"
                + "\t\t\t\t\"returnMessageService\": \"application-manager:messageService1\"\n"
                + "\t\t\t}]\n"
                + "\t\t}\n"
                + "\t},\n"
                + "\t\"mpfHeaderInternal\": {\n"
                + "\t\t\"inputMessageType\": \"application-manager:messageType1:v1\",\n"
                + "\t\t\"messageKeyId\": \"1\",\n"
                + "\t\t\"messageClass\": \"DECIDER_REQUEST\",\n"
                + "\t\t\"destinationMessageService\": \"application-manager:messageService1\",\n"
                + "\t\t\"payloadSchemaName\": \"application-manager:objectType:v1\",\n"
                + "\t\t\"publishTime\": 1,\n"
                + "\t\t\"consumedTime\": 0,\n"
                + "\t\t\"needSkip\": false\n"
                + "\t},\n"
                + "\t\"dnpMessageHeaderInternal\": {\n"
                + "\t\t\"licensePlate\": \"licensePlate\",\n"
                + "\t\t\"localizationCode\": \"localizationCode\",\n"
                + "\t\t\"ownerId\": \"ownerId\",\n"
                + "\t\t\"networkNodeId\": \"networkNodeId\",\n"
                + "\t\t\"publishingAppName\": \"app-name\",\n"
                + "\t\t\"dataSpace\": \"dataspace\"\n"
                + "\t},\n"
                + "\t\"payload\": \"{\\n  \\\"$schema\\\" : \\\"http://json-schema.org/draft-04/schema#\\\",\\n  \\\"title\\\" : \\\"analytics:browse-analyticsTransactionIdentifierType-response:v1\\\",\\n  \\\"type\\\" : \\\"object\\\",\\n  \\\"javaInterfaces\\\" : [ \\\"com.tracelink.dnp.api.TLObject\\\" ],\\n  \\\"properties\\\" : {\\n    \\\"result\\\" : {\\n      \\\"title\\\" : \\\"Result\\\",\\n      \\\"description\\\" : \\\"String result\\\",\\n      \\\"type\\\" : \\\"string\\\"\\n    }\\n  },\\n  \\\"required\\\" : [ \\\"result\\\" ]\\n}\"\n"
                + "}";
        private static final String MOCK_MPF_PRESIGNED_URL = "https://devkubvir-devtest03-dnp-static.s3.amazonaws.com/"
                + "static/default/mpf-system/20221130/00000000-0000-0000-0000-000000000000/mpf-test%3Asimple-decider-"
                + "messageService-PROCESS-4d52b659-70d3-11ed-b11e-f19d83378fdd-data-testPresignedUrl?X-Amz-Security-Token"
                + "=FwoGZXIvYXdzEHAaDNsTlrLb%2Beh7DV9pDCKGAYD%2BG81Iwr9uBU3kzAEePo1mgqRozJf%2FqWGzJxcuc%2BwUw9VlUAiZEovevBU"
                + "Mv4fp%2BV0cfpJ0t9I92yGqi2WkJyFxdTRhHL2KQf9EcojEAOKmXjgKyZ3HdjdEbyWGZKYJeiNx32jrO7baGSauWIo%2FeNwMEl6OqsH"
                + "EoiWkFtxb8zJmfSRV6gV8KObGnZwGMiiVB6QqBu9KRKNziiMhbQaIaolMNdXlu%2B9YbRRrHJ0lsto7L09NvBM2&X-Amz-Algorithm="
                + "AWS4-HMAC-SHA256&X-Amz-Date=20221130T172042Z&X-Amz-SignedHeaders=host&X-Amz-Expires=60&X-Amz-Credential="
                + "ASIA4PSPCSVGBNNVPGEE%2F20221130%2Fus-east-1%2Fs3%2Faws4_request&X-Amz-Signature=6fd1e05ab99c5035a4b4eae8"
                + "5b1947505a560a7e63a5d3f6f0a48b2cfbbc530d";
        private static final String MOCK_NON_MPF_PRESIGNED_URL = "https://devkubvir-devtest03-dnp-static.s3.amazonaws.com/"
                + "static/default/mpf-test/20221130/00000000-0000-0000-0000-000000000000/mpf-test%3Asimple-decider-"
                + "messageService-PROCESS-4d52b659-70d3-11ed-b11e-f19d83378fdd-data-testPresignedUrl?X-Amz-Security-Token"
                + "=FwoGZXIvYXdzEHAaDNsTlrLb%2Beh7DV9pDCKGAYD%2BG81Iwr9uBU3kzAEePo1mgqRozJf%2FqWGzJxcuc%2BwUw9VlUAiZEovevBU"
                + "Mv4fp%2BV0cfpJ0t9I92yGqi2WkJyFxdTRhHL2KQf9EcojEAOKmXjgKyZ3HdjdEbyWGZKYJeiNx32jrO7baGSauWIo%2FeNwMEl6OqsH"
                + "EoiWkFtxb8zJmfSRV6gV8KObGnZwGMiiVB6QqBu9KRKNziiMhbQaIaolMNdXlu%2B9YbRRrHJ0lsto7L09NvBM2&X-Amz-Algorithm="
                + "AWS4-HMAC-SHA256&X-Amz-Date=20221130T172042Z&X-Amz-SignedHeaders=host&X-Amz-Expires=60&X-Amz-Credential="
                + "ASIA4PSPCSVGBNNVPGEE%2F20221130%2Fus-east-1%2Fs3%2Faws4_request&X-Amz-Signature=6fd1e05ab99c5035a4b4eae8"
                + "5b1947505a560a7e63a5d3f6f0a48b2cfbbc530d";
        private static final String MOCK_MPF_PRESIGNED_URL_URI = "static/default/mpf-system/20221130/00000000-0000-0000-"
                + "0000-000000000000/mpf-test:simple-decider-messageService-PROCESS-4d52b659-70d3-11ed-b11e-f19d83378fdd-"
                + "data-testPresignedUrl";
}

