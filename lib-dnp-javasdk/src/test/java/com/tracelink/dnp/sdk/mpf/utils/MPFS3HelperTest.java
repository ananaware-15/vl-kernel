/*
 * Copyright (C) 2023. TraceLink Inc.
 * All rights reserved.
 * www.tracelink.com
 */

package com.tracelink.dnp.sdk.mpf.utils;

import com.fasterxml.jackson.core.type.TypeReference;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.api.context.messages.MPFMessageClass;
import com.tracelink.dnp.api.context.transport.rx.EventClientRx;
import com.tracelink.dnp.api.context.transport.rx.TransportClientRx;
import com.tracelink.dnp.api.context.worldview.rx.S3ClientRx;
import com.tracelink.dnp.api.context.worldview.tldb.S3TypeEnum;
import com.tracelink.dnp.api.exceptions.MPFBadRequestException;
import com.tracelink.dnp.api.exceptions.NotFoundException;
import com.tracelink.dnp.pojos.applicationmanager.fetchmessagetypesresponsev2.ActionFetchMessageTypeMessageTypeTypeDef;
import com.tracelink.dnp.pojos.environmentmanager.mpferrorpayloadv1.EnvironmentManagerMpfErrorPayloadV1;
import com.tracelink.dnp.pojos.headers.internalrequestheaderv2.HeadersInternalRequestHeaderV2;
import com.tracelink.dnp.sdk.authzclient.VaultKeyLoader;
import com.tracelink.dnp.sdk.authzclient.VaultKeyLoaderImpl;
import com.tracelink.dnp.sdk.authzclient.token.TLAuthzTokenClient;
import com.tracelink.dnp.sdk.authzclient.token.TLAuthzTokenFactory;
import com.tracelink.dnp.sdk.context.MPFTestBaseHelper;
import com.tracelink.dnp.sdk.context.ModuleContext;
import com.tracelink.dnp.sdk.context.rx.DnpContextRxImpl;
import com.tracelink.dnp.sdk.context.transport.rx.EventClientRxImpl;
import com.tracelink.dnp.sdk.context.transport.rx.TransportClientRxImpl;
import com.tracelink.dnp.sdk.context.worldview.factory.S3ClientRxFactory;
import com.tracelink.dnp.sdk.context.worldview.rx.S3ClientRxBuilder;
import com.tracelink.dnp.sdk.context.worldview.rx.S3ClientRxImpl;
import com.tracelink.dnp.sdk.metrics.DefaultMetricRegistry;
import com.tracelink.dnp.sdk.metrics.MetricTestUtils;
import com.tracelink.dnp.sdk.models.GenericTLObject;
import com.tracelink.dnp.sdk.mpf.message.DNPMessageHeaderInternal;
import com.tracelink.dnp.sdk.mpf.message.v1.MPFContextInternal;
import com.tracelink.dnp.sdk.mpf.message.v1.MPFHeaderInternal;
import com.tracelink.dnp.sdk.mpf.message.v1.MPFKafkaMessageInternal;
import com.tracelink.dnp.sdk.mpf.message.v1.MessageInternal;
import com.tracelink.dnp.sdk.mpf.message.v1.history.MPFHistoryEntryInternal;
import com.tracelink.dnp.sdk.mpf.message.v1.history.MPFHistoryInternal;
import com.tracelink.dnp.sdk.mpf.message.v1.stack.MPFStackEntryInternal;
import com.tracelink.dnp.sdk.mpf.message.v1.stack.MPFStackInternal;
import com.tracelink.dnp.adminutils.mpf.message.Message;
import com.tracelink.dnp.adminutils.mpf.message.MessageStackEntry;
import com.tracelink.dnp.sdk.mpf.message.v2.MessageKeyUtils;
import com.tracelink.dnp.sdk.mpf.utils.pojos.PresignedUrlTestClass;
import com.tracelink.dnp.sdk.utils.GlobalConstants;
import com.tracelink.dnp.sdk.utils.Utils;
import com.tracelink.dnp.utils.parser.Json;
import io.reactivex.Maybe;
import io.reactivex.Single;
import io.vertx.core.VertxOptions;
import io.vertx.core.json.JsonObject;
import io.vertx.reactivex.core.Vertx;
import org.apache.commons.lang3.StringUtils;
import org.junit.AfterClass;
import org.junit.Before;
import org.junit.BeforeClass;
import org.junit.Ignore;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.junit.runners.BlockJUnit4ClassRunner;
import org.mockito.ArgumentMatchers;
import org.powermock.api.mockito.PowerMockito;
import org.powermock.core.classloader.annotations.PowerMockIgnore;
import org.powermock.core.classloader.annotations.PrepareForTest;
import org.powermock.modules.junit4.PowerMockRunner;
import org.powermock.modules.junit4.PowerMockRunnerDelegate;
import org.powermock.reflect.Whitebox;
import software.amazon.awssdk.core.ResponseBytes;
import software.amazon.awssdk.services.s3.model.CopyObjectResponse;
import software.amazon.awssdk.services.s3.model.GetObjectResponse;
import software.amazon.awssdk.services.s3.model.NoSuchKeyException;
import software.amazon.awssdk.services.s3.model.PutObjectResponse;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.regex.Pattern;
import java.util.stream.Collectors;

import static com.tracelink.dnp.sdk.context.worldview.BaseS3Client.PARTITION_BY_OWNER_ID;
import static com.tracelink.dnp.sdk.mpf.utils.MPFBaseUtil.CURRENT_TL_REGION;
import static com.tracelink.dnp.sdk.mpf.utils.MPFBaseUtil.OTHER_REGION;
import static com.tracelink.dnp.sdk.mpf.utils.MPFBaseUtil.OWNER_ID_2;
import static com.tracelink.dnp.sdk.mpf.utils.MPFBaseUtil.VERSION_ID;
import static com.tracelink.dnp.sdk.mpf.utils.MPFBaseUtil.createMockDeciderResponseMessage;
import static com.tracelink.dnp.sdk.mpf.utils.MPFBaseUtil.createMockGetObjectResponse;
import static com.tracelink.dnp.sdk.mpf.utils.MPFS3Client.PARTITION_BY_PUBLISHED_DATE;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.contains;
import static org.mockito.ArgumentMatchers.endsWith;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.ArgumentMatchers.isNull;
import static org.mockito.ArgumentMatchers.startsWith;
import static org.mockito.Mockito.atLeastOnce;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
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
@PrepareForTest({MPFS3Helper.class, TLAuthzTokenFactory.class, VaultKeyLoader.class, DefaultMetricRegistry.class})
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
    private static final String TRANSFER_BUCKET_NAME = "transfer-bucket-name";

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
    private static S3ClientRx s3ClientRx;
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

        s3ClientRx = mock(S3ClientRxImpl.class);
        when(s3ClientRx.putUnmodeledObjectAsBytes(any(S3TypeEnum.class), anyString(), any())).thenReturn(getMockSinglePutObjectResponse());
        when(s3ClientRx.updateUnmodeledObjectAsBytes(any(S3TypeEnum.class), anyString(), any())).thenReturn(getMockSinglePutObjectResponse());
        when(s3ClientRx.copyObject(any(S3TypeEnum.class), anyString(), any(S3TypeEnum.class), anyString())).thenReturn(getMockSinglePutObjectResponse());
        when(s3ClientRx.copyPresignedURLObject(anyString(), any(S3TypeEnum.class), anyString())).thenReturn(getMockSinglePutObjectResponse());
        when(s3ClientRx.getUnmodeledObjectAsBytes(any(S3TypeEnum.class), anyString())).thenReturn(getMockMaybeBytes());

        S3ClientRxFactory s3ClientRxFactory = mock(S3ClientRxFactory.class);
        whenNew(S3ClientRxFactory.class)
                .withArguments(any(S3ClientRxBuilder.class))
                .thenReturn(s3ClientRxFactory);

        when(s3ClientRxFactory.createClient()).thenReturn(s3ClientRx);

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

        MPFS3Helper mpfs3Helper = new MPFS3Helper(contextLogger, moduleContext, vertx);
        mpfs3Client = mock(MPFS3Client.class);
        when(mpfs3Client.putObjectAsBytes(anyString(), any(), anyString())).thenReturn(getMockSinglePutObjectResponse());
        when(mpfs3Client.copyPresignedUrl(anyString(), anyString(), anyString(), any(ContextLogger.class))).thenReturn(getMockSinglePutObjectResponse());
        when(mpfs3Client.generatePresignedUrl(anyString(), any(ContextLogger.class))).thenReturn(Single.just(MOCK_PRESIGNED_URL));
        when(mpfs3Client.generatePresignedUrlTransfer(anyString(), any(ContextLogger.class))).thenReturn(Single.just(MOCK_PRESIGNED_URL));
        when(mpfs3Client.readFromS3(anyString(), anyString()))
                .thenReturn(Single.just(ResponseBytes.fromByteArray(GetObjectResponse.builder().build(), getMockMaybeBytes().blockingGet())));
        when(mpfs3Client.copyObjectFromUri(eq(S3TypeEnum.STATIC), anyString(), eq(S3TypeEnum.TRANSFER), anyString(),
                any(ContextLogger.class)))
                .thenReturn(getMockSingleCopyObjectResponse());

        Whitebox.setInternalState(mpfs3Client, "transferBucketName", TRANSFER_BUCKET_NAME);
        spiedMpfs3Helper = spy(mpfs3Helper);
    }

    @Test
    public void testRetrieveAndDecodeMessageFromS3() {
        Message requestMessage = MPFBaseUtil.createMockActivityMessage(contextLogger);
        MessageStackEntry parentEntry = MessageUtils.getLatestMessageStackEntry(requestMessage);
        Message message = MPFBaseUtil.createMockParentDeciderMessage(contextLogger, requestMessage, false);
        when(mpfs3Client.readV2MessageFromS3(anyString(), isNull(), any(ContextLogger.class)))
                .thenReturn(Single.just(ResponseBytes.fromByteArray(GetObjectResponse.builder().build(),
                        Json.encode(message).get().getBytes())));

        spiedMpfs3Helper
                .getAndDecodeS3File(parentEntry, requestMessage.getContext().getHeaders(), true, mpfs3Client,
                        contextLogger)
                .doOnSuccess(s -> System.out.println("retrieve succeeded: message: " + Json.encode(s).get()))
                .doOnError(e -> System.out.println("error encountered: " + e))
                .test()
                .assertNoErrors()
                .assertValue(mi -> message.getMessageProcessingId().equals(mi.getMessageProcessingId()));
        verify(spiedMpfs3Helper, times(1)).getMPFMessageFromS3(any(MessageStackEntry.class),
                any(MPFS3Client.class), any(HeadersInternalRequestHeaderV2.class), any(ContextLogger.class));
        verify(mpfs3Client, times(1)).readV2MessageFromS3(eq(MessageKeyUtils.determineS3MessageKey(parentEntry, false)), isNull(), any(ContextLogger.class));
    }

    @Test
    public void testRetrieveAndDecodeMessageFromS3LegacyFormat() {
        Message requestMessage = MPFBaseUtil.createMockActivityMessage(contextLogger);
        MessageStackEntry parentEntry = MessageUtils.getLatestMessageStackEntry(requestMessage);
        Message message = MPFBaseUtil.createMockParentDeciderMessage(contextLogger, requestMessage, false);
        when(mpfs3Client.readV2MessageFromS3(eq(parentEntry.getMessageProcessingId()), isNull(), any(ContextLogger.class)))
                .thenReturn(Single.error(new RuntimeException()));
        String legacyKey = MPFS3Client.generateLegacyKeyV2(parentEntry.getMessageProcessingId(),
                parentEntry.getOwnerId(), MPFS3Helper.getDateFromEpochTime(parentEntry.getMessageProcessingStartedTime()),
                parentEntry.getDataspace(), S3TypeEnum.STATIC);
        when(mpfs3Client.readV2MessageFromS3(eq(legacyKey), isNull(), any(ContextLogger.class)))
                .thenReturn(Single.just(ResponseBytes.fromByteArray(GetObjectResponse.builder().build(),
                        Json.encode(message).get().getBytes())));

        spiedMpfs3Helper
                .getAndDecodeS3File(parentEntry, requestMessage.getContext().getHeaders(), true, mpfs3Client,
                        contextLogger)
                .doOnSuccess(s -> System.out.println("retrieve succeeded: message: " + Json.encode(s).get()))
                .doOnError(e -> System.out.println("error encountered: " + e))
                .test()
                .assertNoErrors()
                .assertValue(mi -> message.getMessageProcessingId().equals(mi.getMessageProcessingId()))
                .assertValue(mi -> !MPFS3Helper.isLegacyKey(mi.getS3MessageKey()));
        verify(mpfs3Client, times(1)).readV2MessageFromS3(eq(MessageKeyUtils.determineS3MessageKey(parentEntry, false)), isNull(), any(ContextLogger.class));
        verify(mpfs3Client, times(1)).readV2MessageFromS3(eq(legacyKey), isNull(), any(ContextLogger.class));
    }

    @Test
    public void testRetrieveAndDecodeMessageFromS3LegacyFormatUseNewS3PrefixFalse() {
        when(mpfConfigRetriever.useNewS3Prefix()).thenReturn(false);
        Message requestMessage = MPFBaseUtil.createMockActivityMessage(contextLogger);
        MessageStackEntry parentEntry = MessageUtils.getLatestMessageStackEntry(requestMessage);
        Message message = MPFBaseUtil.createMockParentDeciderMessage(contextLogger, requestMessage, false);
        when(mpfs3Client.readV2MessageFromS3(eq(MessageKeyUtils.determineS3MessageKey(parentEntry, true)), isNull(), any(ContextLogger.class)))
                .thenReturn(Single.just(ResponseBytes.fromByteArray(GetObjectResponse.builder().build(),
                        Json.encode(message).get().getBytes())));

        spiedMpfs3Helper
                .getAndDecodeS3File(parentEntry, requestMessage.getContext().getHeaders(), true, mpfs3Client,
                        contextLogger)
                .doOnSuccess(s -> System.out.println("retrieve succeeded: message: " + Json.encode(s).get()))
                .doOnError(e -> System.out.println("error encountered: " + e))
                .test()
                .assertNoErrors()
                .assertValue(mi -> message.getMessageProcessingId().equals(mi.getMessageProcessingId()))
                .assertValue(mi -> MPFS3Helper.isLegacyStaticMpfS3Location(message.getS3MessageKey()));
        verify(spiedMpfs3Helper, times(1)).getMPFMessageFromS3(any(MessageStackEntry.class),
                any(MPFS3Client.class), any(HeadersInternalRequestHeaderV2.class), any(ContextLogger.class));
        verify(mpfs3Client, times(1)).readV2MessageFromS3(eq(MessageKeyUtils.determineS3MessageKey(parentEntry, false)), isNull(), any(ContextLogger.class));
        verify(mpfs3Client, times(1)).readV2MessageFromS3(eq(MessageKeyUtils.determineS3MessageKey(parentEntry, true)), isNull(), any(ContextLogger.class));
    }

    @Test
    public void testRetrieveAndDecodeVersionedMessageFromS3() {
        Message requestMessage = MPFBaseUtil.createMockActivityMessage(contextLogger);
        MessageStackEntry parentEntry = MessageUtils.getLatestMessageStackEntry(requestMessage);
        Message message = MPFBaseUtil.createMockParentDeciderMessage(contextLogger, requestMessage, false);
        when(mpfs3Client.readV2MessageFromS3(anyString(), eq(VERSION_ID), any(ContextLogger.class)))
                .thenReturn(Single.just(ResponseBytes.fromByteArray(GetObjectResponse.builder().build(),
                        Json.encode(message).get().getBytes())));

        spiedMpfs3Helper.getAndDecodeS3File(parentEntry, requestMessage.getContext().getHeaders(), false, mpfs3Client,
                        contextLogger)
                .doOnSuccess(s -> System.out.println("retrieve succeeded: message: " + Json.encode(s).get()))
                .doOnError(e -> System.out.println("error encountered: " + e))
                .test()
                .assertNoErrors()
                .assertValue(mi -> message.getMessageProcessingId().equals(mi.getMessageProcessingId()));
        verify(mpfs3Client, times(1)).readV2MessageFromS3(eq(
                MPFS3Helper.generateS3KeyForV2Message(parentEntry.getMessageProcessingId(), parentEntry.getOwnerId(),
                        parentEntry.getMessageProcessingStartedTime(), parentEntry.getDataspace())),
                eq(parentEntry.getS3VersionId()), any(ContextLogger.class));
    }

    @Test
    public void testRetrieveAndDecodeVersionedMessageFromS3LegacyFormat() {
        Message requestMessage = MPFBaseUtil.createMockActivityMessage(contextLogger);
        MessageStackEntry parentEntry = MessageUtils.getLatestMessageStackEntry(requestMessage);
        Message message = MPFBaseUtil.createMockParentDeciderMessage(contextLogger, requestMessage, false);
        String fullKey = MPFS3Helper.generateS3KeyForV2Message(parentEntry.getMessageProcessingId(), parentEntry.getOwnerId(),
                parentEntry.getMessageProcessingStartedTime(), parentEntry.getDataspace());
        String fullLegacyKey = MPFS3Helper.generateLegacyS3KeyForV2Message(parentEntry.getMessageProcessingId(),
                parentEntry.getOwnerId(), parentEntry.getMessageProcessingStartedTime(), parentEntry.getDataspace());
        when(mpfs3Client.readV2MessageFromS3(eq(fullKey), eq(VERSION_ID), any(ContextLogger.class)))
                .thenReturn(Single.error(new RuntimeException()));
        when(mpfs3Client.readV2MessageFromS3(eq(fullLegacyKey), eq(VERSION_ID), any(ContextLogger.class)))
                .thenReturn(Single.just(ResponseBytes.fromByteArray(GetObjectResponse.builder().build(),
                        Json.encode(message).get().getBytes())));

        spiedMpfs3Helper.getAndDecodeS3File(parentEntry, requestMessage.getContext().getHeaders(), false, mpfs3Client,
                        contextLogger)
                .doOnSuccess(s -> System.out.println("retrieve succeeded: message: " + Json.encode(s).get()))
                .doOnError(e -> System.out.println("error encountered: " + e))
                .test()
                .assertNoErrors()
                .assertValue(mi -> message.getMessageProcessingId().equals(mi.getMessageProcessingId()));
        verify(mpfs3Client, times(1)).readV2MessageFromS3(eq(fullKey), eq(parentEntry.getS3VersionId()), any(ContextLogger.class));
        verify(mpfs3Client, times(1)).readV2MessageFromS3(eq(fullLegacyKey),
                eq(VERSION_ID), any(ContextLogger.class));
    }

    @Test
    public void testRetrieveAndDecodeMessageWithAdditionalFieldsFromS3() {
        Message requestMessage = createMockDeciderResponseMessage(contextLogger);
        Message message = MPFBaseUtil.createMockParentDeciderMessage(contextLogger, requestMessage, false);
        String messageAsStringWithAdditionalFields =
                MPFBaseUtil.createMockV2MessageJsonStringWithAdditionalFields(message);
        when(mpfs3Client.readV2MessageFromS3(anyString(), isNull(), any(ContextLogger.class)))
                .thenReturn(Single.just(ResponseBytes.fromByteArray(GetObjectResponse.builder().build(),
                        messageAsStringWithAdditionalFields.getBytes())));
        spiedMpfs3Helper
                .getAndDecodeS3File(MessageUtils.getLatestMessageStackEntry(requestMessage),
                        requestMessage.getContext().getHeaders(), true, mpfs3Client, contextLogger)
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
        when(mpfs3Client.readV2MessageFromS3(anyString(), isNull(), any(ContextLogger.class)))
                .thenReturn(Single.just(ResponseBytes.fromByteArray(GetObjectResponse.builder().build(),
                        messageAsStringWithAdditionalFields.getBytes())));
        spiedMpfs3Helper
                .getAndDecodeS3File(MessageKeyUtils.determineS3MessageKey(message), mpfs3Client, contextLogger)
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
        MessageStackEntry entry = new MessageStackEntry().withMessageProcessingId(message.getMessageProcessingId())
                .withOwnerId(message.getContext().getPublishingOwnerId())
                .withDataspace(message.getContext().getHeaders().getDataspace())
                .withMessagePublishedTime(message.getMessagePublishedTime());
        when(s3ClientRx.getUnmodeledObjectAsBytes(any(S3TypeEnum.class), anyString()))
                .thenReturn(Maybe.just(messageAsStringWithAdditionalFields.getBytes()));
        spiedMpfs3Helper
                .getAndDecodeS3File(entry, s3ClientRx, contextLogger)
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
                        message, mpfs3Client,
                        contextLogger)
                .doOnComplete(() -> {
                    String updatedPayloadString = Json.encode(payload).get();
                    PresignedUrlTestClass updatedPayload = Json.decodeValue(updatedPayloadString,
                            PresignedUrlTestClass.class).get();
                    compareUris(updatedPayloadString, false, message.getS3MessageKey(), message.getMessageProcessingId());
                    assertTrue(checkPresignedUrlFieldsForUpdatedPayload(originalPayload, updatedPayload,
                            message.getS3MessageKey(), false, message.getMessageProcessingId()));
                })
                .test()
                .assertNoErrors();

        verify(mpfs3Client, times(37)).copyPresignedUrl(anyString(), anyString(), anyString(), any(ContextLogger.class));
    }

    @Test
    public void testCopyPresignedUrlsToMPFS3LocationTransfer() {
        PresignedUrlTestClass originalPayload = MPFBaseUtil.createMockTlObjectWithPresignedUrls(MOCK_MPF_PRESIGNED_URL_URI);
        Message message = MPFBaseUtil.createMockDeciderMessage(contextLogger, originalPayload)
                .withPayloadSchemaName(PAYLOAD_SCHEMA_NAME + ".json")
                .withDestinationTLRegion(OTHER_REGION);
        Map<String, Object> payload = new ObjectMapper().convertValue(Json.IMPL.decodeValueRelaxed(Json.encode(originalPayload).get(),
                GenericTLObject.class).get(), new TypeReference<>() {});
        List<String> presignedUrls = MPFBaseUtil.getPresignedUrlTestClassFieldNames();

        spiedMpfs3Helper
                .copyPresignedUrlsToMPFS3Location(presignedUrls, payload, message.getPayloadSchemaName(), message,
                        mpfs3Client, contextLogger)
                .doOnComplete(() -> {
                    String updatedPayloadString = Json.encode(payload).get();
                    PresignedUrlTestClass updatedPayload = Json.decodeValue(updatedPayloadString,
                            PresignedUrlTestClass.class).get();
                    compareUris(updatedPayloadString, false, MessageKeyUtils.createS3TransferMessageKeyForSelf(message),
                            message.getMessageProcessingId());
                    assertTrue(checkPresignedUrlFieldsForUpdatedPayload(originalPayload, updatedPayload,
                            MessageKeyUtils.createS3TransferMessageKeyForSelf(message), false, message.getMessageProcessingId()));
                })
                .test()
                .assertNoErrors();

        verify(mpfs3Client, times(37)).copyObjectFromUri(any(S3TypeEnum.class), anyString(),
                any(S3TypeEnum.class), anyString(), any(ContextLogger.class));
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
                    compareUris(updatedPayloadString, false, MessageKeyUtils.determineS3MessageKey(message)
                            .replace(S3TypeEnum.STATIC.toString().toLowerCase(),
                                    S3TypeEnum.TRANSFER.toString().toLowerCase()), message.getMessageProcessingId());
                    checkPresignedUrlFieldsForUpdatedPayload(originalPayload, updatedPayload,
                            MessageKeyUtils.determineS3MessageKey(message)
                                    .replace(S3TypeEnum.STATIC.toString().toLowerCase(),
                                            S3TypeEnum.TRANSFER.toString().toLowerCase()),
                            false, message.getMessageProcessingId());
                })
                .test()
                .assertNoErrors();

        verify(mpfs3Client, times(37))
                .copyObjectFromUri(eq(S3TypeEnum.STATIC), anyString(), eq(S3TypeEnum.TRANSFER), anyString(), any(ContextLogger.class));
        verify(mpfs3Client, times(37)).copyPresignedUrl(anyString(), anyString(), anyString(), any(ContextLogger.class));
    }

    @Test
    public void testCopyPresignedUrlsToMPFS3Location_response() {
        PresignedUrlTestClass originalPayload = MPFBaseUtil.createMockTlObjectWithPresignedUrls(MOCK_NON_MPF_PRESIGNED_URL);
        Message message = MPFBaseUtil.createMockDeciderMessage(contextLogger, originalPayload)
                .withPayloadSchemaName(PAYLOAD_SCHEMA_NAME + ".json");
        Map<String, Object> payload = new ObjectMapper().convertValue(originalPayload, new TypeReference<>() {});
        List<String> presignedUrls = MPFBaseUtil.getPresignedUrlTestClassFieldNames();
        message.withMessageClass(ActionFetchMessageTypeMessageTypeTypeDef.MessageClass.DECIDER_RESPONSE);
        spiedMpfs3Helper
                .copyPresignedUrlsToMPFS3Location(presignedUrls, payload, message.getPayloadSchemaName(),
                        message, mpfs3Client,
                        contextLogger)
                .doOnComplete(() -> {
                    String updatedPayloadString = Json.encode(payload).get();
                    PresignedUrlTestClass updatedPayload = Json.decodeValue(updatedPayloadString,
                            PresignedUrlTestClass.class).get();
                    compareUris(updatedPayloadString, true, message.getS3MessageKey(), message.getMessageProcessingId());
                    assertTrue(checkPresignedUrlFieldsForUpdatedPayload(originalPayload, updatedPayload,
                            message.getS3MessageKey(), true, message.getMessageProcessingId()));
                })
                .test()
                .assertNoErrors();
    }

    @Test
    public void testCopyPresignedUrlsToMPFS3TransferLocation_responseDifferentOwner() {
        PresignedUrlTestClass originalPayload = MPFBaseUtil.createMockTlObjectWithPresignedUrls(MOCK_NON_MPF_PRESIGNED_URL);
        Message message = MPFBaseUtil.createMockDeciderMessage(contextLogger, originalPayload)
                .withPayloadSchemaName(PAYLOAD_SCHEMA_NAME + ".json");
        MessageKeyUtils.populateS3MessageKeyForSelf(message);
        message.setDestinationTLRegion(OTHER_REGION);
        message.getContext().setPublishingOwnerId(OWNER_ID_2);
        Map<String, Object> payload = new ObjectMapper().convertValue(originalPayload, new TypeReference<>() {});
        List<String> presignedUrls = MPFBaseUtil.getPresignedUrlTestClassFieldNames();
        message.withMessageClass(ActionFetchMessageTypeMessageTypeTypeDef.MessageClass.DECIDER_RESPONSE);
        spiedMpfs3Helper
                .copyPresignedUrlsToMPFS3Location(presignedUrls, payload, message.getPayloadSchemaName(),
                        message, s3ClientRx,
                        contextLogger)
                .test()
                .awaitCount(1)
                .assertNoErrors()
                .assertValue(updatedPayloadString -> {
                    PresignedUrlTestClass updatedPayload = Json.decodeValue(updatedPayloadString,
                            PresignedUrlTestClass.class).get();
                    compareUris(updatedPayloadString, true, MessageKeyUtils.createS3TransferMessageKeyForSelf(message),
                            message.getMessageProcessingId());
                    return checkPresignedUrlFieldsForUpdatedPayload(originalPayload, updatedPayload,
                            MessageKeyUtils.createS3TransferMessageKeyForSelf(message), true, message.getMessageProcessingId())
                            && MessageKeyUtils.createS3TransferMessageKeyForSelf(message).contains(OWNER_ID_2);
                });
        verify(s3ClientRx, atLeastOnce()).copyObject(eq(S3TypeEnum.STATIC), contains(OWNER_ID + "/"),
                eq(S3TypeEnum.TRANSFER), contains(OWNER_ID_2));
    }

    @Test
    public void testReuseMPFS3PresignedUrls() {
        PresignedUrlTestClass originalPayload = MPFBaseUtil.createMockTlObjectWithPresignedUrls(MOCK_MPF_PRESIGNED_URL);
        Message message = MPFBaseUtil.createMockDeciderMessage(contextLogger, originalPayload)
                .withPayloadSchemaName(PAYLOAD_SCHEMA_NAME + ".json");
        Map<String, Object> payload = Json.IMPL.decodeValueRelaxed(Json.encode(originalPayload).get(),
                GenericTLObject.class).get();
        List<String> presignedUrls = MPFBaseUtil.getPresignedUrlTestClassFieldNames();

        spiedMpfs3Helper
                .copyPresignedUrlsToMPFS3Location(presignedUrls, payload, message.getPayloadSchemaName(),
                        message, mpfs3Client,
                        contextLogger)
                .doOnComplete(() -> {
                    String updatedPayloadString = Json.encode(payload).get();
                    assertEquals(Json.decodeValue(updatedPayloadString,
                            PresignedUrlTestClass.class).get(),
                            MPFBaseUtil.createMockTlObjectWithPresignedUrls(MOCK_MPF_PRESIGNED_URL_URI));
                })
                .test()
                .assertNoErrors();
    }

    @Test
    public void testReuseMPFLegacyS3PresignedUrls() {
        PresignedUrlTestClass originalPayload = MPFBaseUtil.createMockTlObjectWithPresignedUrls(MOCK_MPF_LEGACY_PRESIGNED_URL);
        Message message = MPFBaseUtil.createMockDeciderMessage(contextLogger, originalPayload)
                .withPayloadSchemaName(PAYLOAD_SCHEMA_NAME + ".json");
        Map<String, Object> payload = Json.IMPL.decodeValueRelaxed(Json.encode(originalPayload).get(),
                GenericTLObject.class).get();
        List<String> presignedUrls = MPFBaseUtil.getPresignedUrlTestClassFieldNames();

        spiedMpfs3Helper
                .copyPresignedUrlsToMPFS3Location(presignedUrls, payload, message.getPayloadSchemaName(),
                        message, mpfs3Client,
                        contextLogger)
                .doOnComplete(() -> {
                    String updatedPayloadString = Json.encode(payload).get();
                    assertEquals(Json.decodeValue(updatedPayloadString,
                                    PresignedUrlTestClass.class).get(),
                            MPFBaseUtil.createMockTlObjectWithPresignedUrls(MOCK_MPF_LEGACY_PRESIGNED_URL_URI));
                })
                .test()
                .assertNoErrors();
    }

    @Test
    public void testReuseMPFS3PresignedUrls_nestedField() {
        PresignedUrlTestClass originalPayload =
                MPFBaseUtil.createMockTlObjectWithPresignedUrls(MOCK_MPF_PRESIGNED_URL_NESTED);
        Message message = MPFBaseUtil.createMockDeciderMessage(contextLogger, originalPayload)
                .withPayloadSchemaName(PAYLOAD_SCHEMA_NAME + ".json");
        Map<String, Object> payload = Json.IMPL.decodeValueRelaxed(Json.encode(originalPayload).get(),
                GenericTLObject.class).get();
        List<String> presignedUrls = MPFBaseUtil.getPresignedUrlTestClassFieldNames();

        spiedMpfs3Helper
                .copyPresignedUrlsToMPFS3Location(presignedUrls, payload, message.getPayloadSchemaName(),
                        message, mpfs3Client,
                        contextLogger)
                .doOnComplete(() -> {
                    String updatedPayloadString = Json.encode(payload).get();
                    assertEquals(Json.decodeValue(updatedPayloadString,
                                    PresignedUrlTestClass.class).get(),
                            MPFBaseUtil.createMockTlObjectWithPresignedUrls(MOCK_MPF_PRESIGNED_URL_NESTED_URI));
                })
                .test()
                .assertNoErrors();
    }

    @Test
    public void testReuseMPFS3PresignedUrls_nestedFieldURI() {
        PresignedUrlTestClass originalPayload =
                MPFBaseUtil.createMockTlObjectWithPresignedUrls(MOCK_MPF_PRESIGNED_URL_NESTED_URI);
        Message message = MPFBaseUtil.createMockDeciderMessage(contextLogger, originalPayload)
                .withPayloadSchemaName(PAYLOAD_SCHEMA_NAME + ".json");
        Map<String, Object> payload = Json.IMPL.decodeValueRelaxed(Json.encode(originalPayload).get(),
                GenericTLObject.class).get();
        List<String> presignedUrls = MPFBaseUtil.getPresignedUrlTestClassFieldNames();

        spiedMpfs3Helper
                .copyPresignedUrlsToMPFS3Location(presignedUrls, payload, message.getPayloadSchemaName(),
                        message, mpfs3Client,
                        contextLogger)
                .doOnComplete(() -> {
                    String updatedPayloadString = Json.encode(payload).get();
                    assertEquals(Json.decodeValue(updatedPayloadString,
                                    PresignedUrlTestClass.class).get(),
                            MPFBaseUtil.createMockTlObjectWithPresignedUrls(MOCK_MPF_PRESIGNED_URL_NESTED_URI));
                })
                .test()
                .assertNoErrors();
    }

    @Test
    public void testDontReuseTransferMPFS3PresignedUrls() {
        PresignedUrlTestClass originalPayload = MPFBaseUtil.createMockTlObjectWithPresignedUrls(MOCK_MPF_PRESIGNED_URL
                .replace("static", "transfer"));
        Message message = MPFBaseUtil.createMockDeciderMessage(contextLogger, originalPayload)
                .withPayloadSchemaName(PAYLOAD_SCHEMA_NAME + ".json");
        Map<String, Object> payload = Json.IMPL.decodeValueRelaxed(Json.encode(originalPayload).get(),
                GenericTLObject.class).get();
        List<String> presignedUrls = MPFBaseUtil.getPresignedUrlTestClassFieldNames();

        spiedMpfs3Helper
                .copyPresignedUrlsToMPFS3Location(presignedUrls, payload, message.getPayloadSchemaName(),
                        message, mpfs3Client,
                        contextLogger)
                .doOnComplete(() -> {
                    String updatedPayloadString = Json.encode(payload).get();
                    PresignedUrlTestClass updatedPayload = Json.decodeValue(updatedPayloadString,
                            PresignedUrlTestClass.class).get();
                    compareUris(updatedPayloadString, false, message.getS3MessageKey(), message.getMessageProcessingId());
                    assertTrue(checkPresignedUrlFieldsForUpdatedPayload(originalPayload, updatedPayload,
                            message.getS3MessageKey(), false, message.getMessageProcessingId()));
                })
                .test()
                .assertNoErrors();
    }

    /**
     * Verify that when the NewS3Prefix feature flag is enabled, the copying of pre-signed URLs works as expected
     * with the Worldview S3 client.
     */
    @Test
    public void testCopyPresignedUrlsToMPFS3Location_wvS3Client() {
        PresignedUrlTestClass originalPayload = MPFBaseUtil.createMockTlObjectWithPresignedUrls(MOCK_NON_MPF_PRESIGNED_URL);
        Message message = MPFBaseUtil.createMockDeciderMessage(contextLogger, originalPayload)
                .withPayloadSchemaName(PAYLOAD_SCHEMA_NAME + ".json");
        GenericTLObject genericPayload = Json.IMPL.decodeValueRelaxed(Json.encode(originalPayload).get(),
                GenericTLObject.class).get();
        List<String> presignedUrls = MPFBaseUtil.getPresignedUrlTestClassFieldNames();

        spiedMpfs3Helper
                .copyPresignedUrlsToMPFS3Location(presignedUrls, genericPayload, message.getPayloadSchemaName(),
                        message, s3ClientRx, contextLogger)
                .test()
                .assertNoErrors()
                .assertValue(updatedPayloadString -> {
                    // Compare URIs on the payload
                    compareUris(updatedPayloadString, false, message.getS3MessageKey(), message.getMessageProcessingId());

                    // Verify the WV S3Client gets called to do the actual copy operation with the expected parameters.
                    verify(s3ClientRx, times(37)).copyPresignedURLObject(any(), any(), any());
                    Arrays.stream(EXPECTED_PRESIGNED_URL_SUFFIXES).forEach(
                        suffix -> verify(s3ClientRx).copyPresignedURLObject(anyString(), eq(S3TypeEnum.STATIC), endsWith(suffix)));

                    PresignedUrlTestClass updatedPayload = Json.decodeValue(updatedPayloadString,
                            PresignedUrlTestClass.class).get();
                    return checkPresignedUrlFieldsForUpdatedPayload(originalPayload, updatedPayload,
                            message.getS3MessageKey(), false, message.getMessageProcessingId());
                });
    }

    /**
     * Verify that when the NewS3Prefix feature flag is disabled, the copying of pre-signed URLs works as expected
     * with the Worldview S3 client.
     */
    @Test
    public void testCopyPresignedUrlsToMPFS3Location_wvS3Client_legacyS3Prefix() {
        // Simulate the feature flag being disabled so that old S3 prefixes are used.
        when(mpfConfigRetriever.useNewS3Prefix()).thenReturn(false);
        PresignedUrlTestClass originalPayload = MPFBaseUtil.createMockTlObjectWithPresignedUrls(MOCK_NON_MPF_PRESIGNED_URL);
        Message message = MPFBaseUtil.createMockDeciderMessage(contextLogger, originalPayload)
            .withPayloadSchemaName(PAYLOAD_SCHEMA_NAME + ".json");
        GenericTLObject genericPayload = Json.IMPL.decodeValueRelaxed(Json.encode(originalPayload).get(),
            GenericTLObject.class).get();
        List<String> presignedUrls = MPFBaseUtil.getPresignedUrlTestClassFieldNames();

        spiedMpfs3Helper
            .copyPresignedUrlsToMPFS3Location(presignedUrls, genericPayload, message.getPayloadSchemaName(),
                message, s3ClientRx, contextLogger)
            .test()
            .assertNoErrors()
            .assertValue(updatedPayloadString -> {
                // Compare URIs on the payload
                compareUris(updatedPayloadString, false, message.getS3MessageKey(), message.getMessageProcessingId());

                // Verify the WV S3Client gets called to do the actual copy operation with the expected parameters.
                verify(s3ClientRx, times(37)).copyPresignedURLObject(any(), any(), any());
                Arrays.stream(EXPECTED_PRESIGNED_URL_SUFFIXES).forEach(
                    suffix -> verify(s3ClientRx).copyPresignedURLObject(anyString(), eq(S3TypeEnum.STATIC), endsWith(suffix)));

                PresignedUrlTestClass updatedPayload = Json.decodeValue(updatedPayloadString,
                    PresignedUrlTestClass.class).get();
                return checkPresignedUrlFieldsForUpdatedPayload(originalPayload, updatedPayload,
                    message.getS3MessageKey(), false, message.getMessageProcessingId());
            });
    }

    @Test
    public void testDontReuseTransferMPFS3PresignedUrls_wvS3Client() {
        PresignedUrlTestClass originalPayload = MPFBaseUtil.createMockTlObjectWithPresignedUrls(MOCK_MPF_PRESIGNED_URL
                .replace("static", "transfer"));
        Message message = createMockDeciderResponseMessage(contextLogger, originalPayload)
                .withPayloadSchemaName(PAYLOAD_SCHEMA_NAME + ".json");
        Map<String, Object> genericPayload = Json.IMPL.decodeValueRelaxed(Json.encode(originalPayload).get(),
                GenericTLObject.class).get();
        List<String> presignedUrls = MPFBaseUtil.getPresignedUrlTestClassFieldNames();

        spiedMpfs3Helper
                .copyPresignedUrlsToMPFS3Location(presignedUrls, genericPayload, message.getPayloadSchemaName(),
                        message, s3ClientRx, contextLogger)
                .test()
                .assertNoErrors()
                .assertValue(updatedPayloadString -> {
                    compareUris(updatedPayloadString, true, message.getS3MessageKey(), message.getMessageProcessingId());

                    PresignedUrlTestClass updatedPayload = Json.decodeValue(updatedPayloadString,
                            PresignedUrlTestClass.class).get();
                    return checkPresignedUrlFieldsForUpdatedPayload(originalPayload, updatedPayload,
                            message.getS3MessageKey(), true, message.getMessageProcessingId());
                });
    }

    @Test
    public void testFileInMpfS3ButIsMrMessage() {
        PresignedUrlTestClass originalPayload = MPFBaseUtil.createMockTlObjectWithPresignedUrls(MOCK_MPF_PRESIGNED_URL);
        Message message = MPFBaseUtil.createMockDeciderMessage(contextLogger, originalPayload)
                .withPayloadSchemaName(PAYLOAD_SCHEMA_NAME + ".json");
        message.setDestinationTLRegion("tl-eu-region");
        Map<String, Object> payload = Json.IMPL.decodeValueRelaxed(Json.encode(originalPayload).get(),
                GenericTLObject.class).get();
        List<String> presignedUrls = MPFBaseUtil.getPresignedUrlTestClassFieldNames();

        spiedMpfs3Helper
                .copyPresignedUrlsToMPFS3Location(presignedUrls, payload, message.getPayloadSchemaName(),
                        message, mpfs3Client, contextLogger)
                .test()
                .assertNoErrors();
        verify(mpfs3Client, never()).copyPresignedUrl(anyString(), anyString(), anyString(), any(ContextLogger.class));
        verify(mpfs3Client, times(37)).copyObjectFromUri(eq(S3TypeEnum.STATIC),
                anyString(), eq(S3TypeEnum.TRANSFER), anyString(), any(ContextLogger.class));
    }

    @Test
    public void testFileInMpfS3ButIsMrMessage_wvClient() {
        PresignedUrlTestClass originalPayload = MPFBaseUtil.createMockTlObjectWithPresignedUrls(MOCK_MPF_PRESIGNED_URL_URI);
        Message message = MPFBaseUtil.createMockDeciderMessage(contextLogger, originalPayload)
                .withPayloadSchemaName(PAYLOAD_SCHEMA_NAME + ".json")
                .withDestinationTLRegion(OTHER_REGION);
        Map<String, Object> payload = Json.IMPL.decodeValueRelaxed(Json.encode(originalPayload).get(),
                GenericTLObject.class).get();
        List<String> presignedUrls = MPFBaseUtil.getPresignedUrlTestClassFieldNames();

        spiedMpfs3Helper
                .copyPresignedUrlsToMPFS3Location(presignedUrls, payload, message.getPayloadSchemaName(),
                        message, s3ClientRx, contextLogger)
                .test()
                .assertNoErrors();
        verify(s3ClientRx, never()).copyPresignedURLObject(anyString(), any(S3TypeEnum.class), anyString());
        String key = StringUtils.stripEnd(MPFS3Helper.generateKeyForS3ClientRx(message.getMessageProcessingId(),
                        message.getContext().getPublishingOwnerId(),
                        MPFS3Helper.getDateFromEpochTime(message.getMessageProcessingStartedTime())),
                message.getMessageProcessingId());
        verify(s3ClientRx, times(37)).copyObject(eq(S3TypeEnum.STATIC),
                startsWith(MOCK_MPF_PRESIGNED_URL_WV_S3_URI), eq(S3TypeEnum.TRANSFER),
                startsWith(key));
    }

    @Test
    public void testFileInMpfTransferS3ButIsMrMessage() {
        PresignedUrlTestClass originalPayload = MPFBaseUtil.createMockTlObjectWithPresignedUrls(MOCK_MPF_TRANSFER_PRESIGNED_URL_URI);
        Message message = MPFBaseUtil.createMockDeciderMessage(contextLogger, originalPayload)
                .withPayloadSchemaName(PAYLOAD_SCHEMA_NAME + ".json");
        message.setDestinationTLRegion(OTHER_REGION);
        Map<String, Object> payload = Json.IMPL.decodeValueRelaxed(Json.encode(originalPayload).get(),
                GenericTLObject.class).get();
        List<String> presignedUrls = MPFBaseUtil.getPresignedUrlTestClassFieldNames();
        spiedMpfs3Helper
                .copyPresignedUrlsToMPFS3Location(presignedUrls, payload, message.getPayloadSchemaName(),
                        message, mpfs3Client, contextLogger)
                .test()
                .assertNoErrors();
        verify(mpfs3Client, never()).copyPresignedUrl(anyString(), anyString(), anyString(), any(ContextLogger.class));
        verify(mpfs3Client, never()).copyObjectFromUri(eq(S3TypeEnum.STATIC),
                anyString(), eq(S3TypeEnum.TRANSFER), anyString(), any(ContextLogger.class));
    }

    @Test
    public void testUrlInMpfTransferS3() {
        PresignedUrlTestClass originalPayload = MPFBaseUtil.createMockTlObjectWithPresignedUrls(MOCK_MPF_TRANSFER_PRESIGNED_URL);
        Message message = MPFBaseUtil.createMockDeciderMessage(contextLogger, originalPayload)
                .withPayloadSchemaName(PAYLOAD_SCHEMA_NAME + ".json")
                .withDestinationTLRegion(OTHER_REGION);
        Map<String, Object> payload = Json.IMPL.decodeValueRelaxed(Json.encode(originalPayload).get(),
                GenericTLObject.class).get();
        List<String> presignedUrls = MPFBaseUtil.getPresignedUrlTestClassFieldNames();
        spiedMpfs3Helper
                .copyPresignedUrlsToMPFS3Location(presignedUrls, payload, message.getPayloadSchemaName(),
                        message, mpfs3Client, contextLogger)
                .test()
                .assertNoErrors();
        verify(mpfs3Client, times(37)).copyPresignedUrl(anyString(), anyString(), anyString(), any(ContextLogger.class));
        verify(mpfs3Client, times(37)).copyObjectFromUri(eq(S3TypeEnum.STATIC), anyString(),
                eq(S3TypeEnum.TRANSFER), anyString(), any(ContextLogger.class));
    }

    @Test
    public void testUrlInMpfTransferS3_publishToTargetRegion() {
        PresignedUrlTestClass originalPayload = MPFBaseUtil.createMockTlObjectWithPresignedUrls(MOCK_MPF_TRANSFER_PRESIGNED_URL);
        Message message = MPFBaseUtil.createMockDeciderMessage(contextLogger, originalPayload)
                .withPayloadSchemaName(PAYLOAD_SCHEMA_NAME + ".json")
                .withOriginatingTLRegion(OTHER_REGION)
                .withDestinationTLRegion(CURRENT_TL_REGION);
        Map<String, Object> payload = Json.IMPL.decodeValueRelaxed(Json.encode(originalPayload).get(),
                GenericTLObject.class).get();
        List<String> presignedUrls = MPFBaseUtil.getPresignedUrlTestClassFieldNames();
        spiedMpfs3Helper
                .copyPresignedUrlsToMPFS3Location(presignedUrls, payload, message.getPayloadSchemaName(),
                        message, s3ClientRx, contextLogger)
                .test()
                .assertNoErrors();
        verify(s3ClientRx, times(37)).copyPresignedURLObject(eq(MOCK_MPF_TRANSFER_PRESIGNED_URL),
                eq(S3TypeEnum.STATIC), anyString());
        verify(s3ClientRx, never()).copyObject(eq(S3TypeEnum.STATIC), anyString(), eq(S3TypeEnum.TRANSFER), anyString());
    }

    private void compareUris(String updatedPayloadString, boolean isResponse, String destinationS3Key,
                             String messageProcessingIdId) {
        List<String> expectedPresignedUrlValues = MPFBaseUtil.getPresignedUrlTestClassFieldNames()
                .stream().map(presignedUrl ->
                        getExpectedMPFS3Location(presignedUrl, destinationS3Key, isResponse, messageProcessingIdId))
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
        String response = isResponse ? "response-" : "";

        String filePrefix = mpfConfigRetriever.useNewS3Prefix() ?
            StringUtils.stripEnd(destinationS3Key, messageProcessingIdId) :
            (destinationS3Key + "-");

        assertTrue(updatedPayloadString.contains(filePrefix + response + "data-nestedFieldArray-testPresignedUrl[0]"));
        assertTrue(updatedPayloadString.contains(filePrefix + response + "data-nestedFieldArray-anotherPresignedUrl[0]"));
        assertTrue(updatedPayloadString.contains(filePrefix + response + "data-nestedFieldArray-macpresignedUrl[0]"));
        assertTrue(updatedPayloadString.contains(filePrefix + response + "data-nestedFieldArray-us_presignedurl[0]"));
        assertTrue(updatedPayloadString.contains(filePrefix + response + "data-nestedFieldArray-testPresignedUrl[1]"));
        assertTrue(updatedPayloadString.contains(filePrefix + response + "data-nestedFieldArray-anotherPresignedUrl[1]"));
        assertTrue(updatedPayloadString.contains(filePrefix + response + "data-nestedFieldArray-macpresignedUrl[1]"));
        assertTrue(updatedPayloadString.contains(filePrefix + response + "data-nestedFieldArray-us_presignedurl[1]"));
        assertTrue(updatedPayloadString.contains(filePrefix + response + "data-doubleNestedFieldArray-nestedFields[0]-testPresignedUrl[0]"));
        assertTrue(updatedPayloadString.contains(filePrefix + response + "data-doubleNestedFieldArray-nestedFields[0]-anotherPresignedUrl[0]"));
        assertTrue(updatedPayloadString.contains(filePrefix + response + "data-doubleNestedFieldArray-nestedFields[0]-macpresignedUrl[0]"));
        assertTrue(updatedPayloadString.contains(filePrefix + response + "data-doubleNestedFieldArray-nestedFields[0]-us_presignedurl[0]"));
        assertTrue(updatedPayloadString.contains(filePrefix + response + "data-doubleNestedFieldArray-nestedFields[0]-testPresignedUrl[1]"));
        assertTrue(updatedPayloadString.contains(filePrefix + response + "data-doubleNestedFieldArray-nestedFields[0]-anotherPresignedUrl[1]"));
        assertTrue(updatedPayloadString.contains(filePrefix + response + "data-doubleNestedFieldArray-nestedFields[0]-macpresignedUrl[1]"));
        assertTrue(updatedPayloadString.contains(filePrefix + response + "data-doubleNestedFieldArray-nestedFields[0]-us_presignedurl[1]"));
        assertTrue(updatedPayloadString.contains(filePrefix + response + "data-doubleNestedFieldArray-nestedFields[1]-testPresignedUrl[0]"));
        assertTrue(updatedPayloadString.contains(filePrefix + response + "data-doubleNestedFieldArray-nestedFields[1]-anotherPresignedUrl[0]"));
        assertTrue(updatedPayloadString.contains(filePrefix + response + "data-doubleNestedFieldArray-nestedFields[1]-macpresignedUrl[0]"));
        assertTrue(updatedPayloadString.contains(filePrefix + response + "data-doubleNestedFieldArray-nestedFields[1]-us_presignedurl[0]"));
        assertTrue(updatedPayloadString.contains(filePrefix + response + "data-doubleNestedFieldArray-nestedFields[1]-testPresignedUrl[1]"));
        assertTrue(updatedPayloadString.contains(filePrefix + response + "data-doubleNestedFieldArray-nestedFields[1]-anotherPresignedUrl[1]"));
        assertTrue(updatedPayloadString.contains(filePrefix + response + "data-doubleNestedFieldArray-nestedFields[1]-macpresignedUrl[1]"));
        assertTrue(updatedPayloadString.contains(filePrefix + response + "data-doubleNestedFieldArray-nestedFields[1]-us_presignedurl[1]"));
    }

    private static final String[] EXPECTED_PRESIGNED_URL_SUFFIXES = {
        "mypresignedurl",
        "wfpresignedUrl",
        "dmPresignedURL",
        "data-testPRESIGNEDURL",
        "data-yourPresignedURL",
        "data-nestedField-testPresignedUrl",
        "data-nestedField-anotherPresignedUrl",
        "data-nestedField-macpresignedUrl",
        "data-nestedField-us_presignedurl",
        "data-nestedField2-testPresignedUrl",
        "data-nestedField2-anotherPresignedUrl",
        "data-nestedField2-macpresignedUrl",
        "data-nestedField2-us_presignedurl",
        "data-nestedFieldArray-testPresignedUrl[0]",
        "data-nestedFieldArray-testPresignedUrl[1]",
        "data-nestedFieldArray-anotherPresignedUrl[0]",
        "data-nestedFieldArray-anotherPresignedUrl[1]",
        "data-nestedFieldArray-macpresignedUrl[0]",
        "data-nestedFieldArray-macpresignedUrl[1]",
        "data-nestedFieldArray-us_presignedurl[0]",
        "data-nestedFieldArray-us_presignedurl[1]",
        "data-doubleNestedFieldArray-nestedFields[0]-testPresignedUrl[0]",
        "data-doubleNestedFieldArray-nestedFields[0]-testPresignedUrl[1]",
        "data-doubleNestedFieldArray-nestedFields[1]-testPresignedUrl[0]",
        "data-doubleNestedFieldArray-nestedFields[1]-testPresignedUrl[1]",
        "data-doubleNestedFieldArray-nestedFields[0]-anotherPresignedUrl[0]",
        "data-doubleNestedFieldArray-nestedFields[0]-anotherPresignedUrl[1]",
        "data-doubleNestedFieldArray-nestedFields[1]-anotherPresignedUrl[0]",
        "data-doubleNestedFieldArray-nestedFields[1]-anotherPresignedUrl[1]",
        "data-doubleNestedFieldArray-nestedFields[0]-macpresignedUrl[0]",
        "data-doubleNestedFieldArray-nestedFields[0]-macpresignedUrl[1]",
        "data-doubleNestedFieldArray-nestedFields[1]-macpresignedUrl[0]",
        "data-doubleNestedFieldArray-nestedFields[1]-macpresignedUrl[1]",
        "data-doubleNestedFieldArray-nestedFields[0]-us_presignedurl[0]",
        "data-doubleNestedFieldArray-nestedFields[0]-us_presignedurl[1]",
        "data-doubleNestedFieldArray-nestedFields[1]-us_presignedurl[0]",
        "data-doubleNestedFieldArray-nestedFields[1]-us_presignedurl[1]"
    };

    @Test
    public void testCopyPresignedUrlsToMPFS3TransferLocation_wvS3Client() {
        PresignedUrlTestClass originalPayload = MPFBaseUtil.createMockTlObjectWithPresignedUrls(MOCK_NON_MPF_TRANSFER_PRESIGNED_URL);
        Message message = MPFBaseUtil.createMockDeciderMessage(contextLogger, originalPayload)
                .withPayloadSchemaName(PAYLOAD_SCHEMA_NAME + ".json")
                .withDestinationTLRegion(OTHER_REGION);
        GenericTLObject genericPayload = Json.IMPL.decodeValueRelaxed(Json.encode(originalPayload).get(),
                GenericTLObject.class).get();
        List<String> presignedUrls = MPFBaseUtil.getPresignedUrlTestClassFieldNames();
        spiedMpfs3Helper
                .copyPresignedUrlsToMPFS3Location(presignedUrls, genericPayload, message.getPayloadSchemaName(),
                        message, s3ClientRx, contextLogger)
                .test()
                .assertNoErrors()
                .assertValue(updatedPayloadString -> {
                    compareUris(updatedPayloadString, false, MessageKeyUtils.createS3TransferMessageKeyForSelf(message),
                            message.getMessageProcessingId());
                    PresignedUrlTestClass updatedPayload = Json.decodeValue(updatedPayloadString,
                            PresignedUrlTestClass.class).get();
                    return checkPresignedUrlFieldsForUpdatedPayload(originalPayload, updatedPayload,
                            MessageKeyUtils.createS3TransferMessageKeyForSelf(message), false, message.getMessageProcessingId());
                });
    }

    @Test
    public void testCopyPresignedUrlsToMPFS3LocationFailure() {
        PresignedUrlTestClass originalPayload = MPFBaseUtil.createMockTlObjectWithPresignedUrls(MOCK_NON_MPF_PRESIGNED_URL);
        Message message = MPFBaseUtil.createMockDeciderMessage(contextLogger, originalPayload);
        GenericTLObject genericPayload = Json.IMPL.decodeValueRelaxed(Json.encode(originalPayload).get(),
                GenericTLObject.class).get();
        List<String> presignedUrls = MPFBaseUtil.getPresignedUrlTestClassFieldNames();
        when(mpfs3Client.copyPresignedUrl(anyString(), anyString(), anyString(), any(ContextLogger.class)))
                .thenReturn(Single.error(new IllegalArgumentException("Invalid presignedUrl")))
                .thenReturn(getMockSinglePutObjectResponse());

        spiedMpfs3Helper
                .copyPresignedUrlsToMPFS3Location(presignedUrls, genericPayload, message.getPayloadSchemaName(),
                        message, mpfs3Client, contextLogger)
                .test()
                .assertFailure(IllegalArgumentException.class);
    }

    @Test
    public void testCopyPresignedUrlsToMPFS3LocationFailure_wvS3Client() {
        PresignedUrlTestClass originalPayload = MPFBaseUtil.createMockTlObjectWithPresignedUrls(MOCK_NON_MPF_PRESIGNED_URL);
        Message message = MPFBaseUtil.createMockDeciderMessage(contextLogger, originalPayload);
        GenericTLObject genericPayload = Json.IMPL.decodeValueRelaxed(Json.encode(originalPayload).get(),
                GenericTLObject.class).get();
        List<String> presignedUrls = MPFBaseUtil.getPresignedUrlTestClassFieldNames();
        when(s3ClientRx.copyPresignedURLObject(anyString(), any(S3TypeEnum.class), anyString()))
                .thenReturn(Single.error(new IllegalArgumentException("Invalid presignedUrl")))
                .thenReturn(getMockSinglePutObjectResponse());

        spiedMpfs3Helper
                .copyPresignedUrlsToMPFS3Location(presignedUrls, genericPayload, message.getPayloadSchemaName(),
                        message, s3ClientRx, contextLogger)
                .test()
                .assertFailure(IllegalArgumentException.class);
    }

    @Test
    public void testCopyPresignedUrlFileToS3Transfer() {
        PresignedUrlTestClass originalPayload = MPFBaseUtil.createMockTlObjectWithPresignedUrls(MOCK_NON_MPF_TRANSFER_PRESIGNED_URL);
        Message message = MPFBaseUtil.createMockDeciderMessage(contextLogger, originalPayload)
                .withPayloadSchemaName(PAYLOAD_SCHEMA_NAME + ".json")
                .withDestinationTLRegion(OTHER_REGION);
        GenericTLObject genericPayload = Json.IMPL.decodeValueRelaxed(Json.encode(originalPayload).get(),
                GenericTLObject.class).get();
        List<String> presignedUrls = MPFBaseUtil.getPresignedUrlTestClassFieldNames();

        spiedMpfs3Helper
                .copyPresignedUrlsToMPFS3Location(presignedUrls, genericPayload,
                        message.getPayloadSchemaName(), message, mpfs3Client, contextLogger)
                .doOnComplete(() -> {
                    String updatedPayloadString = Json.encode(genericPayload).get();
                    PresignedUrlTestClass updatedPayload = Json.decodeValue(updatedPayloadString,
                            PresignedUrlTestClass.class).get();
                    compareUris(updatedPayloadString, false, MessageKeyUtils.createS3TransferMessageKeyForSelf(message),
                            message.getMessageProcessingId());
                    assertTrue(checkPresignedUrlFieldsForUpdatedPayload(originalPayload, updatedPayload,
                            MessageKeyUtils.createS3TransferMessageKeyForSelf(message), false, message.getMessageProcessingId()));
                })
                .test()
                .assertNoErrors();
    }

    @Test
    public void testInvalidPresignedUrlFailure() {
        Message message = MPFBaseUtil.createMockDeciderMessage(contextLogger);
        GenericTLObject genericPayload = Json.IMPL.decodeValueRelaxed(message.getPayload(),
                GenericTLObject.class).get();
        String fieldName = "field1";
        genericPayload.put(fieldName, "invalidPresignedUrl");
        List<String> presignedUrls = List.of(fieldName);
        when(mpfs3Client.copyPresignedUrl(anyString(), anyString(), anyString(), any(ContextLogger.class)))
                .thenReturn(Single.error(new IllegalArgumentException("Invalid presignedUrl")));

        spiedMpfs3Helper
                .copyPresignedUrlsToMPFS3Location(presignedUrls, genericPayload, message.getPayloadSchemaName(),
                        message, mpfs3Client, contextLogger)
                .test()
                .assertFailureAndMessage(MPFBadRequestException.class, String.format("Pre-signed url field %s does not "
                                + "contain a valid url for message with id %s.", fieldName, message.getMessageProcessingId()));
    }

    @Test
    public void testInvalidPresignedUrlBypassFailure_errorResponse() {
        Message message = MPFBaseUtil.createMockErrorMessage(contextLogger);
        GenericTLObject genericPayload = Json.IMPL.decodeValueRelaxed(Json.IMPL.decodeValueRelaxed(
                        message.getPayload(), EnvironmentManagerMpfErrorPayloadV1.class).get().getData().getInitiatingPayload(),
                GenericTLObject.class).get();
        String fieldName = "field1";
        genericPayload.put(fieldName, "invalidPresignedUrl");
        List<String> presignedUrls = List.of(fieldName);
        when(mpfs3Client.copyPresignedUrl(anyString(), anyString(), anyString(), any(ContextLogger.class)))
                .thenReturn(Single.error(new IllegalArgumentException("Invalid presignedUrl")));
        spiedMpfs3Helper
                .copyPresignedUrlsToMPFS3Location(presignedUrls, genericPayload, PAYLOAD_SCHEMA_NAME,
                        message, mpfs3Client, contextLogger)
                .test()
                .awaitCount(1)
                .assertNoErrors();
    }
    @Test
    public void testInvalidPresignedUrlBypassFailure_multiRegionResponse() {
        Message message = MPFBaseUtil.createMockMultiRegionResponseMessage(createMockDeciderResponseMessage(contextLogger));
        GenericTLObject genericPayload = Json.IMPL.decodeValueRelaxed(message.getPayload(), GenericTLObject.class).get();
        String fieldName = "field1";
        genericPayload.put(fieldName, "invalidPresignedUrl");
        List<String> presignedUrls = List.of(fieldName);
        when(mpfs3Client.copyPresignedUrl(anyString(), anyString(), anyString(), any(ContextLogger.class)))
                .thenReturn(Single.error(new IllegalArgumentException("Invalid presignedUrl")));
        spiedMpfs3Helper
                .copyPresignedUrlsToMPFS3Location(presignedUrls, genericPayload, message.getPayloadSchemaName(),
                        message, mpfs3Client, contextLogger)
                .test()
                .awaitCount(1)
                .assertNoErrors();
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
        when(mpfs3Client.copyPresignedUrl(anyString(), anyString(), anyString(), any(ContextLogger.class)))
                .thenReturn(Single.error(new IllegalArgumentException("Invalid presignedUrl")));

        spiedMpfs3Helper
                .copyPresignedUrlsToMPFS3Location(presignedUrls, genericPayload, message.getPayloadSchemaName(),
                        message, mpfs3Client, contextLogger)
                .test()
                .assertFailureAndMessage(MPFBadRequestException.class, String.format("Pre-signed url field %s "
                                + "does not contain a valid url for message with id %s.",
                        fieldPath, message.getMessageProcessingId()));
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
        String staticBucketName = "static-bucket-name";
        Whitebox.setInternalState(mpfs3Client, "staticBucketName", staticBucketName);

        spiedMpfs3Helper.generatePresignedUrlsFromMPFS3Location(presignedUrls, genericPayload,
                        message.getPayloadSchemaName(), mpfs3Client)
                .test()
                .assertNoErrors()
                .assertValue(updatedPayloadString -> {
                    verify(mpfs3Client, times(37))
                            .generatePresignedUrl(anyString(), any(ContextLogger.class));
                    return Json.decodeValue(updatedPayloadString, PresignedUrlTestClass.class).get()
                            .equals(MPFBaseUtil.createMockTlObjectWithPresignedUrls(MOCK_PRESIGNED_URL));
                });
    }

    @Test
    public void testGeneratePresignedUrlsFromMPFS3Location_nestedField() {
        PresignedUrlTestClass originalPayload = MPFBaseUtil.createMockTlObjectWithPresignedUrls(
                "static/1234/mpf-system/12345678/mpfs3/location[0]");
        Message message = MPFBaseUtil.createMockDeciderMessage(contextLogger, originalPayload)
                .withPayloadSchemaName(PAYLOAD_SCHEMA_NAME + ".json");
        GenericTLObject genericPayload = Json.IMPL.decodeValueRelaxed(Json.encode(originalPayload).get(),
                GenericTLObject.class).get();
        List<String> presignedUrls = MPFBaseUtil.getPresignedUrlTestClassFieldNames();
        String staticBucketName = "static-bucket-name";
        Whitebox.setInternalState(mpfs3Client, "staticBucketName", staticBucketName);

        spiedMpfs3Helper.generatePresignedUrlsFromMPFS3Location(presignedUrls, genericPayload,
                        message.getPayloadSchemaName(), mpfs3Client)
                .test()
                .assertNoErrors()
                .assertValue(updatedPayloadString -> {
                    verify(mpfs3Client, times(37))
                            .generatePresignedUrl(anyString(), any(ContextLogger.class));
                    return Json.decodeValue(updatedPayloadString, PresignedUrlTestClass.class).get()
                            .equals(MPFBaseUtil.createMockTlObjectWithPresignedUrls(MOCK_PRESIGNED_URL));
                });
    }

    @Test
    public void testGeneratePresignedUrlsFromMPFTransferUrls() {
        PresignedUrlTestClass originalPayload = MPFBaseUtil.createMockTlObjectWithPresignedUrls(
                MOCK_MPF_TRANSFER_PRESIGNED_URL);
        Message message = MPFBaseUtil.createMockDeciderMessage(contextLogger, originalPayload)
                .withPayloadSchemaName(PAYLOAD_SCHEMA_NAME + ".json");
        GenericTLObject genericPayload = Json.IMPL.decodeValueRelaxed(Json.encode(originalPayload).get(),
                GenericTLObject.class).get();
        List<String> presignedUrls = MPFBaseUtil.getPresignedUrlTestClassFieldNames();
        spiedMpfs3Helper.generatePresignedUrlsFromMPFS3Location(presignedUrls, genericPayload,
                        message.getPayloadSchemaName(), mpfs3Client)
                .test()
                .assertNoErrors()
                .assertValue(updatedPayloadString -> {
                    verify(mpfs3Client, times(37)).generatePresignedUrlTransfer(anyString(), any(ContextLogger.class));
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
                        message.getPayloadSchemaName(), mpfs3Client)
                .test()
                .assertNoErrors()
                .assertValue(updatedPayloadString -> {
                    verify(mpfs3Client, times(0)).generatePresignedUrl(anyString(), any(ContextLogger.class));
                    return !Json.decodeValue(updatedPayloadString, PresignedUrlTestClass.class).get()
                            .equals(MPFBaseUtil.createMockTlObjectWithPresignedUrls(MOCK_PRESIGNED_URL));
                });
    }

    @Test
    public void testGeneratePresignedUrlsToMPFS3LocationFailure() {
        PresignedUrlTestClass originalPayload = MPFBaseUtil.createMockTlObjectWithPresignedUrls(
                "static/1234/mpf-system/12345678/mpfs3/location");
        Message message = MPFBaseUtil.createMockDeciderMessage(contextLogger, originalPayload);
        GenericTLObject genericPayload = Json.IMPL.decodeValueRelaxed(Json.encode(originalPayload).get(),
                GenericTLObject.class).get();
        List<String> presignedUrls = MPFBaseUtil.getPresignedUrlTestClassFieldNames();
        String staticBucketName = "static-bucket-name";
        Whitebox.setInternalState(mpfs3Client, "staticBucketName", staticBucketName);
        when(mpfs3Client.generatePresignedUrl(anyString(), any(ContextLogger.class)))
                .thenThrow(new IllegalArgumentException("Invalid presignedUrl"));

        spiedMpfs3Helper.generatePresignedUrlsFromMPFS3Location(presignedUrls, genericPayload,
                        message.getPayloadSchemaName(), mpfs3Client)
                .doOnError(err -> System.out.println(err.getMessage()))
                .test()
                .assertFailure(IllegalArgumentException.class);
    }

    private boolean checkPresignedUrlFieldsForUpdatedPayload(PresignedUrlTestClass originalPayload,
                                                             PresignedUrlTestClass updatedPayload,
                                                             String s3MessageKey,
                                                             boolean isResponse,
                                                             String mpId) {
        boolean areUpdatesCorrect = updatedPayload.getMypresignedurl()
                .equals(getExpectedMPFS3Location("mypresignedurl", s3MessageKey, isResponse, mpId))
                && updatedPayload.getData().getNestedField2().getUspresignedurl()
                .equals(getExpectedMPFS3Location("data|nestedField2|us_presignedurl", s3MessageKey, isResponse, mpId))
                && updatedPayload.getData().getTestPRESIGNEDURL()
                .equals(getExpectedMPFS3Location("data|testPRESIGNEDURL", s3MessageKey, isResponse, mpId));
        boolean areNonUpdatesCorrect = updatedPayload.getId().equals(originalPayload.getId())
                && updatedPayload.getData().getPresignedUrlNot().equals(originalPayload.getData().getPresignedUrlNot())
                && updatedPayload.getData().getNestedField().getField2()
                .equals(originalPayload.getData().getNestedField2().getField2());
        return areUpdatesCorrect && areNonUpdatesCorrect;
    }

    private String getExpectedMPFS3Location(String presignedUrl, String s3MessageKey, boolean isResponse,
                                            String mpId) {
        String fileKey = (mpfConfigRetriever.useNewS3Prefix()) ?
            StringUtils.stripEnd(s3MessageKey, mpId) :
            (s3MessageKey + "-");

        return String.format("%s%s%s", fileKey, isResponse ? "response-" : "",
                presignedUrl.replaceAll(Pattern.quote(MPFPayloadScanner.CLASS_SEPARATOR), "-"));
    }

    @Test
    public void testRetrieveFromS3() {
        MessageInternal messageInternal = createMockMessageInternal();

        String s3ObjectId = "123456789-1591904768144";
        spiedMpfs3Helper
                .getMPFMessageFromS3(s3ObjectId, messageInternal.getDnpMessageHeaderInternal(), mpfs3Client)
                .map(resp -> Json.decodeValue(resp, MessageInternal.class).get())
                .flatMap(Single::just)
                .doOnSuccess(s -> System.out.println("retrieve succeeded: messageInternal: " + Json.encode(s).get()))
                .doOnError(e -> System.out.println("error encountered: " + e))
                .test()
                .assertNoErrors()
                .assertValue(mi -> messageProcessingId.equals(mi.getMpfContextInternal().getMessageProcessingId()));
    }

    @Test
    public void testSaveToS3() {
        MessageInternal messageInternal = createMockMessageInternal();

        spiedMpfs3Helper.saveMPFMessageToS3(Json.encode(messageInternal).get(),
                        messageInternal.getDnpMessageHeaderInternal(),
                        messageInternal.getMpfContextInternal().getMessageProcessingId(),
                        messageInternal.getMpfContextInternal().getVersion(), mpfs3Client)
                .flatMap(Single::just)
                .doOnSuccess(s -> System.out.println("save succeeded: s3Id: " + s + " - kafkaMessage: " + s))
                .doOnError(e -> System.out.println("error encountered: " + e))
                .test()
                .assertNoErrors()
                .assertValue(km -> km.contains(messageProcessingId));
    }

    @Test
    public void testSaveMessageToS3() {
        Message message = MPFBaseUtil.createMockDeciderMessage(contextLogger);
        String expectedVersionId = "testSaveMessageToS3-versionId";
        when(mpfs3Client.putObjectAsBytes(anyString(), any(), any(S3TypeEnum.class)))
                .thenReturn(Single.just(PutObjectResponse.builder().versionId(expectedVersionId).build()));

        spiedMpfs3Helper
                .saveMPFMessageToS3(message, MessageKeyUtils.determineS3MessageKey(message), mpfs3Client)
                .doOnSuccess(s -> System.out.println("save succeeded: message id: " + Json.encode(s).get()))
                .doOnError(e -> System.out.println("error encountered: " + e))
                .test()
                .assertNoErrors()
                .assertValue(messageKey -> MessageKeyUtils.determineS3MessageKey(message).equals(messageKey))
                .assertValue(messageKey -> !MPFS3Helper.isLegacyKey(messageKey));
        verify(mpfs3Client, times(1))
                .putObjectAsBytes(eq(MessageKeyUtils.determineS3MessageKey(message)), any(), eq(S3TypeEnum.STATIC));
        assertEquals(expectedVersionId, message.getS3VersionId());
    }

    @Test
    public void testSaveMessageToS3UseNewS3PrefixFalse() {
        when(mpfConfigRetriever.useNewS3Prefix()).thenReturn(false);
        Message message = MPFBaseUtil.createMockDeciderMessage(contextLogger);
        String expectedVersionId = "testSaveMessageToS3-versionId";
        when(mpfs3Client.putObjectAsBytes(anyString(), any(), any(S3TypeEnum.class)))
                .thenReturn(Single.just(PutObjectResponse.builder().versionId(expectedVersionId).build()));

        spiedMpfs3Helper
                .saveMPFMessageToS3(message, MessageKeyUtils.determineS3MessageKey(message), mpfs3Client)
                .doOnSuccess(s -> System.out.println("save succeeded: message id: " + Json.encode(s).get()))
                .doOnError(e -> System.out.println("error encountered: " + e))
                .test()
                .assertNoErrors()
                .assertValue(messageKey -> MessageKeyUtils.determineS3MessageKey(message).equals(messageKey))
                .assertValue(MPFS3Helper::isLegacyStaticMpfS3Location);
        verify(mpfs3Client, times(1))
                .putObjectAsBytes(eq(MessageKeyUtils.determineS3MessageKey(message)), any(), eq(S3TypeEnum.STATIC));
        assertEquals(expectedVersionId, message.getS3VersionId());
    }

    @Test
    public void testSaveMessageToS3Transfer() {
        Message message = MPFBaseUtil.createMockDeciderMessage(contextLogger);
        String expectedVersionId = "testSaveMessageToS3-versionId";
        String expectedMessageKey = MessageKeyUtils.determineS3MessageKey(message)
                .replace(S3TypeEnum.STATIC.toString().toLowerCase(), S3TypeEnum.TRANSFER.toString().toLowerCase());
        when(mpfs3Client.putObjectAsBytes(anyString(), any(), any(S3TypeEnum.class)))
                .thenReturn(Single.just(PutObjectResponse.builder().versionId(expectedVersionId).build()));

        spiedMpfs3Helper
                .saveMPFMessageToTransferS3(message, mpfs3Client)
                .doOnSuccess(s -> System.out.println("save succeeded: message id: " + Json.encode(s).get()))
                .doOnError(e -> System.out.println("error encountered: " + e))
                .test()
                .assertNoErrors()
                .assertValue(expectedMessageKey::equals)
                .assertValue(key -> !MPFS3Helper.isLegacyKey(key));
        verify(mpfs3Client, times(1))
                .putObjectAsBytes(eq(expectedMessageKey), any(), eq(S3TypeEnum.TRANSFER));
        assertEquals(expectedVersionId, message.getS3VersionId());
    }

    @Test
    public void testSaveMessageToS3TransferUseNewS3PrefixFalse() {
        when(mpfConfigRetriever.useNewS3Prefix()).thenReturn(false);
        Message message = MPFBaseUtil.createMockDeciderMessage(contextLogger);
        String expectedVersionId = "testSaveMessageToS3-versionId";
        String expectedMessageKey = MessageKeyUtils.determineS3MessageKey(message)
                .replace(S3TypeEnum.STATIC.toString().toLowerCase(), S3TypeEnum.TRANSFER.toString().toLowerCase());
        when(mpfs3Client.putObjectAsBytes(anyString(), any(), any(S3TypeEnum.class)))
                .thenReturn(Single.just(PutObjectResponse.builder().versionId(expectedVersionId).build()));

        spiedMpfs3Helper
                .saveMPFMessageToTransferS3(message, mpfs3Client)
                .doOnSuccess(s -> System.out.println("save succeeded: message id: " + Json.encode(s).get()))
                .doOnError(e -> System.out.println("error encountered: " + e))
                .test()
                .assertNoErrors()
                .assertValue(expectedMessageKey::equals)
                .assertValue(MPFS3Helper::isLegacyTransferMpfS3Location);
        verify(mpfs3Client, times(1))
                .putObjectAsBytes(eq(expectedMessageKey), any(), eq(S3TypeEnum.TRANSFER));
        assertEquals(expectedVersionId, message.getS3VersionId());
    }

    @Test
    public void testSaveToS3_wvS3ClientCreate() {
        Message message = MPFBaseUtil.createMockV2Message(contextLogger);
        String expectedVersionId = "testSaveToS3_wvS3ClientCreate-versionId";
        when(s3ClientRx.putUnmodeledObjectAsBytes(eq(S3TypeEnum.STATIC), anyString(), any()))
                .thenReturn(Single.just(PutObjectResponse.builder().versionId(expectedVersionId).build()));
        spiedMpfs3Helper.saveMPFMessageToS3(message, false, s3ClientRx)
                .doOnSuccess(s -> System.out.println("save succeeded: s3Id: " + s + " - kafkaMessage: " + s))
                .doOnError(e -> System.out.println("error encountered: " + e))
                .test()
                .assertNoErrors()
                .assertValue(km -> km.equals(MessageKeyUtils.determineS3MessageKey(message)))
                .assertValue(km -> !MPFS3Helper.isLegacyKey(km));
        verify(s3ClientRx, times(1)).putUnmodeledObjectAsBytes(eq(S3TypeEnum.STATIC),
                ArgumentMatchers.contains(message.getMessageProcessingId()), any());
        assertEquals(expectedVersionId, message.getS3VersionId());
    }

    @Test
    public void testSaveToS3_wvS3ClientCreateUseNewS3PrefixFalse() {
        when(mpfConfigRetriever.useNewS3Prefix()).thenReturn(false);
        Message message = MPFBaseUtil.createMockV2Message(contextLogger);
        String expectedVersionId = "testSaveToS3_wvS3ClientCreate-versionId";
        when(s3ClientRx.putUnmodeledObjectAsBytes(eq(S3TypeEnum.STATIC), anyString(), any()))
                .thenReturn(Single.just(PutObjectResponse.builder().versionId(expectedVersionId).build()));
        spiedMpfs3Helper.saveMPFMessageToS3(message, false, s3ClientRx)
                .doOnSuccess(s -> System.out.println("save succeeded: s3Id: " + s + " - kafkaMessage: " + s))
                .doOnError(e -> System.out.println("error encountered: " + e))
                .test()
                .assertNoErrors()
                .assertValue(km -> km.equals(MessageKeyUtils.determineS3MessageKey(message)))
                .assertValue(MPFS3Helper::isLegacyStaticMpfS3Location);
        verify(s3ClientRx, times(1)).putUnmodeledObjectAsBytes(eq(S3TypeEnum.STATIC),
                eq(MPFS3Helper.generateLegacyKeyForS3ClientRx(message.getMessageProcessingId(), OWNER_ID,
                        MPFS3Helper.getDateFromEpochTime(message.getMessageProcessingStartedTime()))), any());
        assertEquals(expectedVersionId, message.getS3VersionId());
    }

    @Test
    public void testSaveToS3_wvS3ClientUpdate() {
        Message message = MPFBaseUtil.createMockV2Message(contextLogger);
        String expectedVersionId = "testSaveToS3_wvS3ClientUpdate-versionId";
        when(s3ClientRx.updateUnmodeledObjectAsBytes(eq(S3TypeEnum.STATIC), anyString(), any()))
                .thenReturn(Single.just(PutObjectResponse.builder().versionId(expectedVersionId).build()));
        spiedMpfs3Helper.saveMPFMessageToS3(message, true, s3ClientRx)
                .doOnSuccess(s -> System.out.println("save succeeded: s3Id: " + s + " - kafkaMessage: " + s))
                .doOnError(e -> System.out.println("error encountered: " + e))
                .test()
                .assertNoErrors()
                .assertValue(km -> km.equals(MessageKeyUtils.determineS3MessageKey(message)));
        verify(s3ClientRx, times(1)).updateUnmodeledObjectAsBytes(eq(S3TypeEnum.STATIC),
                ArgumentMatchers.contains(message.getMessageProcessingId()), any());
        assertEquals(expectedVersionId, message.getS3VersionId());
    }

    @Test
    public void testSaveToS3_wvS3ClientUnknownCreate() {
        Message message = MPFBaseUtil.createMockV2Message(contextLogger);
        String expectedVersionId = "testSaveToS3_wvS3ClientUnknownCreate-versionId";
        when(s3ClientRx.putUnmodeledObjectAsBytes(eq(S3TypeEnum.STATIC), anyString(), any()))
                .thenReturn(Single.just(PutObjectResponse.builder().versionId(expectedVersionId).build()));
        when(s3ClientRx.doesObjectExist(eq(S3TypeEnum.STATIC), anyString())).thenReturn(Single.just(false));
        spiedMpfs3Helper.saveMPFMessageToS3(message, null, s3ClientRx)
                .doOnSuccess(s -> System.out.println("save succeeded: s3Id: " + s + " - kafkaMessage: " + s))
                .doOnError(e -> System.out.println("error encountered: " + e))
                .test()
                .assertNoErrors()
                .assertValue(km -> km.equals(MessageKeyUtils.determineS3MessageKey(message)));
        verify(s3ClientRx, times(1)).putUnmodeledObjectAsBytes(eq(S3TypeEnum.STATIC),
                ArgumentMatchers.contains(message.getMessageProcessingId()), any());
        assertEquals(expectedVersionId, message.getS3VersionId());
    }

    @Test
    public void testSaveToS3_wvS3ClientUnknownUpdate() {
        Message message = MPFBaseUtil.createMockV2Message(contextLogger);
        String expectedVersionId = "testSaveToS3_wvS3ClientUnknownUpdate-versionId";
        when(s3ClientRx.updateUnmodeledObjectAsBytes(eq(S3TypeEnum.STATIC), anyString(), any()))
                .thenReturn(Single.just(PutObjectResponse.builder().versionId(expectedVersionId).build()));

        when(s3ClientRx.doesObjectExist(eq(S3TypeEnum.STATIC), anyString())).thenReturn(Single.just(true));
        spiedMpfs3Helper.saveMPFMessageToS3(message, null, s3ClientRx)
                .doOnSuccess(s -> System.out.println("save succeeded: s3Id: " + s + " - kafkaMessage: " + s))
                .doOnError(e -> System.out.println("error encountered: " + e))
                .test()
                .assertNoErrors()
                .assertValue(km -> km.equals(MessageKeyUtils.determineS3MessageKey(message)));
        verify(s3ClientRx, times(1)).updateUnmodeledObjectAsBytes(eq(S3TypeEnum.STATIC),
                ArgumentMatchers.contains(message.getMessageProcessingId()), any());
        assertEquals(expectedVersionId, message.getS3VersionId());
    }

    @Test
    public void testSaveToS3_wvS3ClientUnknownUpdate_differentOwner() {
        Message message = MPFBaseUtil.createMockV2Message(contextLogger);
        MessageKeyUtils.populateS3MessageKeyForSelf(message);
        message.getContext().setPublishingOwnerId(OWNER_ID_2);
        String expectedVersionId = "testSaveToS3_wvS3ClientUnknownUpdate-versionId";
        when(s3ClientRx.updateUnmodeledObjectAsBytes(eq(S3TypeEnum.STATIC), anyString(), any()))
                .thenReturn(Single.just(PutObjectResponse.builder().versionId(expectedVersionId).build()));

        when(s3ClientRx.doesObjectExist(eq(S3TypeEnum.STATIC), anyString())).thenReturn(Single.just(true));
        spiedMpfs3Helper.saveMPFMessageToS3(message, null, s3ClientRx)
                .doOnSuccess(s -> System.out.println("save succeeded: s3Id: " + s + " - kafkaMessage: " + s))
                .doOnError(e -> System.out.println("error encountered: " + e))
                .test()
                .assertNoErrors()
                .assertValue(km -> km.equals(MessageKeyUtils.determineS3MessageKey(message)))
                .assertValue(km -> !km.contains(OWNER_ID_2));
        verify(s3ClientRx, times(1)).updateUnmodeledObjectAsBytes(eq(S3TypeEnum.STATIC),
                ArgumentMatchers.contains(message.getMessageProcessingId()), any());
        verify(s3ClientRx, times(0)).updateUnmodeledObjectAsBytes(eq(S3TypeEnum.STATIC),
                ArgumentMatchers.contains(OWNER_ID_2), any());
        assertEquals(expectedVersionId, message.getS3VersionId());
    }

    @Test
    // TODO: This test has to be modified for various errors thrown by mfps3Client
    public void testRetrieveFromS3Failure() {
        when(mpfs3Client.readFromS3(anyString(), anyString()))
                .thenReturn(Single.error(NoSuchKeyException.builder().message("The specified key does not exist.").build()));
        MessageInternal messageInternal = createMockMessageInternal();
        String s3ObjectId = "123456789-1591904768144";
        spiedMpfs3Helper
                .getMPFMessageFromS3(s3ObjectId, messageInternal.getDnpMessageHeaderInternal(), mpfs3Client)
                .flatMap(Single::just)
                .doOnSuccess(s -> System.out.println("retrieve succeeded: messageInternal: " + Json.encode(s).get()))
                .doOnError(e -> System.out.println("error encountered: " + e))
                .test()
                .assertFailure(err -> err.getMessage().contains("The specified key does not exist"));
    }

    @Test
    public void testSaveToS3Failure() {
        when(mpfs3Client.putObjectAsBytes(anyString(), any(), anyString())).thenReturn(Single.error(new NotFoundException("No such key")));
        MessageInternal messageInternal = createMockMessageInternal();
        HeadersInternalRequestHeaderV2 headers = MessageUtils.getHeadersFromMessage(
                messageInternal.getDnpMessageHeaderInternal(),
                messageInternal.getMpfHeaderInternal().getInputMessageType(),
                moduleContext, "activity-service");

        spiedMpfs3Helper.saveMPFMessageToS3(Json.encode(messageInternal).get(),
                        messageInternal.getDnpMessageHeaderInternal(),
                        messageInternal.getMpfContextInternal().getMessageProcessingId(),
                        messageInternal.getMpfContextInternal().getVersion(), mpfs3Client)
                .flatMap(Single::just)
                .doOnSuccess(s -> System.out.println("save succeeded: s3Id: " + s + " - kafkaMessage: " + s))
                .doOnError(e -> System.out.println("error encountered: " + e))
                .test()
                .assertFailure(err -> "No such key".equals(err.getMessage()));
    }

    @Test
    public void testGetMPFMessageFromS3() {
        Message message = MPFBaseUtil.createMockV2Message(contextLogger);
        when(mpfs3Client.readV2MessageFromS3(anyString(), anyString(), any(ContextLogger.class)))
                .thenReturn(Single.just(createMockGetObjectResponse(Json.encode(message).get(), VERSION_ID)));

        spiedMpfs3Helper.getMPFMessageFromS3(MessageKeyUtils.determineS3MessageKey(message), VERSION_ID, mpfs3Client, contextLogger)
                .test().awaitCount(1).assertNoErrors();
        verify(mpfs3Client, times(1)).readV2MessageFromS3(eq(MessageKeyUtils.determineS3MessageKey(message)),
                eq(VERSION_ID), any(ContextLogger.class));
    }

    /**
     * Tests against a real s3 bucket.
     * Need to point to a valid s3 bucket that is accessible and need to comment out before each section.
     */
    @Ignore
    @Test
    public void testRealRetrieveFromS3() {
        VertxOptions options = new VertxOptions().setEventLoopPoolSize(1);
        JsonObject config = new JsonObject(getMockDefaultConfigMap());
        ModuleContext moduleContext = ModuleContext.builder(config).build();
        ContextLogger contextLogger = Utils.createStartUpLogger(MPFS3HelperTest.class, moduleContext);
        MPFS3Helper mpfs3Helper = new MPFS3Helper(contextLogger, moduleContext, vertx);

        MessageInternal messageInternal = createMockMessageInternal();
        HeadersInternalRequestHeaderV2 headers = MessageUtils.getHeadersFromMessage(
                messageInternal.getDnpMessageHeaderInternal(),
                messageInternal.getMpfHeaderInternal().getInputMessageType(),
                moduleContext, "activity-service");
        String s3ObjectId = "123456789-1591994540476";

        MPFKafkaMessageInternal kafkaMessageInternal = new MPFKafkaMessageInternal();
        kafkaMessageInternal.setDnpMessageHeaderInternal(messageInternal.getDnpMessageHeaderInternal());
        kafkaMessageInternal.setMpfHeaderInternal(messageInternal.getMpfHeaderInternal());
        kafkaMessageInternal.setS3ObjectId(s3ObjectId);
        kafkaMessageInternal.setS3ObjectVersion("");
        mpfs3Helper.getMPFMessageFromS3(s3ObjectId, messageInternal.getDnpMessageHeaderInternal(), mpfs3Client)
                .flatMap(Single::just)
                .doOnSuccess(s -> System.out.println("retrieve succeeded: messageInternal: " + Json.encode(s).get()))
                .doOnError(e -> System.out.println("error encountered: " + e))
                .subscribe();
    }

    /**
     * Tests against a real s3 bucket.
     * Need to point to a valid s3 bucket that is accessible and need to comment out before each section.
     */
    @Ignore
    @Test
    public void testRealSaveToS3() {
        VertxOptions options = new VertxOptions().setEventLoopPoolSize(1);
        JsonObject config = new JsonObject(getMockDefaultConfigMap());
        ModuleContext moduleContext = ModuleContext.builder(config).build();
        ContextLogger contextLogger = Utils.createStartUpLogger(MPFS3HelperTest.class, moduleContext);
        MPFS3Helper mpfs3Helper = new MPFS3Helper(contextLogger, moduleContext, vertx);

        MessageInternal messageInternal = createMockMessageInternal();
        HeadersInternalRequestHeaderV2 headers = MessageUtils.getHeadersFromMessage(
                messageInternal.getDnpMessageHeaderInternal(),
                messageInternal.getMpfHeaderInternal().getInputMessageType(),
                moduleContext, "activity-service");

        spiedMpfs3Helper.saveMPFMessageToS3(Json.encode(messageInternal).get(),
                        messageInternal.getDnpMessageHeaderInternal(),
                        messageInternal.getMpfContextInternal().getMessageProcessingId(),
                        messageInternal.getMpfContextInternal().getVersion(), mpfs3Client)
                .flatMap(Single::just)
                // Use the s3ObjectId provided here to retrieve the message by in the retrieve test.
                .doOnSuccess(s -> System.out.println("save succeeded: s3Id: " + s + " - kafkaMessage: " + s))
                .doOnError(e -> System.out.println("error encountered: " + e))
                .subscribe();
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

    private static Single<CopyObjectResponse> getMockSingleCopyObjectResponse() {
        CopyObjectResponse copyObjectResponse = CopyObjectResponse.builder()
                .versionId(VERSION_ID)
                .build();
        return Single.just(copyObjectResponse);
    }

    private static Maybe<byte[]> getMockMaybeBytes() {
        return Maybe.just(messageInternalAsString.getBytes());
    }

    private MessageInternal createMockMessageInternal() {
        MPFContextInternal mpfContextInternal = createMockMPFContextInternal();
        MPFHeaderInternal mpfHeaderInternal = createMockMPFHeaderInternal();
        DNPMessageHeaderInternal dnpMessageHeaderInternal = createMockDNPMessageHeaderInternal();

        MessageInternal messageInternal = new MessageInternal();
        messageInternal.setMpfContextInternal(mpfContextInternal);
        messageInternal.setMpfHeaderInternal(mpfHeaderInternal);
        messageInternal.setDnpMessageHeaderInternal(dnpMessageHeaderInternal);
        messageInternal.setPayload("{\n"
                + "  \"$schema\" : \"http://json-schema.org/draft-04/schema#\",\n"
                + "  \"title\" : \"analytics:browse-analyticsTransactionIdentifierType-response:v1\",\n"
                + "  \"type\" : \"object\",\n"
                + "  \"javaInterfaces\" : [ \"com.tracelink.dnp.api.TLObject\" ],\n"
                + "  \"properties\" : {\n"
                + "    \"result\" : {\n"
                + "      \"title\" : \"Result\",\n"
                + "      \"description\" : \"String result\",\n"
                + "      \"type\" : \"string\"\n"
                + "    }\n"
                + "  },\n"
                + "  \"required\" : [ \"result\" ]\n"
                + "}");
        return messageInternal;
    }

    private MPFContextInternal createMockMPFContextInternal() {
        MPFHistoryInternal mpfHistoryInternal = createMockMPFHistoryInternal();
        MPFStackInternal mpfStackInternal = createMockMPFStackInternal();

        MPFContextInternal mpfContextInternal = new MPFContextInternal();
        mpfContextInternal.setMpfHistoryInternal(mpfHistoryInternal);
        mpfContextInternal.setMpfStackInternal(mpfStackInternal);
        mpfContextInternal.setMessageProcessingId(messageProcessingId);
        return mpfContextInternal;
    }

    private MPFHistoryInternal createMockMPFHistoryInternal() {
        List<MPFHistoryEntryInternal> historyList = createMockMPFHistoryEntryInternalList();
        MPFHistoryInternal mpfHistoryInternal = new MPFHistoryInternal();
        mpfHistoryInternal.setHistory(historyList);
        return mpfHistoryInternal;
    }

    private List<MPFHistoryEntryInternal> createMockMPFHistoryEntryInternalList() {

        List<MPFHistoryEntryInternal> historyList = new ArrayList<>();
        for (int i = 0; i < historySize; i++) {
            MPFHeaderInternal mpfHeaderInternal = createMockMPFHeaderInternal();
            MPFHistoryEntryInternal mpfHistoryEntryInternal = new MPFHistoryEntryInternal();
            mpfHistoryEntryInternal.setMpfHeader(mpfHeaderInternal);
            mpfHistoryEntryInternal.setSequenceNumber(i + 1);
            mpfHistoryEntryInternal.setConsumedTime(1L);
            mpfHistoryEntryInternal.setProcessTime(1L);
            mpfHistoryEntryInternal.setPublishTime(1L);
            historyList.add(mpfHistoryEntryInternal);
        }
        return historyList;
    }

    private MPFStackInternal createMockMPFStackInternal() {
        List<MPFStackEntryInternal> stackInternalList = createMockMPFStackEntryInternalList();
        MPFStackInternal mpfStackInternal = new MPFStackInternal();
        mpfStackInternal.setStack(stackInternalList);
        return mpfStackInternal;
    }

    private List<MPFStackEntryInternal> createMockMPFStackEntryInternalList() {

        List<MPFStackEntryInternal> stackEntryInternalList = new ArrayList<>();
        MPFStackEntryInternal mpfStackEntryInternal = new MPFStackEntryInternal();
        mpfStackEntryInternal.setMessageClass(MPFMessageClass.DECIDER_REQUEST);
        mpfStackEntryInternal.setSequenceNumber(1);
        mpfStackEntryInternal.setInputMessgeType(MESSAGE_TYPE);
        mpfStackEntryInternal.setReturnMessageService(MESSAGE_SERVICE);
        stackEntryInternalList.add(mpfStackEntryInternal);
        for (int i = 1; i < stackSize; i++) {
            mpfStackEntryInternal = new MPFStackEntryInternal();
            mpfStackEntryInternal.setMessageClass(MPFMessageClass.FACT);
            mpfStackEntryInternal.setSequenceNumber(i + 1);
            mpfStackEntryInternal.setInputMessgeType(MESSAGE_TYPE);
            mpfStackEntryInternal.setReturnMessageService(MESSAGE_SERVICE);
            stackEntryInternalList.add(mpfStackEntryInternal);
        }
        return stackEntryInternalList;
    }

    private MPFHeaderInternal createMockMPFHeaderInternal() {
        MPFHeaderInternal mpfHeaderInternal = new MPFHeaderInternal();
        mpfHeaderInternal.setMessageClass(MPFMessageClass.DECIDER_REQUEST);
        mpfHeaderInternal.setInputMessageType(MESSAGE_TYPE);
        mpfHeaderInternal.setMessageKeyId("1");
        mpfHeaderInternal.setDestinationMessageService(MESSAGE_SERVICE);
        mpfHeaderInternal.setPayloadSchemaName(PAYLOAD_SCHEMA_NAME);
        mpfHeaderInternal.setPublishTime(1L);
        mpfHeaderInternal.setNeedSkip(false);
        return mpfHeaderInternal;
    }

    private DNPMessageHeaderInternal createMockDNPMessageHeaderInternal() {
        DNPMessageHeaderInternal dnpMessageHeaderInternal = new DNPMessageHeaderInternal();
        dnpMessageHeaderInternal.setDataSpace(DATASPACE);
        dnpMessageHeaderInternal.setPublishingAppName(APP_NAME);
        dnpMessageHeaderInternal.setLicensePlate(LICENSE_PLATE);
        dnpMessageHeaderInternal.setLocalizationCode(LOCALIZATION_CODE);
        dnpMessageHeaderInternal.setOwnerId(OWNER_ID);
        dnpMessageHeaderInternal.setNetworkNodeId(NETWORK_NODE_ID);
        return dnpMessageHeaderInternal;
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
            + "static/default/mpf-system/" + PARTITION_BY_PUBLISHED_DATE + "20221130/" + PARTITION_BY_OWNER_ID
            + "00000000-0000-0000-0000-000000000000/mpf-test%3Asimple-decider-messag"
            + "eService-PROCESS-4d52b659-70d3-11ed-b11e-f19d83378fdd/data-testPresignedUrl?X-Amz-Security-Token=FwoGZXIvYXdzEHAaDNsTlrLb%"
            + "2Beh7DV9pDCKGAYD%2BG81Iwr9uBU3kzAEePo1mgqRozJf%2FqWGzJxcuc%2BwUw9VlUAiZEovevBUMv4fp%2BV0cfpJ0t9I92yGqi2W"
            + "kJyFxdTRhHL2KQf9EcojEAOKmXjgKyZ3HdjdEbyWGZKYJeiNx32jrO7baGSauWIo%2FeNwMEl6OqsHEoiWkFtxb8zJmfSRV6gV8KObGn"
            + "ZwGMiiVB6QqBu9KRKNziiMhbQaIaolMNdXlu%2B9YbRRrHJ0lsto7L09NvBM2&X-Amz-Algorithm=AWS4-HMAC-SHA256&X-Amz-Dat"
            + "e=20221130T172042Z&X-Amz-SignedHeaders=host&X-Amz-Expires=60&X-Amz-Credential=ASIA4PSPCSVGBNNVPGEE%2F202"
            + "21130%2Fus-east-1%2Fs3%2Faws4_request&X-Amz-Signature=6fd1e05ab99c5035a4b4eae85b1947505a560a7e63a5d3f6f0"
            + "a48b2cfbbc530d";
    private static final String MOCK_MPF_LEGACY_PRESIGNED_URL = "https://devkubvir-devtest03-dnp-static.s3.amazonaws.com/"
            + "static/default/mpf-system/20221130/00000000-0000-0000-0000-000000000000/mpf-test%3Asimple-decider-"
            + "messageService-PROCESS-4d52b659-70d3-11ed-b11e-f19d83378fdd-data-testPresignedUrl?X-Amz-Security-Token"
            + "=FwoGZXIvYXdzEHAaDNsTlrLb%2Beh7DV9pDCKGAYD%2BG81Iwr9uBU3kzAEePo1mgqRozJf%2FqWGzJxcuc%2BwUw9VlUAiZEovevBU"
            + "Mv4fp%2BV0cfpJ0t9I92yGqi2WkJyFxdTRhHL2KQf9EcojEAOKmXjgKyZ3HdjdEbyWGZKYJeiNx32jrO7baGSauWIo%2FeNwMEl6OqsH"
            + "EoiWkFtxb8zJmfSRV6gV8KObGnZwGMiiVB6QqBu9KRKNziiMhbQaIaolMNdXlu%2B9YbRRrHJ0lsto7L09NvBM2&X-Amz-Algorithm="
            + "AWS4-HMAC-SHA256&X-Amz-Date=20221130T172042Z&X-Amz-SignedHeaders=host&X-Amz-Expires=60&X-Amz-Credential="
            + "ASIA4PSPCSVGBNNVPGEE%2F20221130%2Fus-east-1%2Fs3%2Faws4_request&X-Amz-Signature=6fd1e05ab99c5035a4b4eae8"
            + "5b1947505a560a7e63a5d3f6f0a48b2cfbbc530d";
    private static final String MOCK_MPF_PRESIGNED_URL_NESTED = "https://devkubvir-devtest03-dnp-static.s3.us-east-1."
            + "amazonaws.com/static/default/mpf-system/20230427/00000000-0000-0000-0000-000000000000/mpf-test%3Asimple-"
            + "notification-messageType%3Av1-FACT-2a02b22b-e51f-11ed-afab-7be5c442e1f4-data-mpfTestPayloadUrlsList-test"
            + "PresignedUrl%5B1%5D?response-content-disposition=inline&X-Amz-Security-Token=IQoJb3JpZ2luX2VjEEAaCXVzLWV"
            + "hc3QtMSJHMEUCIQDE%2FZGwilgjDaFw0SdsglK4IRDn1d0z%2BCtf%2FWEfauYnrwIgR6SXcxHwQtP9sJHLGgWmeSmKZsPCR%2FvcxbH"
            + "f3Hv1HvIq%2FwIISRACGgw4NTgwODU1NjE2NzYiDERiLfJirrh5qHwrjircAo5uRxdceu9Ddnd4l2u3Ud2RdTnE8wjHHVzUk3FFHaoeR"
            + "GKGD%2BsKfP%2BqSBYm058LyChfqh%2FB9p2kc6CtoLTIW5%2Frx3T7eyEo8j2EwoEeXpv1qHc0cPYjGJiW5vtKfbhCop9NhlAaMTSzk"
            + "%2F4UOOZhMzfAiT0oLV03gYRupK7eX8g3nBFK1YMYVwKrSpsh00UyAkt5zPeG6qcs3t4ZS9YFq9VjrrNBeD8go1NUqF2J8JrprFDTiNN"
            + "niZXx6oQGWBdkWg%2BrEWgP%2Bg5ywvEK1KP39cpXEBY5ZpqlU1wV8t1q8Fr7U59nGHK7rxkRBjGo2BhiUC3FtfnMNncPHJ3DHMHWpfS"
            + "c%2B%2BMwLynbKExuQ0cE1jDFzTEBXDVojDwbwep1PvrlCW9MdJl%2BocaT0IPgMgRAkvC1otKZ3vb11ozbfCr4N8YckbxluCOg3jqMs"
            + "37GfUjVpFP1dscY7Ru2XjOMHTDYt6qiBjqzAovZRkv1WaZQS5tzkjsB04PHbVibTyS3KEoxdu%2BGW%2BJILwxudtCISY4LB8a44ifyT"
            + "LBhAm%2F3Bl46dppZiIzFZk8K6eDDwyQ8WCWyHm7pZt1YcDEL50lcLcXzRrrj8d2hL7V3c5PFeS1wqr8ijQG%2B3pN%2FW5wcAZaAt%2"
            + "Fjt72PfkfZLFYMAKYCtb5I6Tf%2BnPybRPFGFWfnawcKoeS4ZI7LAJ0QP1SzCLOijBvTmyVW7nzReQEgsLLmrz9jTKoNSCkv7CilU9n9"
            + "PUdu8B2B8VquU5HhABlMLpv3V2o324D7tSAubnQzhrrLAy8zGpLqfE3E6%2FusvgYnq2psBFIOrUIx6S7VC7%2BJFHxzSNKX17MLxkb6"
            + "RHMXBdOHy7E%2FSyUazHL4b%2BYi32q7OuS%2FU9Cs6xHb6o5ewg8U%3D&X-Amz-Algorithm=AWS4-HMAC-SHA256&X-Amz-Date=20"
            + "230427T173306Z&X-Amz-SignedHeaders=host&X-Amz-Expires=60&X-Amz-Credential=ASIA4PSPCSVGFKJWGP6J%2F2023042"
            + "7%2Fus-east-1%2Fs3%2Faws4_request&X-Amz-Signature=05fbdecd84a728bd1e3f4962f2a2c45820956d85a0be2811876d4a"
            + "29f89bde70";
    private static final String MOCK_MPF_TRANSFER_PRESIGNED_URL = "https://devkubvir-devtest03-dnp-transfer.s3.us-east-1"
            + ".amazonaws.com/transfer/default/mpf-system/20230331/00000000-0000-0000-0000-000000000000/mpf-test%3Asimple"
            + "-decider-messageService-PROCESS-6b6f4b10-cfd6-11ed-8542-9bd9d3de21ba-data-testPresignedUrl?response-content"
            + "-disposition=inline&X-Amz-Security-Token=IQoJb3JpZ2luX2VjEE8aCXVzLWVhc3QtMSJHMEUCIQDs5p9CkM2cejBkMbR"
            + "eU%2FEPviPv7YwlTt2ACKCzJ0HvawIgf%2FKVq00tRBKylAogY%2BtIS951JTB%2F%2BsD7oZR78I43CEcq%2FwIIRxACGgw4NTg"
            + "wODU1NjE2NzYiDIgse2i%2FXu8%2FmqT7RyrcAuISg5DW5AOtqnvY4e3ZsNWMqE94O1urO6axlxPVJg8m%2Fj%2F7dur%2BwLcuW"
            + "ECiJXgsl5TgA%2FtD7%2FZzco4eT4muLgop2vld8GwQoDguGdGf7l7GsB8WVe60r75%2FGfboaYC%2BI3nSt7pjQj2H5u%2F7DjD"
            + "DRoLjxXCHDrBKei2AJWxCdj5rVwBvYt8I3JiWWg6LPqppYoLWL%2FuApkeFdAud%2FR8NRRqGPedhLjb6RojCIjY90dgHo5wVZnw"
            + "6K0SS%2FBxERU66KAm%2BUURH0Cv5olNi4gdoA1RyzDoHcuOEJ6L3ZQ8AlfAu9qWF4jq56GL%2FihvpuuJcR6prYIsKr3MJpFDnF"
            + "cjjZW3U5caO0RJJlIGWDQI0Zl5%2F5iJID8E85MMtjPPtTFwrJUfSTncZgYZcSyvYL8qFHJlu185xhaUleVsfvYELeNR50LpkFAL"
            + "Unf%2B69jMxzkWDt0jkLpI0%2B3TObFjtFjCApPWhBjqzAo7G0vPlGOAu%2FfZ%2FI8vb2wL9gQQ9aT7t1NAfDLCOtAKlP7RkVoo"
            + "DRhV%2FBzl5eusfybu2xa0NcRSlROJAD9vbe9x1ghWTQQ29SM0JXBv%2BAUUKE9lGJvaNMU9KjqpnsaU6m%2Bdvk0VoB2BZkWfoi"
            + "EPgcgvWPfy%2BSSu2tGM6uLTeYWt%2BydAqfeIoA%2F%2FEURohEuCjGx4hFz2YfKvFdaqN1QXRUOGHbNepl5B2w4PuhuWbclV6C"
            + "PnoePWZ%2FWBDLUbpMrwIo5R5TI%2FOQrfNHG8EheXVWW9L5eNLbwKSGbtNoQkTYmlYXqkdMFTb6N56l%2B2OPa8GugMzi%2Fffu"
            + "0m1Y5nmuDpeiXGMCi2f6ymj2MRK2lCDKeb8fhIs7by0lRDcZ8sZM0Tf8BZGTjvmu%2BJ%2BFq0UWipSCnSsEaE%3D&X-Amz-"
            + "Algorithm=AWS4-HMAC-SHA256&X-Amz-Date=20230417T140923Z&X-Amz-SignedHeaders=host&X-Amz-Expires=60&X-"
            + "Amz-Credential=ASIA4PSPCSVGBAJRQKST%2F20230417%2Fus-east-1%2Fs3%2Faws4_request&X-Amz-Signature=9533"
            + "8674693a80dcd52fabb74962f7b7e9067caf4a08c473b10e75deef28c86b";
    private static final String MOCK_NON_MPF_PRESIGNED_URL = "https://devkubvir-devtest03-dnp-static.s3.amazonaws.com/"
            + "static/default/mpf-test/20221130/00000000-0000-0000-0000-000000000000/mpf-test%3Asimple-decider-"
            + "messageService-PROCESS-4d52b659-70d3-11ed-b11e-f19d83378fdd-data-testPresignedUrl?X-Amz-Security-Token"
            + "=FwoGZXIvYXdzEHAaDNsTlrLb%2Beh7DV9pDCKGAYD%2BG81Iwr9uBU3kzAEePo1mgqRozJf%2FqWGzJxcuc%2BwUw9VlUAiZEovevBU"
            + "Mv4fp%2BV0cfpJ0t9I92yGqi2WkJyFxdTRhHL2KQf9EcojEAOKmXjgKyZ3HdjdEbyWGZKYJeiNx32jrO7baGSauWIo%2FeNwMEl6OqsH"
            + "EoiWkFtxb8zJmfSRV6gV8KObGnZwGMiiVB6QqBu9KRKNziiMhbQaIaolMNdXlu%2B9YbRRrHJ0lsto7L09NvBM2&X-Amz-Algorithm="
            + "AWS4-HMAC-SHA256&X-Amz-Date=20221130T172042Z&X-Amz-SignedHeaders=host&X-Amz-Expires=60&X-Amz-Credential="
            + "ASIA4PSPCSVGBNNVPGEE%2F20221130%2Fus-east-1%2Fs3%2Faws4_request&X-Amz-Signature=6fd1e05ab99c5035a4b4eae8"
            + "5b1947505a560a7e63a5d3f6f0a48b2cfbbc530d";
    private static final String MOCK_NON_MPF_TRANSFER_PRESIGNED_URL = "https://devkubvir-devtest03-dnp-transfer.s3.amazonaws.com/"
            + "transfer/default/mpf-test/20221130/00000000-0000-0000-0000-000000000000/mpf-test%3Asimple-decider-"
            + "messageService-PROCESS-4d52b659-70d3-11ed-b11e-f19d83378fdd-data-testPresignedUrl?X-Amz-Security-Token"
            + "=FwoGZXIvYXdzEHAaDNsTlrLb%2Beh7DV9pDCKGAYD%2BG81Iwr9uBU3kzAEePo1mgqRozJf%2FqWGzJxcuc%2BwUw9VlUAiZEovevBU"
            + "Mv4fp%2BV0cfpJ0t9I92yGqi2WkJyFxdTRhHL2KQf9EcojEAOKmXjgKyZ3HdjdEbyWGZKYJeiNx32jrO7baGSauWIo%2FeNwMEl6OqsH"
            + "EoiWkFtxb8zJmfSRV6gV8KObGnZwGMiiVB6QqBu9KRKNziiMhbQaIaolMNdXlu%2B9YbRRrHJ0lsto7L09NvBM2&X-Amz-Algorithm="
            + "AWS4-HMAC-SHA256&X-Amz-Date=20221130T172042Z&X-Amz-SignedHeaders=host&X-Amz-Expires=60&X-Amz-Credential="
            + "ASIA4PSPCSVGBNNVPGEE%2F20221130%2Fus-east-1%2Fs3%2Faws4_request&X-Amz-Signature=6fd1e05ab99c5035a4b4eae8"
            + "5b1947505a560a7e63a5d3f6f0a48b2cfbbc530d";

    private static final String MOCK_MPF_PRESIGNED_URL_URI = "static/default/mpf-system/" + PARTITION_BY_PUBLISHED_DATE
            + "20221130/" + PARTITION_BY_OWNER_ID + "00000000-0000-0000-0000-000000000000/mpf-test:simple-decider-"
            + "messageService-PROCESS-4d52b659-70d3-11ed-b11e-f19d83378fdd/data-testPresignedUrl";
    private static final String MOCK_MPF_LEGACY_PRESIGNED_URL_URI = "static/default/mpf-system/20221130/00000000-0000-0000-"
            + "0000-000000000000/mpf-test:simple-decider-messageService-PROCESS-4d52b659-70d3-11ed-b11e-f19d83378fdd-"
            + "data-testPresignedUrl";
    private static final String MOCK_MPF_PRESIGNED_URL_NESTED_URI = "static/default/mpf-system/20230427/00000000-0000-"
            + "0000-0000-000000000000/mpf-test:simple-notification-messageType:v1-FACT-2a02b22b-e51f-11ed-afab-"
            + "7be5c442e1f4-data-mpfTestPayloadUrlsList-testPresignedUrl[1]";
    private static final String MOCK_MPF_PRESIGNED_URL_WV_S3_URI = PARTITION_BY_PUBLISHED_DATE + "20221130/"
            + PARTITION_BY_OWNER_ID + "00000000-0000-0000-0000-000000000000/mpf-test:simple-decider-messageService-"
            + "PROCESS-4d52b659-70d3-11ed-b11e-f19d83378fdd/data-testPresignedUrl";
    private static final String MOCK_MPF_TRANSFER_PRESIGNED_URL_URI = "transfer/default/mpf-system/20230331/00000000-0000-0000-"
            + "0000-000000000000/mpf-test%3Asimple-decider-messageService-PROCESS-6b6f4b10-cfd6-11ed-8542-9bd9d3de21ba-"
            + "data-testPresignedUrl";
}

