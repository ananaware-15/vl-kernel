/*
 * Copyright (C) 2024. TraceLink Inc.
 * All rights reserved.
 * www.tracelink.com
 */

package com.tracelink.dnp.sdk.mpf.utils;

import com.fasterxml.jackson.core.type.TypeReference;
import com.tracelink.dnp.adminutils.mpf.message.Message;
import com.tracelink.dnp.adminutils.mpf.message.MessageStackEntry;
import com.tracelink.dnp.adminutils.workflow.TransactionProcessStatus;
import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.api.context.messages.MPFMessageClass;
import com.tracelink.dnp.api.context.transport.rx.EventClientRx;
import com.tracelink.dnp.api.context.transport.rx.TransportClientRx;
import com.tracelink.dnp.api.context.worldview.tldb.S3TypeEnum;
import com.tracelink.dnp.api.exceptions.BadRequestException;
import com.tracelink.dnp.api.exceptions.MPFBadRequestException;
import com.tracelink.dnp.api.exceptions.ServiceTemporaryUnavailableException;
import com.tracelink.dnp.api.messages.v2.payload.MPFS3TagFile;
import com.tracelink.dnp.pojos.applicationmanager.fetchmessagetypesresponsev5.ActionFetchMessageTypeMessageTypeTypeDef;
import com.tracelink.dnp.pojos.environmentmanager.mpferrorpayloadv2.EnvironmentManagerMpfErrorPayloadV2;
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
import com.tracelink.dnp.sdk.mpf.message.v2.MessageKeyUtils;
import com.tracelink.dnp.sdk.mpf.utils.pojos.PresignedUrlTestClass;
import com.tracelink.dnp.sdk.utils.GlobalConstants;
import com.tracelink.dnp.testutils.UnitTestUtils;
import com.tracelink.dnp.utils.parser.Json;
import io.micrometer.core.instrument.Timer;
import io.reactivex.Completable;
import io.reactivex.Maybe;
import io.reactivex.Single;
import io.reactivex.exceptions.CompositeException;
import io.vertx.core.json.JsonObject;
import io.vertx.reactivex.core.Vertx;
import org.junit.AfterClass;
import org.junit.Before;
import org.junit.BeforeClass;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.junit.runners.BlockJUnit4ClassRunner;
import org.mockito.ArgumentCaptor;
import org.mockito.ArgumentMatchers;
import org.powermock.api.mockito.PowerMockito;
import org.powermock.core.classloader.annotations.PowerMockIgnore;
import org.powermock.core.classloader.annotations.PrepareForTest;
import org.powermock.modules.junit4.PowerMockRunner;
import org.powermock.modules.junit4.PowerMockRunnerDelegate;
import org.powermock.reflect.Whitebox;
import software.amazon.awssdk.core.ResponseBytes;
import software.amazon.awssdk.services.s3.model.CopyObjectResponse;
import software.amazon.awssdk.services.s3.model.GetObjectAttributesResponse;
import software.amazon.awssdk.services.s3.model.GetObjectResponse;
import software.amazon.awssdk.services.s3.model.GetObjectTaggingResponse;
import software.amazon.awssdk.services.s3.model.PutObjectResponse;
import software.amazon.awssdk.services.s3.model.PutObjectTaggingResponse;
import software.amazon.awssdk.services.s3.model.S3Exception;
import software.amazon.awssdk.services.s3.model.Tag;
import software.amazon.awssdk.services.s3.model.Tagging;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.regex.Pattern;
import java.util.stream.Collectors;

import static com.tracelink.dnp.sdk.context.worldview.BaseS3Client.PARTITION_BY_OWNER_ID;
import static com.tracelink.dnp.sdk.mpf.utils.MPFBaseUtil.CURRENT_AWS_REGION;
import static com.tracelink.dnp.sdk.mpf.utils.MPFBaseUtil.CURRENT_TL_REGION;
import static com.tracelink.dnp.sdk.mpf.utils.MPFBaseUtil.OTHER_REGION;
import static com.tracelink.dnp.sdk.mpf.utils.MPFBaseUtil.OWNER_ID_2;
import static com.tracelink.dnp.sdk.mpf.utils.MPFBaseUtil.TWR_TEST_JSON;
import static com.tracelink.dnp.sdk.mpf.utils.MPFBaseUtil.VERSION_ID;
import static com.tracelink.dnp.sdk.mpf.utils.MPFBaseUtil.createMockActivityMessage;
import static com.tracelink.dnp.sdk.mpf.utils.MPFBaseUtil.createMockDeciderResponseMessage;
import static com.tracelink.dnp.sdk.mpf.utils.MPFBaseUtil.createMockGetObjectResponse;
import static com.tracelink.dnp.sdk.mpf.utils.MPFBaseUtil.getTransactionObjectId;
import static com.tracelink.dnp.sdk.mpf.utils.MPFBaseUtil.getTransactionWorkflowObject;
import static com.tracelink.dnp.sdk.mpf.utils.MPFS3Client.PARTITION_BY_DATASPACE;
import static com.tracelink.dnp.sdk.mpf.utils.MetricUtils.MULTIREGION_S3_STATIC_COPY_TIMER;
import static com.tracelink.dnp.sdk.mpf.utils.MetricUtils.MULTIREGION_S3_TRANSFER_COPY_TIMER;
import static com.tracelink.dnp.sdk.mpf.utils.MetricUtils.S3_GENERATEPRESIGNEDURL_TIMER;
import static com.tracelink.dnp.sdk.mpf.utils.MetricUtils.S3_PAYLOAD_COPY_TIMER;
import static com.tracelink.dnp.sdk.mpf.utils.MetricUtils.S3_READ_REQUEST_LATENCY_TIMER;
import static com.tracelink.dnp.sdk.mpf.utils.MetricUtils.S3_WRITE_REQUEST_LATENCY_TIMER;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.ArgumentMatchers.isNull;
import static org.mockito.Mockito.doReturn;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.spy;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;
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
    private static final String MOCK_MANIFEST_ID = "ammanfiestId";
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
    private static MPFS3Helper mpfs3Helper;
    private static MPFS3Helper spiedMpfs3Helper;
    private static Vertx vertx;
    private Map<String, Long> timerCounts = new HashMap<>();
    private DefaultMetricRegistry defaultMetricRegistry;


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
        contextLogger = UnitTestUtils.createUnitTestLogger(MPFS3HelperTest.class);
        vertx = mock(Vertx.class);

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
        when(mpfs3Client.getTransactionWorkflowObject(anyString(), anyString(), anyString(), anyString()))
                .thenReturn(Single.just(ResponseBytes.fromByteArray(GetObjectResponse.builder().build(), TWR_TEST_JSON.getBytes())));
        when(mpfs3Client.putObjectAsBytes(anyString(), any(), any(S3TypeEnum.class))).thenReturn(getMockSinglePutObjectResponse());
        when(mpfs3Client.putObjectAsBytes(anyString(), any(), any(S3TypeEnum.class), any())).thenReturn(getMockSinglePutObjectResponse());
        when(mpfs3Client.copyPresignedUrl(anyString(), anyString(), anyString())).thenReturn(Single.just(1L));
        when(mpfs3Client.generatePresignedUrl(anyString(), any(ContextLogger.class))).thenReturn(Single.just(MOCK_PRESIGNED_URL));
        when(mpfs3Client.generatePresignedUrlTransfer(anyString(), any(ContextLogger.class))).thenReturn(Single.just(MOCK_PRESIGNED_URL));
        when(mpfs3Client.readV2MessageFromS3(anyString(), anyString(), any()))
                .thenReturn(Single.just(ResponseBytes.fromByteArray(GetObjectResponse.builder().build(), getMockMaybeBytes().blockingGet())));
        when(mpfs3Client.getObjectAttributes(anyString(), eq(S3TypeEnum.STATIC))).thenReturn(getMockSingleGetObjectAttributesResponse());
        whenNew(MPFS3Client.class).withAnyArguments().thenReturn(mpfs3Client);
        mpfs3Helper = new MPFS3Helper(contextLogger, moduleContext);
        when(mpfs3Client.copyObjectFromUri(eq(S3TypeEnum.STATIC), anyString(), eq(S3TypeEnum.TRANSFER), anyString(), any()))
                .thenReturn(getMockSingleCopyObjectResponse());
        when(mpfs3Client.copyObjectFromUriAndGetContentLength(eq(S3TypeEnum.STATIC), anyString(), eq(S3TypeEnum.TRANSFER), anyString()))
                .thenReturn(Single.just(1L));
        Whitebox.setInternalState(mpfs3Client, "transferBucketName", TRANSFER_BUCKET_NAME);
        spiedMpfs3Helper = spy(mpfs3Helper);
        defaultMetricRegistry = DefaultMetricRegistry.instance(moduleContext);
        Timer s3ReadRequestTimer = MetricTestUtils.setupTimer(defaultMetricRegistry, mpfs3Helper.getClass().getName(), S3_READ_REQUEST_LATENCY_TIMER);
        Timer s3WriteMetricTimer = MetricTestUtils.setupTimer(defaultMetricRegistry, mpfs3Helper.getClass().getName(), S3_WRITE_REQUEST_LATENCY_TIMER);
        Timer s3CopyPayloadTimer = MetricTestUtils.setupTimer(defaultMetricRegistry, mpfs3Helper.getClass().getName(), S3_PAYLOAD_COPY_TIMER);
        Timer s3GeneratePresignedUrlTimer = MetricTestUtils.setupTimer(defaultMetricRegistry, mpfs3Helper.getClass().getName(), S3_GENERATEPRESIGNEDURL_TIMER);
        Timer multiRegionStaticCopyTimer = MetricTestUtils.setupTimer(defaultMetricRegistry, mpfs3Helper.getClass().getName(), MULTIREGION_S3_STATIC_COPY_TIMER);
        Timer multiRegionTransferCopyTimer = MetricTestUtils.setupTimer(defaultMetricRegistry, mpfs3Helper.getClass().getName(), MULTIREGION_S3_TRANSFER_COPY_TIMER);
        timerCounts.put(S3_READ_REQUEST_LATENCY_TIMER, s3ReadRequestTimer.count());
        timerCounts.put(S3_WRITE_REQUEST_LATENCY_TIMER, s3WriteMetricTimer.count());
        timerCounts.put(S3_PAYLOAD_COPY_TIMER, s3CopyPayloadTimer.count());
        timerCounts.put(S3_GENERATEPRESIGNEDURL_TIMER, s3GeneratePresignedUrlTimer.count());
        timerCounts.put(MULTIREGION_S3_STATIC_COPY_TIMER, multiRegionStaticCopyTimer.count());
        timerCounts.put(MULTIREGION_S3_TRANSFER_COPY_TIMER, multiRegionTransferCopyTimer.count());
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
                .getAndDecodeS3File(parentEntry, true, contextLogger)
                .doOnSuccess(s -> System.out.println("retrieve succeeded: message: " + Json.encode(s).get()))
                .doOnError(e -> System.out.println("error encountered: " + e))
                .test()
                .assertNoErrors()
                .assertValue(mi -> message.getMessageProcessingId().equals(mi.getMessageProcessingId()));
        verify(spiedMpfs3Helper, times(1)).getMPFMessageFromS3(anyString(), any(ContextLogger.class));
        verify(mpfs3Client, times(1)).readV2MessageFromS3(eq(MessageKeyUtils.determineS3MessageKey(parentEntry)), isNull(), any(ContextLogger.class));
    }

    @Test
    public void testRetrieveAndDecodeMessageFromS3LegacyFormatUseNewS3PrefixFalse() {
        when(mpfConfigRetriever.useNewS3Prefix()).thenReturn(false);
        Message requestMessage = MPFBaseUtil.createMockActivityMessage(contextLogger);
        MessageStackEntry parentEntry = MessageUtils.getLatestMessageStackEntry(requestMessage);
        Message message = MPFBaseUtil.createMockParentDeciderMessage(contextLogger, requestMessage, false);
        when(mpfs3Client.readV2MessageFromS3(eq(MessageKeyUtils.determineS3MessageKey(parentEntry)), isNull(), any(ContextLogger.class)))
                .thenReturn(Single.just(ResponseBytes.fromByteArray(GetObjectResponse.builder().build(),
                        Json.encode(message).get().getBytes())));

        spiedMpfs3Helper
                .getAndDecodeS3File(parentEntry, true, contextLogger)
                .doOnSuccess(s -> System.out.println("retrieve succeeded: message: " + Json.encode(s).get()))
                .doOnError(e -> System.out.println("error encountered: " + e))
                .test()
                .assertNoErrors()
                .assertValue(mi -> message.getMessageProcessingId().equals(mi.getMessageProcessingId()));
        verify(spiedMpfs3Helper, times(1)).getMPFMessageFromS3(any(MessageStackEntry.class),
                any(ContextLogger.class));
        verify(mpfs3Client, times(1)).readV2MessageFromS3(eq(MessageKeyUtils.determineS3MessageKey(parentEntry)), isNull(), any(ContextLogger.class));
        verify(mpfs3Client, times(1)).readV2MessageFromS3(eq(MessageKeyUtils.determineS3MessageKey(parentEntry)), isNull(), any(ContextLogger.class));
    }

    @Test
    public void testRetrieveAndDecodeVersionedMessageFromS3() {
        Message requestMessage = MPFBaseUtil.createMockActivityMessage(contextLogger);
        MessageStackEntry parentEntry = MessageUtils.getLatestMessageStackEntry(requestMessage);
        Message message = MPFBaseUtil.createMockParentDeciderMessage(contextLogger, requestMessage, false);
        when(mpfs3Client.readV2MessageFromS3(anyString(), eq(VERSION_ID), any(ContextLogger.class)))
                .thenReturn(Single.just(ResponseBytes.fromByteArray(GetObjectResponse.builder().build(),
                        Json.encode(message).get().getBytes())));

        spiedMpfs3Helper.getAndDecodeS3File(parentEntry, false, contextLogger)
                .doOnSuccess(s -> System.out.println("retrieve succeeded: message: " + Json.encode(s).get()))
                .doOnError(e -> System.out.println("error encountered: " + e))
                .test()
                .assertNoErrors()
                .assertValue(mi -> message.getMessageProcessingId().equals(mi.getMessageProcessingId()));
        verify(mpfs3Client, times(1)).readV2MessageFromS3(eq(
                MPFS3Helper.generateStaticS3KeyForV2Message(parentEntry.getMessageProcessingId(), parentEntry.getOwnerId(),
                        parentEntry.getMessageProcessingStartedTime(), parentEntry.getDataspace())),
                eq(parentEntry.getS3VersionId()), any(ContextLogger.class));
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
                .getAndDecodeS3File(MessageUtils.getLatestMessageStackEntry(requestMessage), true, contextLogger)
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
        message.setS3VersionId(null);
        String messageAsStringWithAdditionalFields =
                MPFBaseUtil.createMockV2MessageJsonStringWithAdditionalFields(message);
        when(mpfs3Client.readV2MessageFromS3(anyString(), isNull(), any(ContextLogger.class)))
                .thenReturn(Single.just(ResponseBytes.fromByteArray(GetObjectResponse.builder().build(),
                        messageAsStringWithAdditionalFields.getBytes())));
        spiedMpfs3Helper
                .getAndDecodeS3File(MessageKeyUtils.determineS3MessageKey(message), contextLogger)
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
        Map<String, Object> payload = Json.IMPL.decodeValueRelaxed(Json.encode(originalPayload).get(),
                GenericTLObject.class).get();
        List<String> presignedUrls = MPFBaseUtil.getPresignedUrlTestClassFieldNames();

        spiedMpfs3Helper
                .copyPresignedUrlsToMPFS3Location(presignedUrls, payload, message.getPayloadSchemaName(),
                        message, contextLogger)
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

        verify(mpfs3Client, times(37)).copyPresignedUrl(anyString(), anyString(), anyString());
        assertTrue(calculateCount(MULTIREGION_S3_STATIC_COPY_TIMER) == 0);
    }

    @Test
    public void testCopyPresignedUrlsToMPFS3LocationDelayError() {
        AtomicBoolean didS3OpFinish = new AtomicBoolean(false);
        when(mpfs3Client.copyPresignedUrl(anyString(), anyString(), anyString()))
                .thenReturn(Completable.complete()
                        .delay(1, TimeUnit.SECONDS)
                        .andThen(Single.defer(() -> Single.just(1L)))
                        .doOnSuccess(ign -> didS3OpFinish.set(true)))
                .thenReturn(Single.error(new BadRequestException("Got back status 404")));
        PresignedUrlTestClass originalPayload = MPFBaseUtil.createMockTlObjectWithPresignedUrls(MOCK_NON_MPF_PRESIGNED_URL);
        Message message = MPFBaseUtil.createMockDeciderMessage(contextLogger, originalPayload)
                .withPayloadSchemaName(PAYLOAD_SCHEMA_NAME + ".json");
        Map<String, Object> payload = Json.IMPL.decodeValueRelaxed(Json.encode(originalPayload).get(),
                GenericTLObject.class).get();
        List<String> presignedUrls = MPFBaseUtil.getPresignedUrlTestClassFieldNames();

        spiedMpfs3Helper
                .copyPresignedUrlsToMPFS3Location(presignedUrls, payload, message.getPayloadSchemaName(),
                        message, contextLogger)
                .test()
                .awaitCount(1)
                .assertError(CompositeException.class);
        assertTrue(didS3OpFinish.get());
        verify(mpfs3Client, times(37)).copyPresignedUrl(anyString(), anyString(), anyString());
        assertTrue(calculateCount(MULTIREGION_S3_STATIC_COPY_TIMER) == 0);
        assertTrue(calculateCount(MULTIREGION_S3_TRANSFER_COPY_TIMER) == 0);
        assertTrue(calculateCount(S3_PAYLOAD_COPY_TIMER) > 0);
    }

    @Test
    public void testCopyPresignedUrlsToMPFS3LocationTransfer() {
        PresignedUrlTestClass originalPayload = MPFBaseUtil.createMockTlObjectWithPresignedUrls(MOCK_MPF_PRESIGNED_URL_URI);
        Message message = MPFBaseUtil.createMockDeciderMessage(contextLogger, originalPayload)
                .withPayloadSchemaName(PAYLOAD_SCHEMA_NAME + ".json")
                .withDestinationTLRegion(OTHER_REGION);
        Map<String, Object> payload = Json.IMPL.decodeValueRelaxed(Json.encode(originalPayload).get(),
                GenericTLObject.class).get();
        List<String> presignedUrls = MPFBaseUtil.getPresignedUrlTestClassFieldNames();
        when(mpfs3Client.doesObjectExistInTransfer(anyString(), any(ContextLogger.class))).thenReturn(Single.just(false));

        spiedMpfs3Helper
                .copyPresignedUrlsToMPFS3Location(presignedUrls, payload, message.getPayloadSchemaName(), message, contextLogger)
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

        verify(mpfs3Client, times(37)).copyObjectFromUriAndGetContentLength(any(S3TypeEnum.class), anyString(),
                any(S3TypeEnum.class), anyString());
        assertTrue(calculateCount(MULTIREGION_S3_STATIC_COPY_TIMER) == 0);
        assertTrue(calculateCount(MULTIREGION_S3_TRANSFER_COPY_TIMER) > 0);
    }

    @Test
    public void testCopyPresignedUrlsToMPFS3TransferLocation() {
        PresignedUrlTestClass originalPayload = MPFBaseUtil.createMockTlObjectWithPresignedUrls(MOCK_NON_MPF_TRANSFER_PRESIGNED_URL);
        Message message = MPFBaseUtil.createMockDeciderMessage(contextLogger, originalPayload)
                .withPayloadSchemaName(PAYLOAD_SCHEMA_NAME + ".json");
        message.setDestinationTLRegion("other-region");
        Map<String, Object> payload = Json.IMPL.decodeValueRelaxed(Json.encode(originalPayload).get(),
                GenericTLObject.class).get();
        List<String> presignedUrls = MPFBaseUtil.getPresignedUrlTestClassFieldNames();

        spiedMpfs3Helper
                .copyPresignedUrlsToMPFS3Location(presignedUrls, payload, message.getPayloadSchemaName(),
                        message,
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
        verify(mpfs3Client, times(37)).copyPresignedUrl(anyString(), anyString(), anyString());
        assertTrue(calculateCount(MULTIREGION_S3_STATIC_COPY_TIMER) > 0);
        assertTrue(calculateCount(MULTIREGION_S3_TRANSFER_COPY_TIMER) > 0);
    }

    @Test
    public void testCopyPresignedUrlsToMPFS3Location_response() {
        PresignedUrlTestClass originalPayload = MPFBaseUtil.createMockTlObjectWithPresignedUrls(MOCK_NON_MPF_PRESIGNED_URL);
        Message message = MPFBaseUtil.createMockDeciderMessage(contextLogger, originalPayload)
                .withPayloadSchemaName(PAYLOAD_SCHEMA_NAME + ".json").withMessageClass(
                        MPFMessageClass.DECIDER_RESPONSE);
        Map<String, Object> payload = Json.IMPL.decodeValueRelaxed(Json.encode(originalPayload).get(),
                GenericTLObject.class).get();
        List<String> presignedUrls = MPFBaseUtil.getPresignedUrlTestClassFieldNames();
        message.withMessageClass(ActionFetchMessageTypeMessageTypeTypeDef.MessageClass.DECIDER_RESPONSE);
        spiedMpfs3Helper
                .copyPresignedUrlsToMPFS3Location(presignedUrls, payload, message.getPayloadSchemaName(),
                        message, contextLogger)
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
        assertTrue(calculateCount(MULTIREGION_S3_STATIC_COPY_TIMER) == 0);
    }

    @Test
    public void testCopyPresignedUrlsToMPFS3TransferLocation_responseDifferentOwner() {
        PresignedUrlTestClass originalPayload = MPFBaseUtil.createMockTlObjectWithPresignedUrls(MOCK_NON_MPF_PRESIGNED_URL);
        Message message = MPFBaseUtil.createMockDeciderMessage(contextLogger, originalPayload)
                .withPayloadSchemaName(PAYLOAD_SCHEMA_NAME + ".json");
        MessageKeyUtils.populateS3MessageKeyForSelf(message);
        message.setDestinationTLRegion(OTHER_REGION);
        message.getContext().setPublishingOwnerId(OWNER_ID_2);
        Map<String, Object> payload = Json.convertValue(originalPayload,
                new TypeReference<Map<String, Object>>() {}).get();
        List<String> presignedUrls = MPFBaseUtil.getPresignedUrlTestClassFieldNames();
        message.withMessageClass(ActionFetchMessageTypeMessageTypeTypeDef.MessageClass.DECIDER_RESPONSE);
        spiedMpfs3Helper
                .copyPresignedUrlsToMPFS3Location(presignedUrls, payload, message.getPayloadSchemaName(),
                        message, contextLogger)
                .test()
                .awaitCount(1)
                .assertNoErrors();
        verify(mpfs3Client, times(37)).copyPresignedUrl(anyString(), anyString(), anyString());
        assertTrue(calculateCount(MULTIREGION_S3_STATIC_COPY_TIMER) > 0);
        assertTrue(calculateCount(MULTIREGION_S3_TRANSFER_COPY_TIMER) > 0);
    }

    @Test
    public void testReuseMPFS3PresignedUrls() {
        PresignedUrlTestClass originalPayload = MPFBaseUtil.createMockTlObjectWithPresignedUrls(MOCK_MPF_PRESIGNED_URL);
        Message message = MPFBaseUtil.createMockDeciderMessage(contextLogger, originalPayload, "mpf-test:simple-decider-"
                + "messageService-PROCESS-4d52b659-70d3-11ed-b11e-f19d83378fdd")
                .withPayloadSchemaName(PAYLOAD_SCHEMA_NAME + ".json");
        Map<String, Object> payload = Json.IMPL.decodeValueRelaxed(Json.encode(originalPayload).get(),
                GenericTLObject.class).get();
        List<String> presignedUrls = MPFBaseUtil.getPresignedUrlTestClassFieldNames();

        spiedMpfs3Helper
                .copyPresignedUrlsToMPFS3Location(presignedUrls, payload, message.getPayloadSchemaName(),
                        message, contextLogger)
                .doOnComplete(() -> {
                    String updatedPayloadString = Json.encode(payload).get();
                    assertEquals(Json.decodeValue(updatedPayloadString,
                            PresignedUrlTestClass.class).get(),
                            MPFBaseUtil.createMockTlObjectWithPresignedUrls(MOCK_MPF_PRESIGNED_URL_URI));
                })
                .test()
                .assertNoErrors();
        assertTrue(calculateCount(MULTIREGION_S3_STATIC_COPY_TIMER) == 0);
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
                        message, contextLogger)
                .doOnComplete(() -> {
                    String updatedPayloadString = Json.encode(payload).get();
                    assertEquals(Json.decodeValue(updatedPayloadString,
                                    PresignedUrlTestClass.class).get(),
                            MPFBaseUtil.createMockTlObjectWithPresignedUrls(MOCK_MPF_LEGACY_PRESIGNED_URL_URI));
                })
                .test()
                .assertNoErrors();
        assertTrue(calculateCount(MULTIREGION_S3_STATIC_COPY_TIMER) == 0);
    }

    @Test
    public void testReuseMPFS3PresignedUrls_nestedField() {
        PresignedUrlTestClass originalPayload =
                MPFBaseUtil.createMockTlObjectWithPresignedUrls(MOCK_MPF_PRESIGNED_URL_NESTED);
        Message message = MPFBaseUtil.createMockDeciderMessage(contextLogger, originalPayload, "mpf-test:simple-decider-"
                        + "messageService-PROCESS-4d52b659-70d3-11ed-b11e-f19d83378fdd")
                .withPayloadSchemaName(PAYLOAD_SCHEMA_NAME + ".json");
        Map<String, Object> payload = Json.IMPL.decodeValueRelaxed(Json.encode(originalPayload).get(),
                GenericTLObject.class).get();
        List<String> presignedUrls = MPFBaseUtil.getPresignedUrlTestClassFieldNames();

        spiedMpfs3Helper
                .copyPresignedUrlsToMPFS3Location(presignedUrls, payload, message.getPayloadSchemaName(),
                        message, contextLogger)
                .doOnComplete(() -> {
                    String updatedPayloadString = Json.encode(payload).get();
                    assertEquals(Json.decodeValue(updatedPayloadString,
                                    PresignedUrlTestClass.class).get(),
                            MPFBaseUtil.createMockTlObjectWithPresignedUrls(MOCK_MPF_PRESIGNED_URL_NESTED_URI));
                })
                .test()
                .assertNoErrors();
        assertTrue(calculateCount(MULTIREGION_S3_STATIC_COPY_TIMER) == 0);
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
                        message, contextLogger)
                .doOnComplete(() -> {
                    String updatedPayloadString = Json.encode(payload).get();
                    assertEquals(Json.decodeValue(updatedPayloadString,
                                    PresignedUrlTestClass.class).get(),
                            MPFBaseUtil.createMockTlObjectWithPresignedUrls(MOCK_MPF_PRESIGNED_URL_NESTED_URI));
                    // 37 presignedUrls * 5L each = 65L;
                    assertTrue(message.getTotalMessageSize() == 185L);
                    assertTrue(Json.decodeValue(Json.encode(payload).get(),
                                    PresignedUrlTestClass.class).get()
                            .equals(MPFBaseUtil.createMockTlObjectWithPresignedUrls(MOCK_MPF_PRESIGNED_URL_NESTED_URI)));
                })
                .test()
                .assertNoErrors();
        assertTrue(calculateCount(MULTIREGION_S3_STATIC_COPY_TIMER) == 0);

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
        doReturn(true).when(spiedMpfs3Helper).isMPFS3Location(MOCK_MPF_PRESIGNED_URL_URI);
        when(mpfs3Client.doesObjectExistInTransfer(anyString(), any(ContextLogger.class))).thenReturn(Single.just(false));

        spiedMpfs3Helper
                .copyPresignedUrlsToMPFS3Location(presignedUrls, payload, message.getPayloadSchemaName(),
                        message, contextLogger)
                .doOnComplete(() -> {
                    String updatedPayloadString = Json.encode(payload).get();
                    PresignedUrlTestClass updatedPayload = Json.decodeValue(updatedPayloadString,
                            PresignedUrlTestClass.class).get();
                    compareUris(updatedPayloadString, false, message.getS3MessageKey(), message.getMessageProcessingId());
                    assertTrue(checkPresignedUrlFieldsForUpdatedPayload(originalPayload, updatedPayload,
                            message.getS3MessageKey(), false, message.getMessageProcessingId()));
                    // 37 presignedUrls * 1L each = 37L;
                    assertTrue(message.getTotalMessageSize() == 37L);
                })
                .test()
                .assertNoErrors();
        verify(mpfs3Client, never()).copyPresignedUrl(anyString(), anyString(), anyString());
        verify(mpfs3Client, times(37)).copyObjectFromUriAndGetContentLength(eq(S3TypeEnum.STATIC),
                anyString(), eq(S3TypeEnum.TRANSFER), anyString());
        assertTrue(calculateCount(MULTIREGION_S3_STATIC_COPY_TIMER) == 0);
        assertTrue(calculateCount(MULTIREGION_S3_TRANSFER_COPY_TIMER) > 0);
    }

    /**
     * Verify that when the NewS3Prefix feature flag is enabled, the copying of pre-signed URLs works as expected
     * with the Worldview S3 client.
     */
    @Test
    public void testPartialReuseMPFS3PresignedUrls() {
        PresignedUrlTestClass originalPayload = MPFBaseUtil.createMockTlObjectWithPresignedUrls(MOCK_MPF_LEGACY_PRESIGNED_URL_URI);
        Message message = MPFBaseUtil.createMockDeciderMessage(contextLogger, originalPayload)
                .withPayloadSchemaName(PAYLOAD_SCHEMA_NAME + ".json");
        GenericTLObject genericPayload = Json.IMPL.decodeValueRelaxed(Json.encode(originalPayload).get(),
                GenericTLObject.class).get();
        List<String> presignedUrls = MPFBaseUtil.getPresignedUrlTestClassFieldNames();
  //      when(mpfs3Client.doesObjectExistInTransfer(anyString(), any(ContextLogger.class))).thenReturn(Single.just(false));
        doReturn(false, true).when(spiedMpfs3Helper).isLegacyStaticMpfS3Location(MOCK_MPF_LEGACY_PRESIGNED_URL_URI);
        doReturn(true).when(spiedMpfs3Helper).isMPFS3Location(MOCK_MPF_LEGACY_PRESIGNED_URL_URI);
        doReturn(true, false).when(spiedMpfs3Helper).isUrl(MOCK_MPF_LEGACY_PRESIGNED_URL_URI);
        spiedMpfs3Helper
                .copyPresignedUrlsToMPFS3Location(presignedUrls, genericPayload, message.getPayloadSchemaName(),
                        message, contextLogger)
                .doOnComplete(() -> {
                    // partial reuse. 36 presignedUrls * 5 = 180L + 1L from the 1 copy being done.
                    assertTrue(message.getTotalMessageSize() == 181L);
                    PresignedUrlTestClass val1 = Json.decodeValue(Json.encode(genericPayload).get(),
                                    PresignedUrlTestClass.class).get().withMypresignedurl(getExpectedMPFS3Location("|mypresignedurl",
                            message.getS3MessageKey(), false));
                    PresignedUrlTestClass val2 = MPFBaseUtil.createMockTlObjectWithPresignedUrls(MOCK_MPF_LEGACY_PRESIGNED_URL_URI)
                            .withMypresignedurl(getExpectedMPFS3Location("|mypresignedurl",
                                    message.getS3MessageKey(), false));
                    assertTrue(val1
                            .equals(val2));
                })
                .test()
                .assertNoErrors();
        assertTrue(calculateCount(MULTIREGION_S3_STATIC_COPY_TIMER) == 0);
        assertTrue(calculateCount(MULTIREGION_S3_TRANSFER_COPY_TIMER) == 0);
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
                message, contextLogger)
            .test()
            .assertNoErrors();
        assertTrue(calculateCount(MULTIREGION_S3_STATIC_COPY_TIMER) == 0);
        assertTrue(calculateCount(MULTIREGION_S3_TRANSFER_COPY_TIMER) == 0);
    }

    @Test
    public void testDontReuseTransferMPFS3PresignedUrls_wvS3Client() {
        PresignedUrlTestClass originalPayload = MPFBaseUtil.createMockTlObjectWithPresignedUrls(MOCK_MPF_PRESIGNED_URL
                .replace("static", "transfer"));
        Message message = createMockDeciderResponseMessage(contextLogger, originalPayload, "mpf-test-simple-decider-messag"
                + "eService-PROCESS-4d52b659-70d3-11ed-b11e-f19d83378fdd")
                .withPayloadSchemaName(PAYLOAD_SCHEMA_NAME + ".json");
        Map<String, Object> genericPayload = Json.IMPL.decodeValueRelaxed(Json.encode(originalPayload).get(),
                GenericTLObject.class).get();
        List<String> presignedUrls = MPFBaseUtil.getPresignedUrlTestClassFieldNames();

        spiedMpfs3Helper
                .copyPresignedUrlsToMPFS3Location(presignedUrls, genericPayload, message.getPayloadSchemaName(),
                        message, contextLogger)
                .test()
                .assertNoErrors();
        assertTrue(calculateCount(MULTIREGION_S3_STATIC_COPY_TIMER) == 0);
    }

    @Test
    public void testFileInMpfTransferS3ButIsMrMessage() {
        PresignedUrlTestClass originalPayload = MPFBaseUtil.createMockTlObjectWithPresignedUrls(MOCK_MPF_TRANSFER_PRESIGNED_URL_URI);
        Message message = MPFBaseUtil.createMockDeciderMessage(contextLogger, originalPayload, "mpf-test:simple-decider-messageService-PROCESS-6b6f4b10-cfd6-11ed-8542-9bd9d3de21ba")
                .withPayloadSchemaName(PAYLOAD_SCHEMA_NAME + ".json");
        message.setDestinationTLRegion(OTHER_REGION);
        Map<String, Object> payload = Json.IMPL.decodeValueRelaxed(Json.encode(originalPayload).get(),
                GenericTLObject.class).get();
        List<String> presignedUrls = MPFBaseUtil.getPresignedUrlTestClassFieldNames();
        when(mpfs3Client.doesObjectExistInTransfer(anyString(), any(ContextLogger.class))).thenReturn(Single.just(true));
        spiedMpfs3Helper
                .copyPresignedUrlsToMPFS3Location(presignedUrls, payload, message.getPayloadSchemaName(),
                        message, contextLogger)
                .test()
                .assertNoErrors();
        verify(mpfs3Client, never()).copyPresignedUrl(anyString(), anyString(), anyString());
        verify(mpfs3Client, never()).copyObjectFromUri(eq(S3TypeEnum.STATIC),
                anyString(), eq(S3TypeEnum.TRANSFER), anyString(), any(ContextLogger.class));
        assertTrue(calculateCount(MULTIREGION_S3_STATIC_COPY_TIMER) == 0);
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
                        message, contextLogger)
                .test()
                .assertNoErrors();
        verify(mpfs3Client, times(37)).copyPresignedUrl(anyString(), anyString(), anyString());
        verify(mpfs3Client, times(37)).copyObjectFromUri(eq(S3TypeEnum.STATIC), anyString(),
                eq(S3TypeEnum.TRANSFER), anyString(), any(ContextLogger.class));
        assertTrue(calculateCount(MULTIREGION_S3_STATIC_COPY_TIMER) > 0);
        assertTrue(calculateCount(MULTIREGION_S3_TRANSFER_COPY_TIMER) > 0);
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
                        message, contextLogger)
                .test()
                .assertNoErrors();
        verify(mpfs3Client, times(37)).copyPresignedUrl(anyString(), anyString(), anyString());
        assertTrue(calculateCount(MULTIREGION_S3_STATIC_COPY_TIMER) == 0);
    }

    private void compareUris(String updatedPayloadString, boolean isResponse, String destinationS3Key,
                             String messageProcessingIdId) {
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
        String response = isResponse ? "response-" : "";

        String filePrefix = destinationS3Key + "-";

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
    public void testCopyPresignedUrlsToMPFS3LocationFailure() {
        PresignedUrlTestClass originalPayload = MPFBaseUtil.createMockTlObjectWithPresignedUrls(MOCK_NON_MPF_PRESIGNED_URL);
        Message message = MPFBaseUtil.createMockDeciderMessage(contextLogger, originalPayload);
        GenericTLObject genericPayload = Json.IMPL.decodeValueRelaxed(Json.encode(originalPayload).get(),
                GenericTLObject.class).get();
        List<String> presignedUrls = MPFBaseUtil.getPresignedUrlTestClassFieldNames();
        when(mpfs3Client.copyPresignedUrl(anyString(), anyString(), anyString()))
                .thenReturn(Single.error(new IllegalArgumentException("Invalid presignedUrl")))
                .thenReturn(Single.just(5L));

        spiedMpfs3Helper
                .copyPresignedUrlsToMPFS3Location(presignedUrls, genericPayload, message.getPayloadSchemaName(),
                        message, contextLogger)
                .test()
                .assertFailure(IllegalArgumentException.class);
        assertTrue(calculateCount(MULTIREGION_S3_STATIC_COPY_TIMER) == 0);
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
                        message.getPayloadSchemaName(), message, contextLogger)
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
        assertTrue(calculateCount(MULTIREGION_S3_STATIC_COPY_TIMER) > 0);
        assertTrue(calculateCount(MULTIREGION_S3_TRANSFER_COPY_TIMER) > 0);
    }

    @Test
    public void testInvalidPresignedUrlFailure() {
        Message message = MPFBaseUtil.createMockDeciderMessage(contextLogger);
        GenericTLObject genericPayload = Json.IMPL.decodeValueRelaxed(message.getPayload(),
                GenericTLObject.class).get();
        String fieldName = "field1";
        genericPayload.put(fieldName, "invalidPresignedUrl");
        List<String> presignedUrls = List.of(fieldName);
        when(mpfs3Client.copyPresignedUrl(anyString(), anyString(), anyString()))
                .thenReturn(Single.error(new IllegalArgumentException("Invalid presignedUrl")));

        spiedMpfs3Helper
                .copyPresignedUrlsToMPFS3Location(presignedUrls, genericPayload, message.getPayloadSchemaName(),
                        message, contextLogger)
                .test()
                .assertFailureAndMessage(MPFBadRequestException.class, String.format("Pre-signed url field %s does not "
                                + "contain a valid url for message with id %s.", fieldName, message.getMessageProcessingId()));
        assertTrue(calculateCount(MULTIREGION_S3_STATIC_COPY_TIMER) == 0);
        assertTrue(calculateCount(MULTIREGION_S3_TRANSFER_COPY_TIMER) == 0);
    }

    @Test
    public void testInvalidPresignedUrlBypassFailure_errorResponse() {
        Message message = MPFBaseUtil.createMockErrorMessage(contextLogger);
        GenericTLObject genericPayload = Json.IMPL.decodeValueRelaxed(Json.IMPL.decodeValueRelaxed(
                        message.getPayload(), EnvironmentManagerMpfErrorPayloadV2.class).get().getData().getInitiatingPayload(),
                GenericTLObject.class).get();
        String fieldName = "field1";
        genericPayload.put(fieldName, "invalidPresignedUrl");
        List<String> presignedUrls = List.of(fieldName);
        when(mpfs3Client.copyPresignedUrl(anyString(), anyString(), anyString()))
                .thenReturn(Single.error(new IllegalArgumentException("Invalid presignedUrl")));
        spiedMpfs3Helper
                .copyPresignedUrlsToMPFS3Location(presignedUrls, genericPayload, PAYLOAD_SCHEMA_NAME,
                        message, contextLogger)
                .test()
                .awaitCount(1)
                .assertNoErrors();
        assertTrue(calculateCount(MULTIREGION_S3_STATIC_COPY_TIMER) == 0);
    }
    @Test
    public void testInvalidPresignedUrlBypassFailure_multiRegionResponse() {
        Message message = MPFBaseUtil.createMockMultiRegionResponseMessage(createMockDeciderResponseMessage(contextLogger));
        GenericTLObject genericPayload = Json.IMPL.decodeValueRelaxed(message.getPayload(), GenericTLObject.class).get();
        String fieldName = "field1";
        genericPayload.put(fieldName, "invalidPresignedUrl");
        List<String> presignedUrls = List.of(fieldName);
        when(mpfs3Client.copyPresignedUrl(anyString(), anyString(), anyString()))
                .thenReturn(Single.error(new IllegalArgumentException("Invalid presignedUrl")));
        spiedMpfs3Helper
                .copyPresignedUrlsToMPFS3Location(presignedUrls, genericPayload, message.getPayloadSchemaName(),
                        message, contextLogger)
                .test()
                .awaitCount(1)
                .assertNoErrors();
        assertTrue(calculateCount(MULTIREGION_S3_STATIC_COPY_TIMER) == 0);
    }

    @Test
    public void testInvalidPresignedUrlBypassFailure_multiRegionResponseTargetRegion() {
        Message message = MPFBaseUtil.createMockMultiRegionResponseMessage(createMockDeciderResponseMessage(contextLogger));
        when(regionUtils.getTlRegion(CURRENT_AWS_REGION)).thenAnswer(invocation -> message.getDestinationTLRegion());
        GenericTLObject genericPayload = Json.IMPL.decodeValueRelaxed(message.getPayload(), GenericTLObject.class).get();
        String fieldName = "field1";
        String originalUrl = "s3://bucket/originalFile.txt";
        genericPayload.put(fieldName, originalUrl);
        List<String> presignedUrls = List.of(fieldName);
        when(mpfs3Client.copyPresignedUrl(anyString(), anyString(), anyString()))
                .thenReturn(Single.error(new IllegalArgumentException("Invalid presignedUrl")));
        spiedMpfs3Helper
                .copyPresignedUrlsToMPFS3Location(presignedUrls, genericPayload,
                        message.getPayloadSchemaName(), message, contextLogger)
                .test()
                .awaitDone(1, TimeUnit.SECONDS)
                .assertNoErrors();
        assertEquals(originalUrl, genericPayload.get(fieldName));
        assertTrue(calculateCount(MULTIREGION_S3_STATIC_COPY_TIMER) == 0);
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
        when(mpfs3Client.copyPresignedUrl(anyString(), anyString(), anyString()))
                .thenReturn(Single.error(new IllegalArgumentException("Invalid presignedUrl")));

        spiedMpfs3Helper
                .copyPresignedUrlsToMPFS3Location(presignedUrls, genericPayload, message.getPayloadSchemaName(),
                        message, contextLogger)
                .test()
                .assertFailureAndMessage(MPFBadRequestException.class, String.format("Pre-signed url field %s "
                                + "does not contain a valid url for message with id %s.",
                        fieldPath, message.getMessageProcessingId()));
    }

    @Test
    public void testInvalidNestedFieldFailureDelayError() {
        AtomicBoolean didS3OpFinish = new AtomicBoolean(false);
        Message message = MPFBaseUtil.createMockDeciderMessage(contextLogger);
        GenericTLObject genericPayload = Json.IMPL.decodeValueRelaxed(message.getPayload(),
                GenericTLObject.class).get();
        GenericTLObject innerObject1 = new GenericTLObject();
        String fieldName = "field1";
        String fieldPath = "data|" + fieldName + "";
        innerObject1.put(fieldName, MOCK_NON_MPF_PRESIGNED_URL);
        GenericTLObject innerObject2 = new GenericTLObject();
        innerObject2.put(fieldName, MOCK_NON_MPF_PRESIGNED_URL);
        genericPayload.put("data", new ArrayList<>(List.of(innerObject1, innerObject2)));
        List<String> presignedUrls = List.of(fieldPath);
        when(mpfs3Client.copyPresignedUrl(anyString(), anyString(), anyString()))
                .thenReturn(Completable.complete()
                        .delay(1, TimeUnit.SECONDS)
                        .andThen(Single.defer(() -> Single.just(1L)))
                        .doOnSuccess(ign -> didS3OpFinish.set(true)))
                .thenReturn(Single.error(new BadRequestException("Invalid presignedUrl")));

        spiedMpfs3Helper
                .copyPresignedUrlsToMPFS3Location(presignedUrls, genericPayload, message.getPayloadSchemaName(),
                        message, contextLogger)
                .test()
                .awaitCount(1)
                .assertError(BadRequestException.class);
        assertTrue(didS3OpFinish.get());
        verify(mpfs3Client, times(2)).copyPresignedUrl(anyString(), anyString(), anyString());
    }

    @Test
    public void testGeneratePresignedUrlsFromMPFS3Location() {
        PresignedUrlTestClass originalPayload = MPFBaseUtil.createMockTlObjectWithPresignedUrls(
                "mpf-system/12/dataspace=1234/ownerId=00000000-0000-0000-0000-000000000000/mpId-location");
        Message message = MPFBaseUtil.createMockDeciderMessage(contextLogger, originalPayload)
                .withPayloadSchemaName(PAYLOAD_SCHEMA_NAME + ".json");
        GenericTLObject genericPayload = Json.IMPL.decodeValueRelaxed(Json.encode(originalPayload).get(),
                GenericTLObject.class).get();
        List<String> presignedUrls = MPFBaseUtil.getPresignedUrlTestClassFieldNames();
        String staticBucketName = "static-bucket-name";
        Whitebox.setInternalState(mpfs3Client, "staticBucketName", staticBucketName);

        spiedMpfs3Helper.generatePresignedUrlsFromMPFS3Location(presignedUrls, genericPayload,
                        message.getPayloadSchemaName(), false)
                .test()
                .assertNoErrors()
                .assertValue(updatedPayloadString -> {
                    verify(mpfs3Client, times(37))
                            .generatePresignedUrl(anyString(), any(ContextLogger.class));
                    return Json.decodeValue(updatedPayloadString, PresignedUrlTestClass.class).get()
                            .equals(MPFBaseUtil.createMockTlObjectWithPresignedUrls(MOCK_PRESIGNED_URL));
                });
        assertTrue(calculateCount(S3_GENERATEPRESIGNEDURL_TIMER) > 0);
    }

    @Test
    public void testGeneratePresignedUrlsFromMPFS3Location_nestedField() {
        PresignedUrlTestClass originalPayload = MPFBaseUtil.createMockTlObjectWithPresignedUrls(
                "mpf-system/12/dataspace=1234/ownerId=00000000-0000-0000-0000-000000000000/mpId-location[0]");
        Message message = MPFBaseUtil.createMockDeciderMessage(contextLogger, originalPayload)
                .withPayloadSchemaName(PAYLOAD_SCHEMA_NAME + ".json");
        GenericTLObject genericPayload = Json.IMPL.decodeValueRelaxed(Json.encode(originalPayload).get(),
                GenericTLObject.class).get();
        List<String> presignedUrls = MPFBaseUtil.getPresignedUrlTestClassFieldNames();
        String staticBucketName = "static-bucket-name";
        Whitebox.setInternalState(mpfs3Client, "staticBucketName", staticBucketName);

        spiedMpfs3Helper.generatePresignedUrlsFromMPFS3Location(presignedUrls, genericPayload,
                        message.getPayloadSchemaName(), false)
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
        Message message = MPFBaseUtil.createMockDeciderMessage(contextLogger, originalPayload, "mpf-test:simple"
                + "-decider-messageService-PROCESS-6b6f4b10-cfd6-11ed-8542-9bd9d3de21ba")
                .withPayloadSchemaName(PAYLOAD_SCHEMA_NAME + ".json");
        GenericTLObject genericPayload = Json.IMPL.decodeValueRelaxed(Json.encode(originalPayload).get(),
                GenericTLObject.class).get();
        List<String> presignedUrls = MPFBaseUtil.getPresignedUrlTestClassFieldNames();
        spiedMpfs3Helper.generatePresignedUrlsFromMPFS3Location(presignedUrls, genericPayload,
                        message.getPayloadSchemaName(), true)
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
                        message.getPayloadSchemaName(), false)
                .test()
                .assertNoErrors()
                .assertValue(updatedPayloadString -> {
                    verify(mpfs3Client, times(0)).generatePresignedUrl(anyString(), any(ContextLogger.class));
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
        when(mpfs3Client.generatePresignedUrl(anyString(), any()))
                .thenThrow(new IllegalArgumentException("Invalid presignedUrl"))
                .thenReturn(Single.just("pre-signed url"));

        spiedMpfs3Helper.generatePresignedUrlsFromMPFS3Location(presignedUrls, genericPayload,
                        message.getPayloadSchemaName(), false)
                .doOnError(err -> System.out.println(err.getMessage()))
                .test()
                .assertFailureAndMessage(IllegalArgumentException.class, "Invalid presignedUrl");
    }

    private boolean checkPresignedUrlFieldsForUpdatedPayload(PresignedUrlTestClass originalPayload,
                                                             PresignedUrlTestClass updatedPayload,
                                                             String s3MessageKey,
                                                             boolean isResponse,
                                                             String mpId) {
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
        String retVAl = String.format("%s%s%s", s3MessageKey + "-", isResponse ? "response-" : "",
                presignedUrl.replaceAll(Pattern.quote(MPFPayloadScanner.CLASS_SEPARATOR), "-"));
        return retVAl;
    }

    @Test
    public void testSaveMessageToS3() {
        Message message = MPFBaseUtil.createMockDeciderMessage(contextLogger);
        String expectedVersionId = "testSaveMessageToS3-versionId";
        when(mpfs3Client.putObjectAsBytes(anyString(), any(), any(S3TypeEnum.class)))
                .thenReturn(Single.just(PutObjectResponse.builder().versionId(expectedVersionId).build()));

        spiedMpfs3Helper
                .saveMPFMessageToS3(message, MessageKeyUtils.determineS3MessageKey(message))
                .doOnSuccess(s -> System.out.println("save succeeded: message id: " + Json.encode(s).get()))
                .doOnError(e -> System.out.println("error encountered: " + e))
                .test()
                .assertNoErrors()
                .assertValue(messageKey -> MessageKeyUtils.determineS3MessageKey(message).equals(messageKey));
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
                .saveMPFMessageToS3(message, MessageKeyUtils.determineS3MessageKey(message))
                .doOnSuccess(s -> System.out.println("save succeeded: message id: " + Json.encode(s).get()))
                .doOnError(e -> System.out.println("error encountered: " + e))
                .test()
                .assertNoErrors()
                .assertValue(messageKey -> MessageKeyUtils.determineS3MessageKey(message).equals(messageKey));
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
                .saveMPFMessageToTransferS3(message)
                .doOnSuccess(s -> System.out.println("save succeeded: message id: " + Json.encode(s).get()))
                .doOnError(e -> System.out.println("error encountered: " + e))
                .test()
                .assertNoErrors()
                .assertValue(expectedMessageKey::equals);
        verify(mpfs3Client, times(1))
                .putObjectAsBytes(eq(expectedMessageKey), any(), eq(S3TypeEnum.TRANSFER));
        assertEquals(expectedVersionId, message.getS3VersionId());
    }

    @Test
    public void testSaveToS3_wvS3ClientCreate() {
        Message message = MPFBaseUtil.createMockV2Message(contextLogger);
        String expectedVersionId = "testSaveToS3_wvS3ClientCreate-versionId";
        when(mpfs3Client.putObjectAsBytes(anyString(), any(), eq(S3TypeEnum.STATIC)))
                .thenReturn(Single.just(PutObjectResponse.builder().versionId(expectedVersionId).build()));
        spiedMpfs3Helper.saveMPFMessageToS3(message, MessageKeyUtils.determineS3MessageKey(message))
                .doOnSuccess(s -> System.out.println("save succeeded: s3Id: " + s + " - kafkaMessage: " + s))
                .doOnError(e -> System.out.println("error encountered: " + e))
                .test()
                .assertNoErrors()
                .assertValue(km -> km.equals(MessageKeyUtils.determineS3MessageKey(message)));
        verify(mpfs3Client, times(1)).putObjectAsBytes(ArgumentMatchers.contains(message.getMessageProcessingId()), any(), eq(S3TypeEnum.STATIC));
        assertEquals(expectedVersionId, message.getS3VersionId());
        assertTrue(calculateCount(S3_WRITE_REQUEST_LATENCY_TIMER) > 0L);
        assertTrue(calculateCount(S3_READ_REQUEST_LATENCY_TIMER) == 0L);
    }

    @Test
    public void testGetMPFMessageFromS3() {
        Message message = MPFBaseUtil.createMockV2Message(contextLogger);
        when(mpfs3Client.readV2MessageFromS3(anyString(), anyString(), any(ContextLogger.class)))
                .thenReturn(Single.just(createMockGetObjectResponse(Json.encode(message).get(), VERSION_ID)));
        spiedMpfs3Helper.getMPFMessageFromS3(MessageKeyUtils.determineS3MessageKey(message), VERSION_ID, contextLogger)
                .delay(1, TimeUnit.SECONDS)
                .test()
                .awaitCount(1)
                .assertNoErrors()
                .assertValue(response -> !response.isBlank());
        verify(mpfs3Client, times(1)).readV2MessageFromS3(eq(MessageKeyUtils.determineS3MessageKey(message)),
                eq(VERSION_ID), any(ContextLogger.class));
        assertTrue(calculateCount(S3_READ_REQUEST_LATENCY_TIMER) > 0L);
        assertTrue(calculateCount(S3_WRITE_REQUEST_LATENCY_TIMER) == 0L);
    }

    @Test
    public void testGetTransactionWorkflowObject() {
        String transactionObjectId = getTransactionObjectId();
        Message message = createMockActivityMessage(contextLogger).withTransactionObjectId(transactionObjectId);
        mpfs3Helper.getTransactionWorkflowObject(message, APP_NAME)
                .test()
                .assertNoErrors()
                .assertValue(val -> TransactionProcessStatus.ACTIVE.value().equals(val.at("transactionDetails.processStatus", String.class)));

        verify(mpfs3Client).getTransactionWorkflowObject(eq(transactionObjectId), eq(DATASPACE), eq(APP_NAME), eq(OWNER_ID_2));
    }

    @Test
    public void testGetTransactionWorkflowObjectClientError() {
        when(mpfs3Client.getTransactionWorkflowObject(anyString(), anyString(), anyString(), anyString()))
                .thenReturn(Single.error(new Exception()));

        String transactionObjectId = getTransactionObjectId();
        Message message = createMockActivityMessage(contextLogger).withTransactionObjectId(transactionObjectId);
        mpfs3Helper.getTransactionWorkflowObject(message, APP_NAME)
                .test()
                .assertNoErrors()
                .assertNoValues();

        verify(mpfs3Client).getTransactionWorkflowObject(eq(transactionObjectId), eq(DATASPACE), eq(APP_NAME), eq(OWNER_ID_2));
    }

    @Test
    public void testGetTransactionWorkflowObjectInvalidJsonError() {
        when(mpfs3Client.getTransactionWorkflowObject(anyString(), anyString(), anyString(), anyString()))
                .thenReturn(Single.just(ResponseBytes.fromByteArray(GetObjectResponse.builder().build(), "Not valid JSON".getBytes())));

        String transactionObjectId = getTransactionObjectId();
        Message message = createMockActivityMessage(contextLogger).withTransactionObjectId(transactionObjectId);
        mpfs3Helper.getTransactionWorkflowObject(message, APP_NAME)
                .test()
                .assertNoErrors()
                .assertNoValues();

        verify(mpfs3Client).getTransactionWorkflowObject(eq(transactionObjectId), eq(DATASPACE), eq(APP_NAME), eq(OWNER_ID_2));
    }

    @Test
    public void testSaveTransactionWorkflowObject() {
        String transactionObjectId = getTransactionObjectId();
        String key = MPFS3Client.generateTransactionWorkflowObjectKey(transactionObjectId, DATASPACE, APP_NAME, OWNER_ID_2);
        Message message = createMockActivityMessage(contextLogger).withTransactionObjectId(transactionObjectId);
        mpfs3Helper.saveTransactionWorkflowObject(message, APP_NAME, getTransactionWorkflowObject().get())
                .test()
                .assertNoErrors();

        ArgumentCaptor<Map<String, String>> mapCaptor = ArgumentCaptor.forClass(Map.class);
        verify(mpfs3Client, times(1)).putObjectAsBytes(eq(key), any(byte[].class),
                eq(S3TypeEnum.STATIC), mapCaptor.capture());
        Map<String, String> metadata = mapCaptor.getValue();
        assertEquals("eff65b36-4d15-4b1f-ad35-fc6e0948fdf9", metadata.get("schema-id"));
        assertEquals("1", metadata.get("schema-data_version"));
        assertEquals("new", metadata.get("schema-current_base_state"));
    }

    @Test
    public void testSaveTransactionWorkflowObjectError() {
        when(mpfs3Client.putObjectAsBytes(anyString(), any(byte[].class), any(S3TypeEnum.class)))
                .thenReturn(Single.error(new ServiceTemporaryUnavailableException("Error")));

        String transactionObjectId = getTransactionObjectId();
        String key = MPFS3Client.generateTransactionWorkflowObjectKey(transactionObjectId, DATASPACE, APP_NAME, OWNER_ID_2);
        Message message = createMockActivityMessage(contextLogger).withTransactionObjectId(transactionObjectId);
        mpfs3Helper.saveTransactionWorkflowObject(message, APP_NAME, getTransactionWorkflowObject().get())
                .test()
                .assertNoErrors();

        ArgumentCaptor<Map<String, String>> mapCaptor = ArgumentCaptor.forClass(Map.class);
        verify(mpfs3Client, times(1)).putObjectAsBytes(eq(key), any(byte[].class),
                eq(S3TypeEnum.STATIC), mapCaptor.capture());
        Map<String, String> metadata = mapCaptor.getValue();
        assertEquals("eff65b36-4d15-4b1f-ad35-fc6e0948fdf9", metadata.get("schema-id"));
        assertEquals("1", metadata.get("schema-data_version"));
        assertEquals("new", metadata.get("schema-current_base_state"));
    }

    @Test
    public void testGetObjectTagsSuccess() {
        ArgumentCaptor<S3TypeEnum> s3TypeCaptor = ArgumentCaptor.forClass(S3TypeEnum.class);
        String fileS3Key = "fileS3Key";
        List<Tag> tags = new ArrayList<>();
        tags.add(Tag.builder().key(MPFS3TagFile.MPF_MESSAGE_SENT_TAG).value("messageS3Key").build());
        tags.add(Tag.builder().key("tagKey1").value("tagValue1").build());
        GetObjectTaggingResponse response = GetObjectTaggingResponse.builder().tagSet(tags).build();
        when(mpfs3Client.getObjectTags(anyString(), any(S3TypeEnum.class))).thenReturn(Single.just(response));
        mpfs3Helper.getObjectTags(fileS3Key, S3TypeEnum.DYNAMIC)
                .test()
                .awaitCount(1)
                .assertNoErrors()
                .assertValue(tags::equals);

        verify(mpfs3Client).getObjectTags(eq(fileS3Key), s3TypeCaptor.capture());
        assertEquals(S3TypeEnum.DYNAMIC, s3TypeCaptor.getValue());
    }

    @Test
    public void testGetObjectTagsError() {
        ArgumentCaptor<S3TypeEnum> s3TypeCaptor = ArgumentCaptor.forClass(S3TypeEnum.class);
        String fileS3Key = "fileS3Key";
        when(mpfs3Client.getObjectTags(anyString(), any(S3TypeEnum.class)))
                .thenReturn(Single.error(S3Exception.builder().build()));
        mpfs3Helper.getObjectTags(fileS3Key, S3TypeEnum.DYNAMIC)
                .test()
                .awaitCount(1)
                .assertError(S3Exception.class);

        verify(mpfs3Client).getObjectTags(eq(fileS3Key), s3TypeCaptor.capture());
        assertEquals(S3TypeEnum.DYNAMIC, s3TypeCaptor.getValue());
    }

    @Test
    public void testAddMessageSentTagNoExistingSuccess() {
        ArgumentCaptor<Tagging> taggingCaptor = ArgumentCaptor.forClass(Tagging.class);
        String fileS3Key = "fileS3Key";
        String messageFileS3Key = "messageFileS3Key";
        PutObjectTaggingResponse response = PutObjectTaggingResponse.builder().build();
        when(mpfs3Client.putObjectTags(anyString(), any(S3TypeEnum.class), any(Tagging.class)))
                .thenReturn(Single.just(response));

        mpfs3Helper.addMessageSentTag(fileS3Key, S3TypeEnum.STATIC, messageFileS3Key)
                .test()
                .awaitCount(1)
                .assertNoErrors()
                .assertComplete();

        verify(mpfs3Client).putObjectTags(eq(fileS3Key), eq(S3TypeEnum.STATIC), taggingCaptor.capture());
        List<Tag> tags = taggingCaptor.getValue().tagSet();
        assertEquals(1, tags.size());
        assertEquals(MPFS3TagFile.MPF_MESSAGE_SENT_TAG, tags.get(0).key());
        assertEquals(messageFileS3Key, tags.get(0).value());
    }

    @Test
    public void testAddMessageSentTagNoExistingError() {
        ArgumentCaptor<Tagging> taggingCaptor = ArgumentCaptor.forClass(Tagging.class);
        String fileS3Key = "fileS3Key";
        String messageFileS3Key = "messageFileS3Key";
        when(mpfs3Client.putObjectTags(anyString(), any(S3TypeEnum.class), any(Tagging.class)))
                .thenReturn(Single.error(S3Exception.builder().build()));

        mpfs3Helper.addMessageSentTag(fileS3Key, S3TypeEnum.STATIC, messageFileS3Key)
                .test()
                .awaitCount(1)
                .assertError(S3Exception.class);

        verify(mpfs3Client).putObjectTags(eq(fileS3Key), eq(S3TypeEnum.STATIC), taggingCaptor.capture());
        List<Tag> tags = taggingCaptor.getValue().tagSet();
        assertEquals(1, tags.size());
        assertEquals(MPFS3TagFile.MPF_MESSAGE_SENT_TAG, tags.get(0).key());
        assertEquals(messageFileS3Key, tags.get(0).value());
    }

    @Test
    public void testAddMessageSentExistingTagsSuccess() {
        ArgumentCaptor<Tagging> taggingCaptor = ArgumentCaptor.forClass(Tagging.class);
        String fileS3Key = "fileS3Key";
        String messageFileS3Key = "messageFileS3Key";
        PutObjectTaggingResponse response = PutObjectTaggingResponse.builder().build();
        when(mpfs3Client.putObjectTags(anyString(), any(S3TypeEnum.class), any(Tagging.class)))
                .thenReturn(Single.just(response));
        List<Tag> existingTags = new ArrayList<>();
        String tag1Key = "tag1Key";
        String tag1Value = "tag1Value";
        existingTags.add(Tag.builder().key(tag1Key).value(tag1Value).build());
        String tag2Key = "tag2Key";
        String tag2Value = "tag2Value";
        existingTags.add(Tag.builder().key(tag2Key).value(tag2Value).build());
        mpfs3Helper.addMessageSentTag(fileS3Key, S3TypeEnum.DYNAMIC, messageFileS3Key, existingTags)
                .test()
                .awaitCount(1)
                .assertNoErrors()
                .assertComplete();

        verify(mpfs3Client).putObjectTags(eq(fileS3Key), eq(S3TypeEnum.DYNAMIC), taggingCaptor.capture());
        List<Tag> tags = taggingCaptor.getValue().tagSet();
        assertEquals(3, tags.size());
        assertTrue(tags.stream().anyMatch(tag -> MPFS3TagFile.MPF_MESSAGE_SENT_TAG.equals(tag.key())
                && messageFileS3Key.equals(tag.value())));
        assertTrue(tags.stream().anyMatch(tag -> tag1Key.equals(tag.key())
                && tag1Value.equals(tag.value())));
        assertTrue(tags.stream().anyMatch(tag -> tag2Key.equals(tag.key())
                && tag2Value.equals(tag.value())));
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
            defaultConfigMap.put("manifestId", MOCK_MANIFEST_ID);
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
            + "mpf-system/4d/dataspace=default/" + PARTITION_BY_OWNER_ID
            + "00000000-0000-0000-0000-000000000000/mpf-test%3Asimple-decider-messag"
            + "eService-PROCESS-4d52b659-70d3-11ed-b11e-f19d83378fdd-data-testPresignedUrl?X-Amz-Security-Token=FwoGZXIvYXdzEHAaDNsTlrLb%"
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
            + "amazonaws.com/mpf-system/4d/dataspace=default/ownerid=00000000-0000-0000-0000-000000000000/mpf-test:simple-decider-"
            + "messageService-PROCESS-4d52b659-70d3-11ed-b11e-f19d83378fdd-data-mpfTestPayloadUrlsList-test"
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
            + ".amazonaws.com/mpf-system/6b/dataspace=default/ownerid=00000000-0000-0000-0000-000000000000/mpf-test%3Asimple"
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

    private static final String MOCK_MPF_PRESIGNED_URL_URI = "mpf-system/4d/" + PARTITION_BY_DATASPACE + "default/"
            + PARTITION_BY_OWNER_ID + "00000000-0000-0000-0000-000000000000/mpf-test:simple-decider-"
            + "messageService-PROCESS-4d52b659-70d3-11ed-b11e-f19d83378fdd-data-testPresignedUrl";
    private static final String MOCK_MPF_LEGACY_PRESIGNED_URL_URI = "static/default/mpf-system/"
            + "20221130/00000000-0000-0000-0000-000000000000/mpf-test:simple-decider-"
            + "messageService-PROCESS-4d52b659-70d3-11ed-b11e-f19d83378fdd-data-testPresignedUrl";
    private static final String MOCK_MPF_PRESIGNED_URL_NESTED_URI = "mpf-system/4d/" + PARTITION_BY_DATASPACE
            + "default/" + PARTITION_BY_OWNER_ID + "00000000-0000-0000-0000-000000000000/mpf-test:simple-decider-"
            + "messageService-PROCESS-4d52b659-70d3-11ed-b11e-f19d83378fdd-data-mpfTestPayloadUrlsList-testPresignedUrl[1]";
    private static final String MOCK_MPF_PRESIGNED_URL_WV_S3_URI = "mpf-system/4d/dataspace=default/ownerid=00000000-0000-0000-0000-000000000000/mpf-test:simple-decider-messageService-"
            + "PROCESS-4d52b659-70d3-11ed-b11e-f19d83378fdd";
    private static final String MOCK_MPF_TRANSFER_PRESIGNED_URL_URI = "mpf-system/6b/dataspace=default/ownerid=00000000-0000-0000-"
            + "0000-000000000000/mpf-test%3Asimple-decider-messageService-PROCESS-6b6f4b10-cfd6-11ed-8542-9bd9d3de21ba-"
            + "data-testPresignedUrl";

    private long calculateCount(String timerName) {
        defaultMetricRegistry = DefaultMetricRegistry.instance(moduleContext);
        Timer timer = MetricTestUtils.setupTimer(defaultMetricRegistry, mpfs3Helper.getClass().getName(), timerName);
        Long currentCount = timerCounts.get(timerName);
        Long newCount = timer.count() == currentCount ? 0L
                : timer.count();
        timerCounts.put(timerName, newCount);
        return newCount;
    }
}

