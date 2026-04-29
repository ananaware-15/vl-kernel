/*
 * Copyright (C) 2025. TraceLink Inc.
 * All rights reserved.
 * www.tracelink.com
 */

package com.tracelink.dnp.sdk.mpf.utils;

import com.google.common.collect.Maps;
import com.tracelink.dnp.adminutils.VertxUtils;
import com.tracelink.dnp.adminutils.authorization.exception.TokenValidationException;
import com.tracelink.dnp.adminutils.mpf.TimerJsonData;
import com.tracelink.dnp.adminutils.mpf.message.MPFMessageState;
import com.tracelink.dnp.adminutils.mpf.message.MPFPayloadBase;
import com.tracelink.dnp.adminutils.mpf.message.Message;
import com.tracelink.dnp.adminutils.mpf.message.MessageStackEntry;
import com.tracelink.dnp.adminutils.mpf.message.s3details.childlist.MessageChildListEntry;
import com.tracelink.dnp.adminutils.redis.exception.KeyNotFoundException;
import com.tracelink.dnp.adminutils.workflow.TransactionProcessStatus;
import com.tracelink.dnp.adminutils.workflow.WorkflowData;
import com.tracelink.dnp.api.context.configuration.ConfigurationClient;
import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.api.context.messages.MPFMessageClass;
import com.tracelink.dnp.api.context.metric.MetricClient;
import com.tracelink.dnp.api.context.rx.DnpContextRx;
import com.tracelink.dnp.api.context.transport.rx.EventClientRx;
import com.tracelink.dnp.api.context.transport.rx.TransportClientRx;
import com.tracelink.dnp.api.context.worldview.rx.WorldviewClientRx;
import com.tracelink.dnp.api.context.worldview.tldb.S3TypeEnum;
import com.tracelink.dnp.api.context.worldview.tls3.result.WriteResultEntry;
import com.tracelink.dnp.api.exceptions.MPFException;
import com.tracelink.dnp.api.exceptions.MPFPoisonMessageException;
import com.tracelink.dnp.api.exceptions.NonRetryableException;
import com.tracelink.dnp.api.exceptions.RetryableException;
import com.tracelink.dnp.api.exceptions.ServiceTemporaryUnavailableException;
import com.tracelink.dnp.api.messages.v2.payload.MessageError;
import com.tracelink.dnp.api.messages.v2.payload.MessageRetrialConfiguration;
import com.tracelink.dnp.api.messages.v2.payload.PartitionGroupConfiguration;
import com.tracelink.dnp.api.messages.v2.payload.SingleMessage;
import com.tracelink.dnp.common.pubsub.VerticleMessenger;
import com.tracelink.dnp.featureflags.FeatureToggleClient;
import com.tracelink.dnp.pojos.applicationmanager.fetchmessagetypesresponsev5.ActionFetchMessageTypeMessageTypeTypeDef;
import com.tracelink.dnp.pojos.environmentmanager.mpferrorpayloadv2.Data;
import com.tracelink.dnp.pojos.environmentmanager.mpferrorpayloadv2.EnvironmentManagerMpfErrorPayloadV2;
import com.tracelink.dnp.pojos.forwarding.outboundmpfmessagev1.ForwardingOutboundMpfMessageV1;
import com.tracelink.dnp.pojos.headers.internalrequestheaderv2.HeadersInternalRequestHeaderV2;
import com.tracelink.dnp.pojos.messageservicemanager.timermessagepayloadv5.MessageServiceManagerTimerMessagePayloadV5;
import com.tracelink.dnp.pojos.mpfdlqmanager.indexdlqmessagetypedefv1.MpfDlqManagerIndexDlqMessageTypeDefV1;
import com.tracelink.dnp.polyglot.Language;
import com.tracelink.dnp.polyglot.PolyglotInterop;
import com.tracelink.dnp.sdk.context.DnpContextBuilder;
import com.tracelink.dnp.sdk.context.MPFTestBaseHelper;
import com.tracelink.dnp.sdk.context.ModuleContext;
import com.tracelink.dnp.sdk.context.SchemasRepo;
import com.tracelink.dnp.sdk.context.configuration.ConfigurationClientImpl;
import com.tracelink.dnp.sdk.context.configuration.js.ConfigurationClientJs;
import com.tracelink.dnp.sdk.context.js.DnpContextJs;
import com.tracelink.dnp.sdk.context.rx.DnpContextRxImpl;
import com.tracelink.dnp.sdk.context.worldview.result.TLS3WriteResultEntryImpl;
import com.tracelink.dnp.sdk.context.worldview.result.TLS3WriteResultImp;
import com.tracelink.dnp.sdk.context.worldview.rx.TLS3ClientRxImpl;
import com.tracelink.dnp.sdk.context.worldview.rx.WorldviewWorkflowHelper;
import com.tracelink.dnp.sdk.exceptions.DnpContextInitializationException;
import com.tracelink.dnp.sdk.exceptions.MPFMaxWaitCyclesExceededException;
import com.tracelink.dnp.sdk.exceptions.MPFMessageTooLargeException;
import com.tracelink.dnp.sdk.exceptions.MPFPostProcessingException;
import com.tracelink.dnp.sdk.exceptions.MPFSubmitTimerException;
import com.tracelink.dnp.sdk.exceptions.MPFWaitCycleException;
import com.tracelink.dnp.sdk.handlers.messages.v2.error.TLDefaultMpfErrorHandler;
import com.tracelink.dnp.sdk.metrics.MetricRegistry;
import com.tracelink.dnp.sdk.models.GenericTLObject;
import com.tracelink.dnp.sdk.mpf.adapter.MessageAdapterV2Impl;
import com.tracelink.dnp.sdk.mpf.message.v2.MPFIntermediateMessageV2;
import com.tracelink.dnp.sdk.mpf.message.v2.MessageKeyUtils;
import com.tracelink.dnp.sdk.mpf.message.v2.messagewrapper.SingleMessageImpl;
import com.tracelink.dnp.sdk.utils.CallStackUtils;
import com.tracelink.dnp.sdk.utils.ContextPoolHelper;
import com.tracelink.dnp.sdk.utils.GlobalConstants;
import com.tracelink.dnp.sdk.utils.ModuleCollection;
import com.tracelink.dnp.sdk.utils.Utils;
import com.tracelink.dnp.sdk.utils.VertxHelper;
import com.tracelink.dnp.testutils.UnitTestUtils;
import com.tracelink.dnp.utils.parser.Json;
import com.tracelink.dnp.utils.parser.JsonObject;
import com.tracelink.dnp.utils.parser.TypeReferences;
import com.tracelink.wv.utils.common.util.json.JsonAttributes;
import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.Timer;
import io.reactivex.Completable;
import io.reactivex.Maybe;
import io.reactivex.Single;
import io.reactivex.observers.TestObserver;
import org.apache.commons.collections4.CollectionUtils;
import org.apache.commons.collections4.MapUtils;
import org.apache.commons.lang3.StringUtils;
import org.apache.commons.lang3.tuple.Triple;
import org.junit.AfterClass;
import org.junit.Before;
import org.junit.BeforeClass;
import org.junit.Test;
import org.junit.jupiter.api.DisplayName;
import org.junit.runner.RunWith;
import org.junit.runners.BlockJUnit4ClassRunner;
import org.mockito.ArgumentCaptor;
import org.mockito.Mockito;
import org.powermock.api.mockito.PowerMockito;
import org.powermock.core.classloader.annotations.PowerMockIgnore;
import org.powermock.core.classloader.annotations.PrepareForTest;
import org.powermock.modules.junit4.PowerMockRunner;
import org.powermock.modules.junit4.PowerMockRunnerDelegate;
import software.amazon.awssdk.awscore.exception.AwsErrorDetails;
import software.amazon.awssdk.core.exception.SdkClientException;
import software.amazon.awssdk.services.s3.model.S3Exception;

import java.time.Instant;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.concurrent.TimeUnit;

import static com.tracelink.dnp.adminutils.mpf.MPFConstants.MPF_DECIDER_ERROR_MESSAGE_TYPE;
import static com.tracelink.dnp.sdk.handlers.messages.v2.DnpBaseDeciderErrorMessageProcessorV2.DEFAULT_MAX_BACKOFF_IN_SECONDS;
import static com.tracelink.dnp.sdk.handlers.messages.v2.DnpBaseDeciderErrorMessageProcessorV2.MAX_BACKOFF_IN_SECONDS;
import static com.tracelink.dnp.sdk.handlers.messages.v2.DnpBaseDeciderErrorMessageProcessorV2.USE_LINEAR_BACKOFF;
import static com.tracelink.dnp.sdk.handlers.messages.v2.rx.DnpErrorProcessorRxV2Test.CUSTOM_TIMER_NAME;
import static com.tracelink.dnp.sdk.handlers.messages.v2.rx.DnpErrorProcessorRxV2Test.CUSTOM_WAIT_INTERVAL;
import static com.tracelink.dnp.sdk.mpf.utils.MPFBaseUtil.ACTIVITY_MESSAGE_SERVICE;
import static com.tracelink.dnp.sdk.mpf.utils.MPFBaseUtil.ACTIVITY_MESSAGE_TYPE;
import static com.tracelink.dnp.sdk.mpf.utils.MPFBaseUtil.APP_NAME;
import static com.tracelink.dnp.sdk.mpf.utils.MPFBaseUtil.CONTEXTUAL_OWNER_ID;
import static com.tracelink.dnp.sdk.mpf.utils.MPFBaseUtil.CURRENT_TL_REGION;
import static com.tracelink.dnp.sdk.mpf.utils.MPFBaseUtil.DEAD_LETTER_QUEUE;
import static com.tracelink.dnp.sdk.mpf.utils.MPFBaseUtil.DECIDER_MESSAGE_SERVICE;
import static com.tracelink.dnp.sdk.mpf.utils.MPFBaseUtil.DECIDER_MESSAGE_TYPE;
import static com.tracelink.dnp.sdk.mpf.utils.MPFBaseUtil.DECIDER_RESPONSE_MESSAGE_TYPE;
import static com.tracelink.dnp.sdk.mpf.utils.MPFBaseUtil.EXPECTED_ERROR_MESSAGE;
import static com.tracelink.dnp.sdk.mpf.utils.MPFBaseUtil.FACT_MESSAGE_SERVICE;
import static com.tracelink.dnp.sdk.mpf.utils.MPFBaseUtil.FACT_MESSAGE_TYPE;
import static com.tracelink.dnp.sdk.mpf.utils.MPFBaseUtil.MESSAGE_SERVICE_MANAGER_SUBMIT_MESSAGE_TIMER_TYPE_V6;
import static com.tracelink.dnp.sdk.mpf.utils.MPFBaseUtil.OTHER_REGION;
import static com.tracelink.dnp.sdk.mpf.utils.MPFBaseUtil.OWNER_ID;
import static com.tracelink.dnp.sdk.mpf.utils.MPFBaseUtil.OWNER_ID_2;
import static com.tracelink.dnp.sdk.mpf.utils.MPFBaseUtil.PARENT_PARTITION_GROUP_NAME;
import static com.tracelink.dnp.sdk.mpf.utils.MPFBaseUtil.PARENT_PARTITION_KEY;
import static com.tracelink.dnp.sdk.mpf.utils.MPFBaseUtil.PARENT_PAYLOAD_ID;
import static com.tracelink.dnp.sdk.mpf.utils.MPFBaseUtil.PARTITION_GROUP_NAME;
import static com.tracelink.dnp.sdk.mpf.utils.MPFBaseUtil.TRANSACTION_SCHEMA;
import static com.tracelink.dnp.sdk.mpf.utils.MPFBaseUtil.VERSION_ID;
import static com.tracelink.dnp.sdk.mpf.utils.MPFBaseUtil.createMockActivityMessage;
import static com.tracelink.dnp.sdk.mpf.utils.MPFBaseUtil.createMockActivityOutboundMessage;
import static com.tracelink.dnp.sdk.mpf.utils.MPFBaseUtil.createMockDeciderMessage;
import static com.tracelink.dnp.sdk.mpf.utils.MPFBaseUtil.createMockDeciderResponseMessage;
import static com.tracelink.dnp.sdk.mpf.utils.MPFBaseUtil.createMockMultiRegionResponseMessage;
import static com.tracelink.dnp.sdk.mpf.utils.MPFBaseUtil.createMockNotificationMessage;
import static com.tracelink.dnp.sdk.mpf.utils.MPFBaseUtil.createMockOutboundAppS3MessagePayload;
import static com.tracelink.dnp.sdk.mpf.utils.MPFBaseUtil.createMockOutboundPresignedFilePayload;
import static com.tracelink.dnp.sdk.mpf.utils.MPFBaseUtil.decodeOutboundAppS3Message;
import static com.tracelink.dnp.sdk.mpf.utils.MPFBaseUtil.decodeOutboundPayload;
import static com.tracelink.dnp.sdk.mpf.utils.MPFBaseUtil.decodeSubmitTimerPayloadV5;
import static com.tracelink.dnp.sdk.mpf.utils.MPFBaseUtil.decodeTimerJsonBlob;
import static com.tracelink.dnp.sdk.mpf.utils.MPFBaseUtil.getMockS3ThrottlingException;
import static com.tracelink.dnp.sdk.mpf.utils.MPFBaseUtil.getTransactionObjectId;
import static com.tracelink.dnp.sdk.mpf.utils.MPFBaseUtil.getTransactionWorkflowObject;
import static com.tracelink.dnp.sdk.mpf.utils.MPFBaseUtil.getTransactionWorkflowObjectHavingErrorMessage;
import static com.tracelink.dnp.sdk.mpf.utils.MPFErrorHandlingUtil.DEFAULT_ERROR_CODE;
import static com.tracelink.dnp.sdk.mpf.utils.MPFErrorHandlingUtil.ENCOUNTERED_ERROR_DURING_ERROR_HANDLING;
import static com.tracelink.dnp.sdk.mpf.utils.MPFErrorHandlingUtil.ERROR_MESSAGE;
import static com.tracelink.dnp.sdk.mpf.utils.MPFErrorHandlingUtil.INDEX_DLQ_MESSAGE_TYPE_V_1;
import static com.tracelink.dnp.sdk.mpf.utils.MPFErrorHandlingUtil.IS_RETRYABLE_BY_DEFAULT;
import static com.tracelink.dnp.sdk.mpf.utils.MPFErrorHandlingUtil.MAX_LEGACY_DLQ_ERROR_MESSAGE_LENGTH;
import static com.tracelink.dnp.sdk.mpf.utils.MPFErrorHandlingUtil.MPF_FACT_ERROR_MESSAGE_TYPE;
import static com.tracelink.dnp.sdk.mpf.utils.MPFErrorHandlingUtil.PROCESS_STATUS;
import static com.tracelink.dnp.sdk.mpf.utils.MPFErrorHandlingUtil.TRANSACTION_DETAILS;
import static com.tracelink.dnp.sdk.mpf.utils.MPFErrorHandlingUtil.isMPFPoisonMessageException;
import static com.tracelink.dnp.sdk.mpf.utils.MPFErrorHandlingUtil.isMemoryThrottlingException;
import static com.tracelink.dnp.sdk.mpf.utils.MPFErrorHandlingUtil.isS3ThrottlingException;
import static com.tracelink.dnp.sdk.mpf.utils.MessageUtils.getTimeNow;
import static com.tracelink.dnp.sdk.mpf.utils.MessageUtils.trimStack;
import static com.tracelink.dnp.sdk.utils.GlobalConstants.ERROR_RETRY_PARTITION_GROUP;
import static com.tracelink.dnp.sdk.utils.GlobalConstants.FORWARDING_OUTBOUND_REQUEST_MESSAGE_SERVICE;
import static com.tracelink.dnp.sdk.utils.GlobalConstants.FORWARDING_OUTBOUND_REQUEST_MESSAGE_TYPE;
import static com.tracelink.dnp.sdk.utils.GlobalConstants.WAS_TRANSACTION_IN_ERROR_STATE;
import static com.tracelink.dnp.utils.DnpUtils.uuid;
import static org.junit.Assert.assertArrayEquals;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertNull;
import static org.junit.Assert.assertSame;
import static org.junit.Assert.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyBoolean;
import static org.mockito.ArgumentMatchers.anyList;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.ArgumentMatchers.anyMap;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.atLeastOnce;
import static org.mockito.Mockito.doReturn;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.spy;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;
import static org.powermock.api.mockito.PowerMockito.mockStatic;

/**
 * Test class for message error handling utils.
 * Created on 31MAR2022
 *
 * @author Alex Stucki
 */
@RunWith(PowerMockRunner.class)
@PowerMockRunnerDelegate(BlockJUnit4ClassRunner.class)
@PowerMockIgnore({"javax.management.*", "javax.net.ssl.*", "com.sun.org.apache.xerces.*", "javax.xml.*", "org.xml.*"})
@PrepareForTest({Utils.class, MPFPayloadScanner.class, SchemasRepo.class, WorldviewWorkflowHelper.class,})
public class MPFErrorHandlingUtilTest extends MPFTestBaseHelper {

    private final DnpContextRx context = mock(DnpContextRx.class);
    private final DnpContextRxImpl contextImp = mock(DnpContextRxImpl.class);
    private final DnpContextJs contextJs = mock(DnpContextJs.class);
    private Message message;
    private MPFIntermediateMessageV2 intermediateMessageV2;
    private Message kafkaMessage;
    private MPFIntermediateMessageV2 kafkaIntermediateMessage;
    private Message responseMessage;
    private MPFIntermediateMessageV2 responseIntermediateMessageV2;
    private Message parentDeciderMessage;
    private MPFS3Helper mpfS3Helper;
    private ArgumentCaptor<Message> s3StaticMessageCaptor;
    private ArgumentCaptor<Message> s3TransferMessageCaptor;
    private ArgumentCaptor<JsonObject> jsonObjectCaptor;
    private MessageAdapterV2Impl adapter;
    private ContextLogger contextLogger;
    private ConfigurationClient configurationClient;
    private static MetricClient metrics;
    private static Timer timer = mock(Timer.class);
    private static Counter counter = mock(Counter.class);
    private final TLS3ClientRxImpl tls3ClientRx = mock(TLS3ClientRxImpl.class);

    @BeforeClass
    public static void beforeClass() {
        System.out.println("*************************************************************");
        System.out.printf("**** Begin Test %s%n", MPFErrorHandlingUtilTest.class);
        System.out.println("**** Any warning and errors after this point are expected");
        System.out.println("*************************************************************");
    }

    @AfterClass
    public static void after() {
        VertxHelper.close();
        System.out.println("*************************************************************");
        System.out.printf("**** End Test %s%n", MPFErrorHandlingUtilTest.class);
        System.out.println("*************************************************************");
    }

    @Before
    public void before() throws Exception {
        contextLogger = UnitTestUtils.createUnitTestLogger(MPFErrorHandlingUtilTest.class);
        var verticleMessenger = new VerticleMessenger(VERTX, moduleContext, contextLogger);
        var metricRegistry = new MetricRegistry(moduleContext);
        ModuleCollection.addItems(moduleContext,
                verticleMessenger,
                metricRegistry);
        init();
        metrics = mock(MetricClient.class);
        when(context.metric()).thenReturn(metrics);
        when(contextImp.metric()).thenReturn(metrics);
        when(metrics.timer(any(), anyString(), anyList(), anyBoolean())).thenReturn(timer);
        counter = mock(Counter.class);
        when(context.metric().counter(any(), any(), anyList())).thenReturn(counter);
        when(context.log()).thenReturn(contextLogger);
        when(contextImp.log()).thenReturn(contextLogger);
        when(contextJs.log()).thenReturn(contextLogger);
        when(contextJs.contextRx()).thenReturn(context);
        mockStatic(Utils.class);
        mockStatic(WorldviewWorkflowHelper.class);
        when(Utils.createStartUpLogger(anyString(), anyString(), any(ModuleContext.class)))
                .thenReturn(contextLogger);
        when(Utils.createLogger(any(HeadersInternalRequestHeaderV2.class), anyString(), any(ModuleContext.class)))
                .thenReturn(contextLogger);
        when(context.worldview()).thenReturn(mock(WorldviewClientRx.class));
        when(contextImp.worldview()).thenReturn(mock(WorldviewClientRx.class));
        when(contextImp.worldview().tls3()).thenReturn(tls3ClientRx);
        when(contextImp.getRedisClient()).thenReturn(redisClient);
        s3StaticMessageCaptor = ArgumentCaptor.forClass(Message.class);
        s3TransferMessageCaptor = ArgumentCaptor.forClass(Message.class);
        message = MPFBaseUtil.createMockTransactionMessage(contextLogger);
        adapter = mock(MessageAdapterV2Impl.class);
        intermediateMessageV2 = new MPFIntermediateMessageV2(message, contextReqs)
                .withContextLogger(contextLogger);
        kafkaMessage = message.clone();
        kafkaMessage.setPayload(null);
        kafkaMessage.setS3Details(null);
        kafkaMessage.getContext().getHeaders().setStack(trimStack(contextLogger,
                kafkaMessage.getContext().getHeaders().getStack()));
        kafkaMessage.getContext().getHeaders().getContext().setAuthzToken(null);
        kafkaIntermediateMessage = new MPFIntermediateMessageV2(kafkaMessage, contextReqs)
                .withContextLogger(contextLogger);
        responseMessage = createMockDeciderResponseMessage(contextLogger);
        responseMessage.setS3VersionId(VERSION_ID);
        responseIntermediateMessageV2 = new MPFIntermediateMessageV2(responseMessage, contextReqs)
                .withContextLogger(contextLogger)
                .withUpdatedHeader(responseMessage.getContext().getHeaders());
        parentDeciderMessage = MPFBaseUtil.createMockParentDeciderMessage(contextLogger, responseMessage, false);
        initTLBuilderMock(context, intermediateMessageV2);
        initTLBuilderMock(context, responseIntermediateMessageV2);

        mpfS3Helper = mock(MPFS3Helper.class);
        when(mpfS3Helper.getAndDecodeS3File(eq(MessageUtils.getLatestMessageStackEntry(responseMessage)), anyBoolean(),
                any(ContextLogger.class)))
                .thenReturn(Single.just(parentDeciderMessage));
        when(mpfS3Helper.getAndDecodeS3File(eq(message.getS3MessageKey()), any(ContextLogger.class)))
                .thenReturn(Single.just(message));
        when(mpfS3Helper.copyPresignedUrlsToMPFS3Location(anyList(), anyMap(), anyString(), any(Message.class),
                any(ContextLogger.class)))
                .thenReturn(Completable.complete());
        when(mpfS3Helper.saveMPFMessageToS3(s3StaticMessageCaptor.capture(), anyString()))
                .thenAnswer(invocation -> Single.just(invocation.getArgument(1)));
        when(mpfS3Helper.saveMPFMessageToTransferS3(s3TransferMessageCaptor.capture()))
                .thenAnswer(invocation -> {
                    Message message = invocation.getArgument(0);
                    return Single.fromCallable(() -> MPFS3Helper.generateStaticS3KeyForV2Message(message.getMessageProcessingId(),
                            message.getContext().getHeaders().getContext().getOwnerId(), message.getMessageProcessingStartedTime(),
                            message.getContext().getHeaders().getDataspace()));
                });
        when(mpfS3Helper.putObjectAsBytes(anyString(), any(), eq(S3TypeEnum.TRANSFER)))
                .thenReturn(Completable.complete());
        jsonObjectCaptor = ArgumentCaptor.forClass(JsonObject.class);

        when(mpfS3Helper.getTransactionWorkflowObject(any(Message.class), eq(APP_NAME)))
                .thenReturn(Maybe.just(getTransactionWorkflowObject().get()));
        when(mpfS3Helper.saveTransactionWorkflowObject(any(Message.class), eq(APP_NAME),
                jsonObjectCaptor.capture())).thenReturn(Completable.complete());

        PowerMockito.mockStatic(SchemasRepo.class);
        var mockedSchemaRepo = Mockito.mock(SchemasRepo.class);
        Mockito.when(SchemasRepo.getInstance(any()))
                .thenReturn(mockedSchemaRepo);
        Mockito.when(mockedSchemaRepo.getSchemaForEventAndApp(any(String.class), any()))
                .thenReturn(Maybe.just(TRANSACTION_SCHEMA));

        TransportClientRx clients = mock(TransportClientRx.class);
        EventClientRx eventClient = mock(EventClientRx.class);
        doReturn(clients).when(context).transport();
        doReturn(clients).when(contextImp).transport();
        doReturn(eventClient).when(clients).events();
        mockStatic(MPFPayloadScanner.class);
        MPFPayloadScanner payloadScanner = mock(MPFPayloadScanner.class);
        when(payloadScanner.getPreSignedUrlFields(any(), any())).thenReturn(Single.just(Collections.emptyList()));
        when(MPFPayloadScanner.getInstance()).thenReturn(payloadScanner);
        VertxUtils.getInstance().init(VERTX);
        PowerMockito.when(FeatureToggleClient.check(anyString(), anyBoolean(), any(DnpContextRx.class))).thenReturn(true);
        configurationClient = mock(ConfigurationClient.class);
        when(configurationClient.getValue(anyString(), anyBoolean(), eq(Boolean.class))).thenReturn(false);
        when(configurationClient.getValue(anyString(), anyLong(), eq(Long.class))).thenReturn(DEFAULT_MAX_BACKOFF_IN_SECONDS);
        when(context.configuration()).thenReturn(configurationClient);
        when(WorldviewWorkflowHelper.calculateTransactionProcessingTime(any(), any()))
                .thenReturn(expectedDetails(TransactionProcessStatus.ERROR.value()));
        when(tls3ClientRx.upsert(any(), any(), any(), jsonObjectCaptor.capture(), any()))
                .thenReturn(Single.just(mockWriteResult()));
        when(WorldviewWorkflowHelper.getSubWorkflowAndVersionAndOwner(any(), any(), any(), anyBoolean()))
                .thenReturn(Single.just(Triple.of("", "wfVersion", "ownerId")));
        when(WorldviewWorkflowHelper.getWorkflowData(any(), any(), any(), any()))
                .thenReturn(mockWorkflowBlob(false, false));
        when(WorldviewWorkflowHelper.invokePauseMessageHandler(any(),any(), any())).thenReturn(Completable.complete());

    }

    @Test
    public void testHandleRequestError() {
        long timeBefore = Instant.now().getEpochSecond();
        Map<String, String> args = Maps.newHashMap();
        args.put("key1", "val1");
        args.put("key2", "val2");
        assertNull(intermediateMessageV2.getMessage().getMessageState());
        MPFErrorHandlingUtil.handleMessageError(intermediateMessageV2, intermediateMessageV2.getMessage().getStack(),
                        intermediateMessageV2.getMessage().getContext().getHeaders().getStack(),
                        moduleContext, true,
                        new RetryableException("app.resource.err", args), mpfS3Helper)
                .test()
                .assertValue(val -> val.size() == 1)
                .assertValue(val -> ((Message) val.get(0)).getMessageType()
                        .equals(MPF_DECIDER_ERROR_MESSAGE_TYPE))
                .assertValue(val -> ((Message) val.get(0)).getMessageService()
                        .equals(intermediateMessageV2.getMessage().getStack().get(0).getMessageService()))
                .assertValue(val -> ((Message) val.get(0)).getStack().equals(message.getStack()))
                .assertValue(val -> ((Message) val.get(0)).getContext().getHeaders().getLicensePlate()
                        .equals(message.getContext().getHeaders().getLicensePlate()))
                .assertValue(val -> ((Message) val.get(0)).getContext().getHeaders().getLocalizationCode()
                        .equals(message.getContext().getHeaders().getLocalizationCode()))
                .assertValue(val -> ((Message) val.get(0)).getContext().getHeaders().getPartnerNetworkNodeId()
                        .equals(message.getContext().getHeaders().getPartnerNetworkNodeId()))
                .assertValue(val -> ((Message) val.get(0)).getContext().getHeaders().getContextualOwner()
                        .equals(message.getContext().getHeaders().getContextualOwner()))
                .assertValue(val -> ((Message) val.get(0)).getCurrentRetryCount() == 1)
                .assertValue(val -> ((Message) val.get(0)).getMessageError().getErrorArgs().get("key1").equals("val1"))
                .assertValue(val -> ((Message) val.get(0)).getMessageError().getErrorArgs().get("key2").equals("val2"))
                .assertValue(val -> ((Message) val.get(0)).getMessageError().getTime() > timeBefore)
                .assertValue(val -> ((Message) val.get(0)).getMessageError().isRetryableError())
                // Check that totalMessageSize is not set until copying urls/uploading to s3.
                .assertValue(value -> ((Message) value.get(0)).getTotalMessageSize() == 0L)
                .assertValue(val -> ((Message) val.get(0)).getMessageError().getExceptionClass()
                        .equals("com.tracelink.dnp.api.exceptions.RetryableException"))
                .assertValue(val -> ((Message) val.get(0)).getS3Details().getRequestDetails().getRequestMessageType()
                        .equals(intermediateMessageV2.getMessage().getMessageType()))
                .assertValue(val -> ((Message) val.get(0)).getS3Details().getRequestDetails().getRequestMessageClass()
                        .equals(intermediateMessageV2.getMessage().getMessageClass()))
                .assertValue(val -> ((Message) val.get(0)).getS3Details().getRequestDetails().getRequestMessageService()
                        .equals(intermediateMessageV2.getMessage().getMessageService()))
                .assertValue(val -> ((Message) val.get(0)).getS3Details().getRequestDetails().getRequestPayloadSchemaName()
                        .equals(intermediateMessageV2.getMessage().getPayloadSchemaName()))
                .assertValue(val -> ((Message) val.get(0)).getS3Details().getRequestDetails().getRequestPayload()
                        .equals(intermediateMessageV2.getMessage().getPayload()))
                .assertValue(val -> {
                    Data errorPayloadData = Json.decodeValue(((Message) val.get(0)).getPayload(),
                            EnvironmentManagerMpfErrorPayloadV2.class).get().getData();
                    return errorPayloadData.getMessageProcessingId().equals(message.getMessageProcessingId())
                            && errorPayloadData.getInitiatingMessageService().equals(message.getMessageService())
                            && errorPayloadData.getInitiatingMessageType().equals(message.getMessageType())
                            && errorPayloadData.getMessageProcessingStartedTime().equals(message.getMessageProcessingStartedTime());
                }).assertValue(val -> ((Message) val.get(0)).getS3Details().getChildList().isEmpty());
        verify(mpfS3Helper, times(1)).copyPresignedUrlsToMPFS3Location(anyList(), anyMap(),
                anyString(), any(Message.class), any(ContextLogger.class));

        assertEquals(intermediateMessageV2.getMessage().getMessageState(), MPFMessageState.ERROR);
    }

    @Test
    public void testHandleRequestPreProcessingError() {
        MPFErrorHandlingUtil.handleMessageError(intermediateMessageV2, intermediateMessageV2.getMessage().getStack(),
                        intermediateMessageV2.getMessage().getContext().getHeaders().getStack(),
                        moduleContext, true,
                        new KeyNotFoundException("key not found"), mpfS3Helper, false)
                .test()
                .assertValue(val -> val.size() == 1)
                .assertValue(val -> ((Message) val.get(0)).getMessageType()
                        .equals(MPF_DECIDER_ERROR_MESSAGE_TYPE))
                .assertValue(val -> {
                    Map<String, Object> stack = ((Message) val.get(0)).getContext().getHeaders().getStack();
                    return "local|app-name|MPFTestBaseHelper|app-name:decider:v1|app-name:decider-service:v1"
                            .equals(stack.get((String.valueOf(stack.size() - 1))));
                });
    }

    @Test
    public void testHandleTwrRetryableRequestError() {
        intermediateMessageV2.getMessage().setTransactionObjectId(getTransactionObjectId());
        when(WorldviewWorkflowHelper.calculateTransactionProcessingTime(any(), any()))
                .thenReturn(expectedDetails(TransactionProcessStatus.RETRYING.value()));
        intermediateMessageV2.setContext(contextImp);

        MPFErrorHandlingUtil.handleMessageError(intermediateMessageV2, intermediateMessageV2.getMessage().getStack(),
                        intermediateMessageV2.getMessage().getContext().getHeaders().getStack(),
                        moduleContext, true, new RetryableException("app.resource.err"), mpfS3Helper)
                .test()
                .assertNoErrors();

        JsonObject jsonObject = jsonObjectCaptor.getValue();
        assertEquals(TransactionProcessStatus.RETRYING.toString(),
                jsonObject.at(TRANSACTION_DETAILS, JsonObject.class).getString(PROCESS_STATUS));
        assertTrue(StringUtils.contains(jsonObject.at(TRANSACTION_DETAILS, JsonObject.class)
                .getString(ERROR_MESSAGE),"app.resource.err"));
    }

    @Test
    public void testHandleTwrErrorRequestError() {
        intermediateMessageV2.getMessage().setTransactionObjectId(getTransactionObjectId());
        when(WorldviewWorkflowHelper.calculateTransactionProcessingTime(any(), any()))
                .thenReturn(expectedDetails(TransactionProcessStatus.ERROR.value()));
        intermediateMessageV2.setContext(contextImp);

        JsonObject jsonData = getTransactionWorkflowObject().get();
        JsonObject transactionDetails = jsonData.at(TRANSACTION_DETAILS, JsonObject.class);
        transactionDetails.put(ERROR_MESSAGE, "existing error message");
        transactionDetails.put(PROCESS_STATUS, TransactionProcessStatus.ERROR);

        when(mpfS3Helper.getTransactionWorkflowObject(any(Message.class), anyString())).thenReturn(Maybe.just(jsonData));

        MPFErrorHandlingUtil.handleMessageError(intermediateMessageV2, intermediateMessageV2.getMessage().getStack(),
                        intermediateMessageV2.getMessage().getContext().getHeaders().getStack(),
                        moduleContext, true, new NonRetryableException("app.resource.err"), mpfS3Helper)
                .test()
                .assertNoErrors();

        JsonObject jsonObject = jsonObjectCaptor.getValue();
        assertEquals(TransactionProcessStatus.ERROR.toString(),
                jsonObject.at(TRANSACTION_DETAILS, JsonObject.class).getString(PROCESS_STATUS));
        assertTrue(StringUtils.contains(jsonObject.at(TRANSACTION_DETAILS, JsonObject.class)
                .getString(ERROR_MESSAGE),"existing error message"));
        PowerMockito.verifyStatic(WorldviewWorkflowHelper.class, Mockito.times(0));
        WorldviewWorkflowHelper.invokePauseMessageHandler(any(), any(), any());
    }

    @Test
    public void testHandleTwrRetryableResponseError() {
        responseIntermediateMessageV2.getMessage().setTransactionObjectId(getTransactionObjectId());
        responseIntermediateMessageV2.getMessage().setRetrialConfiguration(new MessageRetrialConfiguration()
                .withMaxRetryCount(3)
                .withParkBackOffInSeconds(10));
        when(WorldviewWorkflowHelper.calculateTransactionProcessingTime(any(), any()))
                .thenReturn(expectedDetails(TransactionProcessStatus.RETRYING.value()));
        when(context.worldview().tls3()).thenReturn(tls3ClientRx);
        when(tls3ClientRx.upsert(any(), any(), any(), jsonObjectCaptor.capture(), any()))
                .thenReturn(Single.just(mockWriteResult()));

        MPFErrorHandlingUtil.handleMessageError(responseIntermediateMessageV2, responseIntermediateMessageV2.getMessage().getStack(),
                        intermediateMessageV2.getMessage().getContext().getHeaders().getStack(),
                        moduleContext, true, new RetryableException("app.resource.err"), mpfS3Helper)
                .test()
                .assertNoErrors();

        JsonObject jsonObject = jsonObjectCaptor.getValue();
        assertEquals(TransactionProcessStatus.RETRYING.toString(),
                jsonObject.at(TRANSACTION_DETAILS, JsonObject.class).getString(PROCESS_STATUS));
        assertTrue(StringUtils.contains(jsonObject.at(TRANSACTION_DETAILS, JsonObject.class)
                .getString(ERROR_MESSAGE),"app.resource.err"));
    }

    @Test
    public void testHandleTwrRetryableRequestErrorNoCaller() {
        intermediateMessageV2.getMessage().setTransactionObjectId(getTransactionObjectId());
        intermediateMessageV2.getMessage().setStack(Collections.emptyList());
        when(context.worldview().tls3()).thenReturn(tls3ClientRx);
        when(tls3ClientRx.upsert(any(), any(), any(), jsonObjectCaptor.capture(), any()))
                .thenReturn(Single.just(mockWriteResult()));
        when(WorldviewWorkflowHelper.calculateTransactionProcessingTime(any(), any()))
                .thenReturn(expectedDetails(TransactionProcessStatus.RETRYING.value()));
        MPFErrorHandlingUtil.handleMessageError(intermediateMessageV2, intermediateMessageV2.getMessage().getStack(),
                        intermediateMessageV2.getMessage().getContext().getHeaders().getStack(),
                        moduleContext, true, new RetryableException("app.resource.err"), mpfS3Helper)
                .test()
                .assertNoErrors();

        JsonObject jsonObject = jsonObjectCaptor.getValue();
        assertEquals(TransactionProcessStatus.RETRYING.toString(),
                jsonObject.at(TRANSACTION_DETAILS, JsonObject.class).getString(PROCESS_STATUS));
        assertTrue(StringUtils.contains(jsonObject.at(TRANSACTION_DETAILS, JsonObject.class)
                .getString(ERROR_MESSAGE),"app.resource.err"));
    }

    @Test
    public void testHandleTwrNonRetryableRequestErrorNoCaller() {
        intermediateMessageV2.getMessage().setTransactionObjectId(getTransactionObjectId());
        intermediateMessageV2.getMessage().setStack(Collections.emptyList());
        intermediateMessageV2.setContext(contextImp);
        MPFErrorHandlingUtil.handleMessageError(intermediateMessageV2, intermediateMessageV2.getMessage().getStack(),
                        intermediateMessageV2.getMessage().getContext().getHeaders().getStack(),
                        moduleContext, true, new NonRetryableException("app.resource.err"), mpfS3Helper)
                .test()
                .assertError(NonRetryableException.class);

        JsonObject jsonObject = jsonObjectCaptor.getValue();
        assertEquals(TransactionProcessStatus.ERROR.toString(),
                jsonObject.at(TRANSACTION_DETAILS, JsonObject.class).getString(PROCESS_STATUS));
        assertTrue(StringUtils.contains(jsonObject.at(TRANSACTION_DETAILS, JsonObject.class)
                .getString(ERROR_MESSAGE),"app.resource.err"));
        PowerMockito.verifyStatic(WorldviewWorkflowHelper.class, Mockito.times(1));
        WorldviewWorkflowHelper.invokePauseMessageHandler(any(), any(), any());
        verify(counter, times(1)).increment();
        verify(timer, atLeastOnce()).record(anyLong(), eq(TimeUnit.MILLISECONDS));
    }

    @Test
    public void testHandleTwrRetryableResponseErrorNoCaller() {
        responseIntermediateMessageV2.getMessage().setTransactionObjectId(getTransactionObjectId());
        responseIntermediateMessageV2.getMessage().setRetrialConfiguration(new MessageRetrialConfiguration()
                .withMaxRetryCount(3)
                .withParkBackOffInSeconds(10));
        when(context.worldview().tls3()).thenReturn(tls3ClientRx);
        when(tls3ClientRx.upsert(any(), any(), any(), jsonObjectCaptor.capture(), any()))
                .thenReturn(Single.just(mockWriteResult()));
        responseIntermediateMessageV2.getMessage().setStack(Collections.emptyList());
        when(WorldviewWorkflowHelper.calculateTransactionProcessingTime(any(), any()))
                .thenReturn(expectedDetails(TransactionProcessStatus.RETRYING.value()));
        MPFErrorHandlingUtil.handleMessageError(responseIntermediateMessageV2, responseIntermediateMessageV2.getMessage().getStack(),
                        intermediateMessageV2.getMessage().getContext().getHeaders().getStack(),
                        moduleContext, true, new RetryableException("app.resource.err"), mpfS3Helper)
                .test()
                .assertNoErrors();

        JsonObject jsonObject = jsonObjectCaptor.getValue();
        assertEquals(TransactionProcessStatus.RETRYING.toString(),
                jsonObject.at(TRANSACTION_DETAILS, JsonObject.class).getString(PROCESS_STATUS));
        assertTrue(StringUtils.contains(jsonObject.at(TRANSACTION_DETAILS, JsonObject.class)
                .getString(ERROR_MESSAGE),"app.resource.err"));

    }

    @Test
    public void testHandleTwrNonRetryableResponseErrorNoCaller() {
        responseIntermediateMessageV2.getMessage().setTransactionObjectId(getTransactionObjectId());
        responseIntermediateMessageV2.getMessage().setRetrialConfiguration(new MessageRetrialConfiguration()
                .withMaxRetryCount(3)
                .withParkBackOffInSeconds(10));
        responseIntermediateMessageV2.getMessage().setStack(Collections.emptyList());
        responseIntermediateMessageV2.setContext(contextImp);
        MPFErrorHandlingUtil.handleMessageError(responseIntermediateMessageV2, responseIntermediateMessageV2.getMessage().getStack(),
                        intermediateMessageV2.getMessage().getContext().getHeaders().getStack(),
                        moduleContext, true, new NonRetryableException("app.resource.err"), mpfS3Helper)
                .test()
                .assertError(NonRetryableException.class);

        JsonObject jsonObject = jsonObjectCaptor.getValue();
        assertEquals(TransactionProcessStatus.ERROR.toString(),
                jsonObject.at(TRANSACTION_DETAILS, JsonObject.class).getString(PROCESS_STATUS));
        assertTrue(StringUtils.contains(jsonObject.at(TRANSACTION_DETAILS, JsonObject.class)
                .getString(ERROR_MESSAGE),"app.resource.err"));
    }

    @Test
    public void testHandleTwrRetryableRequestStatusAlreadyUpdated() {
        intermediateMessageV2.getMessage().setTransactionObjectId(getTransactionObjectId());

        JsonObject jsonObject = getTransactionWorkflowObject().get();
        JsonObject transactionDetails = jsonObject.at(TRANSACTION_DETAILS, JsonObject.class);
        transactionDetails.put(PROCESS_STATUS, TransactionProcessStatus.RETRYING);

        when(mpfS3Helper.getTransactionWorkflowObject(any(Message.class), anyString())).thenReturn(Maybe.just(jsonObject));

        MPFErrorHandlingUtil.handleMessageError(intermediateMessageV2, intermediateMessageV2.getMessage().getStack(),
                        intermediateMessageV2.getMessage().getContext().getHeaders().getStack(),
                        moduleContext, true, new RetryableException("app.resource.err"), mpfS3Helper)
                .test()
                .assertNoErrors();

        verify(mpfS3Helper, never()).saveTransactionWorkflowObject(any(Message.class), anyString(), any(JsonObject.class));
        assertTrue(StringUtils.contains(jsonObject.at(TRANSACTION_DETAILS, JsonObject.class)
                .getString(ERROR_MESSAGE),"app.resource.err"));
    }

    @Test
    public void testHandleTwrRetryableRequestStatusPreservesExistingErrorMessage() {
        intermediateMessageV2.getMessage().setTransactionObjectId(getTransactionObjectId());

        JsonObject jsonObject = getTransactionWorkflowObjectHavingErrorMessage().get();
        JsonObject transactionDetails = jsonObject.at(TRANSACTION_DETAILS, JsonObject.class);
        transactionDetails.put(PROCESS_STATUS, TransactionProcessStatus.RETRYING);

        when(mpfS3Helper.getTransactionWorkflowObject(any(Message.class), anyString())).thenReturn(Maybe.just(jsonObject));

        MPFErrorHandlingUtil.handleMessageError(intermediateMessageV2, intermediateMessageV2.getMessage().getStack(),
                        intermediateMessageV2.getMessage().getContext().getHeaders().getStack(),
                        moduleContext, true, new RetryableException("app.resource.err"), mpfS3Helper)
                .test()
                .assertNoErrors();

        verify(mpfS3Helper, never()).saveTransactionWorkflowObject(any(Message.class), anyString(), any(JsonObject.class));
        assertTrue(StringUtils.contains(jsonObject.at(TRANSACTION_DETAILS, JsonObject.class)
                .getString(ERROR_MESSAGE),"[license-plate] [errorDetails]"));
    }

    @Test
    public void testHandleTwrRetryableRetriesExhaustedError() {
        intermediateMessageV2.getMessage().setTransactionObjectId(getTransactionObjectId());
        intermediateMessageV2.getMessage().setCurrentRetryCount(6);
        intermediateMessageV2.setContext(contextImp);

        MPFErrorHandlingUtil.handleMessageError(intermediateMessageV2, intermediateMessageV2.getMessage().getStack(),
                        intermediateMessageV2.getMessage().getContext().getHeaders().getStack(),
                        moduleContext, true, new RetryableException("app.resource.err"), mpfS3Helper)
                .test()
                .assertNoErrors();

        JsonObject jsonObject = jsonObjectCaptor.getValue();
        assertEquals(TransactionProcessStatus.ERROR.toString(),
                jsonObject.at(TRANSACTION_DETAILS, JsonObject.class).getString(PROCESS_STATUS));
        assertTrue(StringUtils.contains(jsonObject.at(TRANSACTION_DETAILS, JsonObject.class)
                .getString(ERROR_MESSAGE),"app.resource.err"));
        PowerMockito.verifyStatic(WorldviewWorkflowHelper.class, Mockito.times(1));
        WorldviewWorkflowHelper.invokePauseMessageHandler(any(), any(), any());
        verify(counter, times(1)).increment();
        verify(timer, atLeastOnce()).record(anyLong(), eq(TimeUnit.MILLISECONDS));
    }

    @Test
    public void testHandleTwrNonRetryableRequestError() {
//        message = MPFBaseUtil.createMockTransactionMessage(contextLogger);
//        intermediateMessageV2 = new MPFIntermediateMessageV2(message, contextReqs)
//                .withContextLogger(contextLogger);
        intermediateMessageV2.getMessage().setTransactionObjectId(getTransactionObjectId());
        intermediateMessageV2.setContext(contextImp);

        MPFErrorHandlingUtil.handleMessageError(intermediateMessageV2, intermediateMessageV2.getMessage().getStack(),
                        intermediateMessageV2.getMessage().getContext().getHeaders().getStack(),
                        moduleContext, true, new NonRetryableException("app.resource.err"), mpfS3Helper)
                .test()
                .assertNoErrors();

        JsonObject jsonObject = jsonObjectCaptor.getValue();
        assertEquals(TransactionProcessStatus.ERROR.toString(),
                jsonObject.at(TRANSACTION_DETAILS, JsonObject.class).getString(PROCESS_STATUS));
        assertTrue(StringUtils.contains(jsonObject.at(TRANSACTION_DETAILS, JsonObject.class)
                .getString(ERROR_MESSAGE),"app.resource.err"));
        PowerMockito.verifyStatic(WorldviewWorkflowHelper.class, Mockito.times(1));
        WorldviewWorkflowHelper.invokePauseMessageHandler(any(), any(), any());
        verify(counter, times(1)).increment();
        verify(timer, atLeastOnce()).record(anyLong(), eq(TimeUnit.MILLISECONDS));
    }

    @Test
    @DisplayName("Sets wasTransactionInErrorState=true when previous state was ERROR and transactionObjectId is null")
    public void setsWasTransactionInErrorStateTrueWhenPreviouslyInErrorAndIdIsNull() {
        intermediateMessageV2.getMessage().setTransactionObjectId(null);
        intermediateMessageV2.setContext(contextImp);

        TestObserver<List<MPFPayloadBase>> msgList = MPFErrorHandlingUtil.handleMessageError(intermediateMessageV2, intermediateMessageV2.getMessage().getStack(),
                        intermediateMessageV2.getMessage().getContext().getHeaders().getStack(),
                        moduleContext, true, new NonRetryableException("app.resource.err"), mpfS3Helper)
                .test()
                .assertNoErrors();

        List<MPFPayloadBase> values = msgList.values().get(0);
        assertFalse(values.isEmpty());
        Message outgoingMsg = (Message) values.get(0);
        JsonObject payload = JsonObject.fromJson(
                outgoingMsg.getPayload()).get();
        JsonObject initialPayload = JsonObject.fromJson(payload.getJsonObject("data").getString("initiatingPayload")).get();
        assertEquals(true, initialPayload.getBoolean(WAS_TRANSACTION_IN_ERROR_STATE));


        PowerMockito.verifyStatic(WorldviewWorkflowHelper.class, Mockito.times(0));
        WorldviewWorkflowHelper.invokePauseMessageHandler(any(), any(), any());
    }

    @Test
    public void testHandleTwrNonRetryableRequestErrorCalTransactionProcessingTime() {
        intermediateMessageV2.getMessage().setTransactionObjectId(getTransactionObjectId());
        intermediateMessageV2.setContext(contextImp);

        MPFErrorHandlingUtil.handleMessageError(intermediateMessageV2, intermediateMessageV2.getMessage().getStack(),
                        intermediateMessageV2.getMessage().getContext().getHeaders().getStack(),
                        moduleContext, true, new NonRetryableException("app.resource.err"), mpfS3Helper)
                .test()
                .assertNoErrors();

        JsonObject jsonObject = jsonObjectCaptor.getValue();
        assertEquals(TransactionProcessStatus.ERROR.toString(),
                jsonObject.at(TRANSACTION_DETAILS, JsonObject.class).getString(PROCESS_STATUS));
        assertTrue(StringUtils.contains(jsonObject.at(TRANSACTION_DETAILS, JsonObject.class)
                .getString(ERROR_MESSAGE),"app.resource.err"));
        assertTrue(jsonObject.at(TRANSACTION_DETAILS, JsonObject.class)
                .getLong(JsonAttributes.TRANSACTION_PAUSED_START_TIME) == 200L);
        assertTrue(jsonObject.at(TRANSACTION_DETAILS, JsonObject.class)
                .getLong(JsonAttributes.TRANSACTION_PROCESSING_DURATION) == 100L);
        assertTrue(jsonObject.at(TRANSACTION_DETAILS, JsonObject.class)
                .getLong(JsonAttributes.TRANSACTION_PROCESSING_START_TIME) == 100L);
        assertTrue(jsonObject.at(TRANSACTION_DETAILS, JsonObject.class)
                .getLong(JsonAttributes.TRANSACTION_PAUSED_DURATION) == 200L);

        PowerMockito.verifyStatic(WorldviewWorkflowHelper.class, Mockito.times(1));
        WorldviewWorkflowHelper.invokePauseMessageHandler(any(), any(), any());
        verify(counter, times(1)).increment();
        verify(timer, atLeastOnce()).record(anyLong(), eq(TimeUnit.MILLISECONDS));
    }

    @Test
    public void testHandleTwrNonRetryableRequestErrorCalIsResponseSentSet() {
        intermediateMessageV2.getMessage().setTransactionObjectId(getTransactionObjectId());
        intermediateMessageV2.setContext(contextImp);

        MPFErrorHandlingUtil.handleMessageError(intermediateMessageV2, intermediateMessageV2.getMessage().getStack(),
                        intermediateMessageV2.getMessage().getContext().getHeaders().getStack(),
                        moduleContext, true, new NonRetryableException("app.resource.err"), mpfS3Helper)
                .test()
                .assertNoErrors();

        JsonObject jsonObject = jsonObjectCaptor.getValue();
        assertEquals(TransactionProcessStatus.ERROR.toString(),
                jsonObject.at(TRANSACTION_DETAILS, JsonObject.class).getString(PROCESS_STATUS));
        assertTrue(StringUtils.contains(jsonObject.at(TRANSACTION_DETAILS, JsonObject.class)
                .getString(ERROR_MESSAGE),"app.resource.err"));
        assertTrue(jsonObject.at(TRANSACTION_DETAILS, JsonObject.class)
                .getLong(JsonAttributes.TRANSACTION_PAUSED_START_TIME) == 200L);
        assertTrue(jsonObject.at(TRANSACTION_DETAILS, JsonObject.class)
                .getLong(JsonAttributes.TRANSACTION_PROCESSING_DURATION) == 100L);
        assertTrue(jsonObject.at(TRANSACTION_DETAILS, JsonObject.class)
                .getLong(JsonAttributes.TRANSACTION_PROCESSING_START_TIME) == 100L);
        assertTrue(jsonObject.at(TRANSACTION_DETAILS, JsonObject.class)
                .getLong(JsonAttributes.TRANSACTION_PAUSED_DURATION) == 200L);
        assertTrue(jsonObject.at(TRANSACTION_DETAILS, JsonObject.class)
                .getBoolean(JsonAttributes.IS_RESPONSE_SENT).equals(Boolean.TRUE));

        PowerMockito.verifyStatic(WorldviewWorkflowHelper.class, Mockito.times(1));
        WorldviewWorkflowHelper.invokePauseMessageHandler(any(), any(), any());
        verify(counter, times(1)).increment();
        verify(timer, atLeastOnce()).record(anyLong(), eq(TimeUnit.MILLISECONDS));
    }

    @Test
    public void testHandleTwrNonRetryableErrorFactPublish() {
        setupContextJs();
        intermediateMessageV2.getMessage().setTransactionObjectId(getTransactionObjectId());
        intermediateMessageV2.setContext(contextImp);
        MPFErrorHandlingUtil.handleMessageError(intermediateMessageV2, intermediateMessageV2.getMessage().getStack(),
                        intermediateMessageV2.getMessage().getContext().getHeaders().getStack(),
                        moduleContext, true, new NonRetryableException("app.resource.err"), mpfS3Helper)
                .test()
                .assertNoErrors();

        JsonObject jsonObject = jsonObjectCaptor.getValue();
        assertEquals(TransactionProcessStatus.ERROR.toString(),
                jsonObject.at(TRANSACTION_DETAILS, JsonObject.class).getString(PROCESS_STATUS));
        assertTrue(StringUtils.contains(jsonObject.at(TRANSACTION_DETAILS, JsonObject.class)
                .getString(ERROR_MESSAGE),"app.resource.err"));

        PowerMockito.verifyStatic(WorldviewWorkflowHelper.class, Mockito.times(1));
        WorldviewWorkflowHelper.invokePauseMessageHandler(any(), any(), any());
        verify(counter, times(1)).increment();
        verify(timer, atLeastOnce()).record(anyLong(), eq(TimeUnit.MILLISECONDS));
    }


    @Test
    public void testHandleTwrObjectNotFound() {
        intermediateMessageV2.getMessage().setTransactionObjectId(getTransactionObjectId());

        when(mpfS3Helper.getTransactionWorkflowObject(any(Message.class), eq(APP_NAME)))
                .thenReturn(Maybe.empty());

        MPFErrorHandlingUtil.handleMessageError(intermediateMessageV2, intermediateMessageV2.getMessage().getStack(),
                        intermediateMessageV2.getMessage().getContext().getHeaders().getStack(),
                        moduleContext, true, new NonRetryableException("app.resource.err"), mpfS3Helper)
                .test()
                .assertNoErrors();

        verify(mpfS3Helper, never()).saveTransactionWorkflowObject(any(Message.class), anyString(), any(JsonObject.class));
    }

    @Test
    public void testHandleTwrJsonError() {
        intermediateMessageV2.getMessage().setTransactionObjectId(getTransactionObjectId());
        intermediateMessageV2.setContext(contextImp);

        MPFErrorHandlingUtil.handleMessageError(intermediateMessageV2, intermediateMessageV2.getMessage().getStack(),
                        intermediateMessageV2.getMessage().getContext().getHeaders().getStack(),
                        moduleContext, true, new NonRetryableException("app.resource.err"), mpfS3Helper)
                .test()
                .assertNoErrors();

        verify(mpfS3Helper, never()).saveTransactionWorkflowObject(any(Message.class), anyString(), any(JsonObject.class));
    }

    @Test
    public void testHandleGetTwrError() {
        intermediateMessageV2.getMessage().setTransactionObjectId(getTransactionObjectId());

        when(mpfS3Helper.getTransactionWorkflowObject(any(Message.class), eq(APP_NAME)))
                .thenReturn(Maybe.error(new RuntimeException()));

        MPFErrorHandlingUtil.handleMessageError(intermediateMessageV2, intermediateMessageV2.getMessage().getStack(),
                        intermediateMessageV2.getMessage().getContext().getHeaders().getStack(),
                        moduleContext, true, new NonRetryableException("app.resource.err"), mpfS3Helper)
                .test()
                .assertError(MPFPostProcessingException.class);

        verify(mpfS3Helper, never()).saveTransactionWorkflowObject(any(Message.class), anyString(), any(JsonObject.class));
    }

    @Test
    public void testHandleErrorKafkaMessage() {
        MPFErrorHandlingUtil.handleMessageError(kafkaIntermediateMessage, kafkaMessage.getStack(),
                        intermediateMessageV2.getMessage().getContext().getHeaders().getStack(),
                        moduleContext, true,
                        new MPFMessageTooLargeException("Too large"), mpfS3Helper)
                .test()
                .assertError(MPFMessageTooLargeException.class);
        verify(mpfS3Helper, never()).getAndDecodeS3File(anyString(), any(ContextLogger.class));
    }

    @Test
    public void testHandleWaitCyclesErrorKafkaMessage() {
        MPFErrorHandlingUtil.handleMessageError(kafkaIntermediateMessage, kafkaMessage.getStack(),
                        intermediateMessageV2.getMessage().getContext().getHeaders().getStack(),
                        moduleContext, true,
                        new MPFMaxWaitCyclesExceededException("Too many wait cycles"), mpfS3Helper)
                .test()
                .assertError(MPFMaxWaitCyclesExceededException.class);
        verify(mpfS3Helper, never()).getAndDecodeS3File(anyString(), any(ContextLogger.class));
    }

    @Test
    public void testHandleErrorKafkaResponseMessage() {
        Message responseKafkaMessage = responseMessage.clone();
        responseKafkaMessage.setPayload(null);
        responseKafkaMessage.setS3Details(null);
        responseKafkaMessage.getContext().getHeaders().setStack(trimStack(contextLogger,
                responseKafkaMessage.getContext().getHeaders().getStack()));
        responseKafkaMessage.getContext().getHeaders().getContext().setAuthzToken(null);
        MPFIntermediateMessageV2 kafkaIntermediateResponseMessage =
                new MPFIntermediateMessageV2(responseKafkaMessage, contextReqs).withContextLogger(contextLogger);
        MPFErrorHandlingUtil.handleMessageError(kafkaIntermediateResponseMessage, responseKafkaMessage.getStack(),
                        intermediateMessageV2.getMessage().getContext().getHeaders().getStack(),
                        moduleContext, true,
                        new MPFMessageTooLargeException("Too large"), mpfS3Helper)
                .test()
                .assertError(MPFMessageTooLargeException.class);
        verify(mpfS3Helper, never()).getAndDecodeS3File(anyString(), any(ContextLogger.class));
    }

    @Test
    public void testHandleTooLargeErrorFullKafkaMessage() {
        MPFErrorHandlingUtil.handleMessageError(intermediateMessageV2, message.getStack(),
                        intermediateMessageV2.getMessage().getContext().getHeaders().getStack(),
                        moduleContext, true,
                        new MPFMessageTooLargeException("Too large"), mpfS3Helper)
                .test()
                .assertValue(val -> val.size() == 1)
                .assertValue(val -> ((Message) val.get(0)).getMessageType().equals(MPF_DECIDER_ERROR_MESSAGE_TYPE))
                .assertValue(val -> ((Message) val.get(0)).getMessageService()
                        .equals(intermediateMessageV2.getMessage().getStack().get(0).getMessageService()))
                .assertValue(val -> ((Message) val.get(0)).getMessageError().getExceptionClass()
                        .equals(MPFMessageTooLargeException.class.getCanonicalName()))
                .assertValue(val -> {
                    Data errorPayloadData = Json.decodeValue(((Message) val.get(0)).getPayload(),
                            EnvironmentManagerMpfErrorPayloadV2.class).get().getData();
                    return errorPayloadData.getMessageProcessingId().equals(message.getMessageProcessingId())
                            && errorPayloadData.getInitiatingMessageService().equals(message.getMessageService())
                            && errorPayloadData.getInitiatingMessageType().equals(message.getMessageType())
                            && errorPayloadData.getMessageProcessingStartedTime().equals(message.getMessageProcessingStartedTime());
                }).assertValue(val -> ((Message) val.get(0)).getS3Details().getChildList().isEmpty());
        verify(mpfS3Helper, never()).getAndDecodeS3File(anyString(), any(ContextLogger.class));
    }

    @Test
    public void testHandleWaitCyclesErrorFullKafkaMessage() {
        MPFErrorHandlingUtil.handleMessageError(intermediateMessageV2, message.getStack(),
                        intermediateMessageV2.getMessage().getContext().getHeaders().getStack(),
                        moduleContext, true,
                        new MPFMaxWaitCyclesExceededException("Too many wait cycles"), mpfS3Helper)
                .test()
                .assertValue(val -> val.size() == 1)
                .assertValue(val -> ((Message) val.get(0)).getMessageType().equals(MPF_DECIDER_ERROR_MESSAGE_TYPE))
                .assertValue(val -> ((Message) val.get(0)).getMessageService()
                        .equals(intermediateMessageV2.getMessage().getStack().get(0).getMessageService()))
                .assertValue(val -> ((Message) val.get(0)).getMessageError().getExceptionClass()
                        .equals(MPFMaxWaitCyclesExceededException.class.getCanonicalName()))
                .assertValue(val -> {
                    Data errorPayloadData = Json.decodeValue(((Message) val.get(0)).getPayload(),
                            EnvironmentManagerMpfErrorPayloadV2.class).get().getData();
                    return errorPayloadData.getMessageProcessingId().equals(message.getMessageProcessingId())
                            && errorPayloadData.getInitiatingMessageService().equals(message.getMessageService())
                            && errorPayloadData.getInitiatingMessageType().equals(message.getMessageType())
                            && errorPayloadData.getMessageProcessingStartedTime().equals(message.getMessageProcessingStartedTime());
                }).assertValue(val -> ((Message) val.get(0)).getS3Details().getChildList().isEmpty());
        verify(mpfS3Helper, never()).getAndDecodeS3File(anyString(), any(ContextLogger.class));
    }

    @Test
    public void testHandleTooLargeErrorFullKafkaResponseMessage() {
        MessageStackEntry parentStackEntry = responseMessage.getStack().get(1);
        MPFErrorHandlingUtil.handleMessageError(responseIntermediateMessageV2, responseMessage.getStack(),
                        intermediateMessageV2.getMessage().getContext().getHeaders().getStack(),
                        moduleContext, true,
                        new MPFMessageTooLargeException("Too large"), mpfS3Helper)
                .test()
                .assertValue(val -> val.size() == 1)
                .assertValue(val -> ((Message) val.get(0)).getMessageType().equals(MPF_DECIDER_ERROR_MESSAGE_TYPE))
                .assertValue(val -> ((Message) val.get(0)).getMessageService()
                        .equals(responseMessage.getStack().get(0).getMessageService()))
                .assertValue(val -> ((Message) val.get(0)).getMessageError().getExceptionClass()
                        .equals(MPFMessageTooLargeException.class.getCanonicalName()))
                .assertValue(val -> {
                    Data errorPayloadData = Json.decodeValue(((Message) val.get(0)).getPayload(),
                            EnvironmentManagerMpfErrorPayloadV2.class).get().getData();
                    return errorPayloadData.getMessageProcessingId().equals(parentStackEntry.getMessageProcessingId())
                            && errorPayloadData.getInitiatingMessageService().equals(parentStackEntry.getMessageService())
                            && errorPayloadData.getInitiatingMessageType().equals(parentStackEntry.getMessageType())
                            && errorPayloadData.getMessageProcessingStartedTime().equals(parentStackEntry.getMessageProcessingStartedTime());
                }).assertValue(val -> ((Message) val.get(0)).getS3Details().getChildList()
                        .equals(parentDeciderMessage.getS3Details().getChildList()))
                .assertValue(val -> ((Message) val.get(0)).getS3Details().getHistory()
                        .equals(parentDeciderMessage.getS3Details().getHistory()));
        verify(mpfS3Helper, never()).getAndDecodeS3File(anyString(), any(ContextLogger.class));
    }

    @Test
    public void testHandleErrorKafkaMessageNullStacks() {
        kafkaMessage.setStack(null);
        kafkaMessage.getContext().getHeaders().setStack(null);
        kafkaMessage.setRetrialConfiguration(null);
        // if message stack isn't available (published on old kernel) won't be able to send response, so send to dlq.
        MPFErrorHandlingUtil.handleMessageError(kafkaIntermediateMessage, kafkaMessage.getStack(),
                        intermediateMessageV2.getMessage().getContext().getHeaders().getStack(),
                        moduleContext, true,
                        new MPFMaxWaitCyclesExceededException("Too large"), mpfS3Helper)
                .test()
                .assertError(MPFMaxWaitCyclesExceededException.class);
    }

    @Test
    public void testHandleErrorNoMessage() {
        String npe = NullPointerException.class.getSimpleName();
        MPFErrorHandlingUtil.handleMessageError(intermediateMessageV2, intermediateMessageV2.getMessage().getStack(),
                        intermediateMessageV2.getMessage().getContext().getHeaders().getStack(),
                        moduleContext, true,
                        new NullPointerException(), mpfS3Helper)
                .test()
                .assertValue(val -> val.size() == 1)
                .assertValue(val -> ((Message) val.get(0)).getMessageType()
                        .equals(MPF_DECIDER_ERROR_MESSAGE_TYPE))
                .assertValue(val -> ((Message) val.get(0)).getMessageService()
                        .equals(intermediateMessageV2.getMessage().getStack().get(0).getMessageService()))
                .assertValue(val -> ((Message) val.get(0)).getMessageError().getExceptionClass()
                        .equals(NullPointerException.class.getCanonicalName()))
                .assertValue(val -> npe.equals(((Message) val.get(0)).getMessageError()
                        .getErrorMessage()))
                .assertValue(val -> {
                    Data errorPayloadData = Json.decodeValue(((Message) val.get(0)).getPayload(),
                            EnvironmentManagerMpfErrorPayloadV2.class).get().getData();
                    return errorPayloadData.getMessageProcessingId().equals(message.getMessageProcessingId())
                            && errorPayloadData.getInitiatingMessageService().equals(message.getMessageService())
                            && errorPayloadData.getInitiatingMessageType().equals(message.getMessageType())
                            && errorPayloadData.getMessageProcessingStartedTime().equals(message.getMessageProcessingStartedTime())
                            && npe.equals(errorPayloadData.getErrorMessage());
                }).assertValue(val -> ((Message) val.get(0)).getS3Details().getChildList().isEmpty());
    }

    @Test
    public void testHandleErrorWithMessage() {
        String errorMsg = "Error Message";
        MPFErrorHandlingUtil.handleMessageError(intermediateMessageV2, intermediateMessageV2.getMessage().getStack(),
                        intermediateMessageV2.getMessage().getContext().getHeaders().getStack(),
                        moduleContext, true,
                        new NullPointerException(errorMsg), mpfS3Helper)
                .test()
                .assertValue(val -> val.size() == 1)
                .assertValue(val -> ((Message) val.get(0)).getMessageType()
                        .equals(MPF_DECIDER_ERROR_MESSAGE_TYPE))
                .assertValue(val -> ((Message) val.get(0)).getMessageService()
                        .equals(intermediateMessageV2.getMessage().getStack().get(0).getMessageService()))
                .assertValue(val -> ((Message) val.get(0)).getMessageError().getExceptionClass()
                        .equals(NullPointerException.class.getCanonicalName()))
                .assertValue(val -> errorMsg.equals(((Message) val.get(0)).getMessageError()
                        .getErrorMessage()))
                .assertValue(val -> {
                    Data errorPayloadData = Json.decodeValue(((Message) val.get(0)).getPayload(),
                            EnvironmentManagerMpfErrorPayloadV2.class).get().getData();
                    return errorPayloadData.getMessageProcessingId().equals(message.getMessageProcessingId())
                            && errorPayloadData.getInitiatingMessageService().equals(message.getMessageService())
                            && errorPayloadData.getInitiatingMessageType().equals(message.getMessageType())
                            && errorPayloadData.getMessageProcessingStartedTime().equals(message.getMessageProcessingStartedTime())
                            && errorMsg.equals(errorPayloadData.getErrorMessage());
                }).assertValue(val -> ((Message) val.get(0)).getS3Details().getChildList().isEmpty());
    }

    @Test
    public void testHandleErrorNoUpdatedHeader() {
        String errorMsg = "Error Message";
        intermediateMessageV2.setUpdatedHeader(null);
        MPFErrorHandlingUtil.handleMessageError(intermediateMessageV2, intermediateMessageV2.getMessage().getStack(),
                        intermediateMessageV2.getMessage().getContext().getHeaders().getStack(),
                        moduleContext, true,
                        new NullPointerException(errorMsg), mpfS3Helper)
                .test()
                .assertValue(val -> val.size() == 1)
                .assertValue(val -> ((Message) val.get(0)).getMessageType()
                        .equals(MPF_DECIDER_ERROR_MESSAGE_TYPE))
                .assertValue(val -> ((Message) val.get(0)).getMessageService()
                        .equals(intermediateMessageV2.getMessage().getStack().get(0).getMessageService()))
                .assertValue(val -> ((Message) val.get(0)).getMessageError().getExceptionClass()
                        .equals(NullPointerException.class.getCanonicalName()))
                .assertValue(val -> errorMsg.equals(((Message) val.get(0)).getMessageError()
                        .getErrorMessage()))
                .assertValue(val -> {
                    Data errorPayloadData = Json.decodeValue(((Message) val.get(0)).getPayload(),
                            EnvironmentManagerMpfErrorPayloadV2.class).get().getData();
                    return errorPayloadData.getMessageProcessingId().equals(message.getMessageProcessingId())
                            && errorPayloadData.getInitiatingMessageService().equals(message.getMessageService())
                            && errorPayloadData.getInitiatingMessageType().equals(message.getMessageType())
                            && errorPayloadData.getMessageProcessingStartedTime().equals(message.getMessageProcessingStartedTime())
                            && errorMsg.equals(errorPayloadData.getErrorMessage());
                }).assertValue(val -> ((Message) val.get(0)).getS3Details().getChildList().isEmpty());
    }

    @Test
    public void testHandleRequestErrorFailToInitContext() {
        long timeBefore = Instant.now().getEpochSecond();
        Map<String, String> args = Maps.newHashMap();
        args.put("key1", "val1");
        args.put("key2", "val2");
        intermediateMessageV2.setContext(null);
        MPFErrorHandlingUtil.handleMessageError(intermediateMessageV2, intermediateMessageV2.getMessage().getStack(),
                        intermediateMessageV2.getMessage().getContext().getHeaders().getStack(),
                        moduleContext, true,
                        new RetryableException("app.resource.err", args), mpfS3Helper)
                .test()
                .assertValue(val -> val.size() == 1)
                .assertValue(val -> ((Message) val.get(0)).getMessageType()
                        .equals(MPF_DECIDER_ERROR_MESSAGE_TYPE))
                .assertValue(val -> ((Message) val.get(0)).getMessageService()
                        .equals(intermediateMessageV2.getMessage().getStack().get(0).getMessageService()))
                .assertValue(val -> ((Message) val.get(0)).getStack().equals(message.getStack()))
                .assertValue(val -> ((Message) val.get(0)).getContext().getHeaders().getLicensePlate()
                        .equals(message.getContext().getHeaders().getLicensePlate()))
                .assertValue(val -> ((Message) val.get(0)).getContext().getHeaders().getLocalizationCode()
                        .equals(message.getContext().getHeaders().getLocalizationCode()))
                .assertValue(val -> ((Message) val.get(0)).getContext().getHeaders().getPartnerNetworkNodeId()
                        .equals(message.getContext().getHeaders().getPartnerNetworkNodeId()))
                .assertValue(val -> ((Message) val.get(0)).getContext().getHeaders().getContextualOwner()
                        .equals(message.getContext().getHeaders().getContextualOwner()))
                .assertValue(val -> ((Message) val.get(0)).getCurrentRetryCount() == 1)
                .assertValue(val -> ((Message) val.get(0)).getMessageError().getErrorArgs().get("key1").equals("val1"))
                .assertValue(val -> ((Message) val.get(0)).getMessageError().getErrorArgs().get("key2").equals("val2"))
                .assertValue(val -> ((Message) val.get(0)).getMessageError().getTime() > timeBefore)
                .assertValue(val -> ((Message) val.get(0)).getMessageError().isRetryableError())
                .assertValue(val -> ((Message) val.get(0)).getMessageError().getExceptionClass()
                        .equals("com.tracelink.dnp.api.exceptions.RetryableException"))
                .assertValue(val -> ((Message) val.get(0)).getS3Details().getRequestDetails().getRequestMessageType()
                        .equals(intermediateMessageV2.getMessage().getMessageType()))
                .assertValue(val -> ((Message) val.get(0)).getS3Details().getRequestDetails().getRequestMessageClass()
                        .equals(intermediateMessageV2.getMessage().getMessageClass()))
                .assertValue(val -> ((Message) val.get(0)).getS3Details().getRequestDetails().getRequestMessageService()
                        .equals(intermediateMessageV2.getMessage().getMessageService()))
                .assertValue(val -> ((Message) val.get(0)).getS3Details().getRequestDetails().getRequestPayloadSchemaName()
                        .equals(intermediateMessageV2.getMessage().getPayloadSchemaName()))
                .assertValue(val -> ((Message) val.get(0)).getS3Details().getRequestDetails().getRequestPayload()
                        .equals(intermediateMessageV2.getMessage().getPayload()))
                .assertValue(val -> {
                    Data errorPayloadData = Json.decodeValue(((Message) val.get(0)).getPayload(),
                            EnvironmentManagerMpfErrorPayloadV2.class).get().getData();
                    return errorPayloadData.getMessageProcessingId().equals(message.getMessageProcessingId())
                            && errorPayloadData.getInitiatingMessageService().equals(message.getMessageService())
                            && errorPayloadData.getInitiatingMessageType().equals(message.getMessageType())
                            && errorPayloadData.getMessageProcessingStartedTime().equals(message.getMessageProcessingStartedTime());
                }).assertValue(val -> ((Message) val.get(0)).getS3Details().getChildList().isEmpty());
        verify(mpfS3Helper, times(0)).copyPresignedUrlsToMPFS3Location(anyList(), anyMap(),
                anyString(), any(Message.class), any(ContextLogger.class));
    }

    /**
     * Validate that if partition group is specified on the intermediate message, it is carried over to the error
     * payload.  This is to enforce the requirement that
     */
    @Test
    public void testHandleRequestErrorWithPartitionGroup() {
        long timeBefore = Instant.now().getEpochSecond();
        Map<String, String> args = Maps.newHashMap();
        args.put("key1", "val1");
        args.put("key2", "val2");
        intermediateMessageV2.getMessage().withPartitionGroupConfiguration(
                new PartitionGroupConfiguration().withPartitionGroupName("TestPartition")
                        .withResponsePartitionGroupName(PARENT_PARTITION_GROUP_NAME)
                        .withResponsePartitionKey(PARENT_PARTITION_KEY)
        );
        MPFErrorHandlingUtil.handleMessageError(intermediateMessageV2, intermediateMessageV2.getMessage().getStack(),
                        intermediateMessageV2.getMessage().getContext().getHeaders().getStack(),
                        moduleContext, true,
                        new RetryableException("app.resource.err", args), mpfS3Helper)
                .test()
                .assertValue(val -> val.size() == 1)
                .assertValue(val -> ((Message) val.get(0)).getMessageType()
                        .equals(MPF_DECIDER_ERROR_MESSAGE_TYPE))
                .assertValue(val -> ((Message) val.get(0)).getMessageService()
                        .equals(intermediateMessageV2.getMessage().getStack().get(0).getMessageService()))
                .assertValue(val -> ((Message) val.get(0)).getStack().equals(message.getStack()))
                .assertValue(val -> ((Message) val.get(0)).getContext().getHeaders().getLicensePlate()
                        .equals(message.getContext().getHeaders().getLicensePlate()))
                .assertValue(val -> ((Message) val.get(0)).getContext().getHeaders().getLocalizationCode()
                        .equals(message.getContext().getHeaders().getLocalizationCode()))
                .assertValue(val -> ((Message) val.get(0)).getContext().getHeaders().getPartnerNetworkNodeId()
                        .equals(message.getContext().getHeaders().getPartnerNetworkNodeId()))
                .assertValue(val -> ((Message) val.get(0)).getContext().getHeaders().getContextualOwner()
                        .equals(message.getContext().getHeaders().getContextualOwner()))
                .assertValue(val -> ((Message) val.get(0)).getCurrentRetryCount() == 1)
                .assertValue(val -> ((Message) val.get(0)).getMessageError().getErrorArgs().get("key1").equals("val1"))
                .assertValue(val -> ((Message) val.get(0)).getMessageError().getErrorArgs().get("key2").equals("val2"))
                .assertValue(val -> ((Message) val.get(0)).getMessageError().getTime() > timeBefore)
                .assertValue(val -> ((Message) val.get(0)).getMessageError().isRetryableError())
                .assertValue(val -> ((Message) val.get(0)).getMessageError().getExceptionClass()
                        .equals("com.tracelink.dnp.api.exceptions.RetryableException"))
                .assertValue(val -> ((Message) val.get(0)).getS3Details().getRequestDetails().getRequestMessageType()
                        .equals(intermediateMessageV2.getMessage().getMessageType()))
                .assertValue(val -> ((Message) val.get(0)).getS3Details().getRequestDetails().getRequestMessageClass()
                        .equals(intermediateMessageV2.getMessage().getMessageClass()))
                .assertValue(val -> ((Message) val.get(0)).getS3Details().getRequestDetails().getRequestMessageService()
                        .equals(intermediateMessageV2.getMessage().getMessageService()))
                .assertValue(val -> ((Message) val.get(0)).getS3Details().getRequestDetails().getRequestPayloadSchemaName()
                        .equals(intermediateMessageV2.getMessage().getPayloadSchemaName()))
                .assertValue(val -> ((Message) val.get(0)).getS3Details().getRequestDetails().getRequestPayload()
                        .equals(intermediateMessageV2.getMessage().getPayload()))
                .assertValue(val -> ((Message) val.get(0)).getPartitionGroupConfiguration().getPartitionKey()
                        .equals(PARENT_PARTITION_KEY))
                .assertValue(val -> ((Message) val.get(0)).getPartitionGroupConfiguration().getPartitionGroupName()
                        .equals(PARENT_PARTITION_GROUP_NAME))
                .assertValue(val -> {
                    com.tracelink.dnp.pojos.environmentmanager.mpferrorpayloadv2.Data errorPayloadData =
                            Json.decodeValue(((Message) val.get(0)).getPayload(),
                                    EnvironmentManagerMpfErrorPayloadV2.class).get().getData();
                    return errorPayloadData.getMessageProcessingId().equals(message.getMessageProcessingId())
                            && errorPayloadData.getInitiatingMessageService().equals(message.getMessageService())
                            && errorPayloadData.getInitiatingMessageType().equals(message.getMessageType())
                            && errorPayloadData.getMessageProcessingStartedTime().equals(message.getMessageProcessingStartedTime())
                            && errorPayloadData.getInitiatingPartitionGroup().equals("TestPartition");
                }).assertValue(val -> ((Message) val.get(0)).getS3Details().getChildList().isEmpty());
        verify(mpfS3Helper, times(1)).copyPresignedUrlsToMPFS3Location(anyList(), anyMap(),
                anyString(), any(Message.class), any(ContextLogger.class));
    }

    @Test
    public void testHandleMultiRegionRequestError() {
        long timeBefore = Instant.now().getEpochSecond();
        MessageUtils.getLatestMessageStackEntry(message).setOriginatingTLRegion(OTHER_REGION);
        Map<String, String> args = Maps.newHashMap();
        args.put("key1", "val1");
        args.put("key2", "val2");
        MPFErrorHandlingUtil.handleMessageError(intermediateMessageV2, intermediateMessageV2.getMessage().getStack(),
                        intermediateMessageV2.getMessage().getContext().getHeaders().getStack(),
                        moduleContext, true,
                        new RetryableException("app.resource.err", args), mpfS3Helper)
                .test()
                .assertValue(val -> val.size() == 1)
                .assertValue(val -> ((Message) val.get(0)).getMessageType()
                        .equals(GlobalConstants.FORWARDING_OUTBOUND_REQUEST_MESSAGE_TYPE))
                .assertValue(val -> ((Message) val.get(0)).getMessageService()
                        .equals(FORWARDING_OUTBOUND_REQUEST_MESSAGE_SERVICE))
                .assertValue(value -> CURRENT_TL_REGION
                        .equals(((Message) value.get(0)).getDestinationTLRegion()))
                .assertValue(value -> CURRENT_TL_REGION
                        .equals(((Message) value.get(0)).getOriginatingTLRegion()))
                .assertValue(value -> OTHER_REGION.equals(MPFBaseUtil
                        .decodeOutboundAppS3Message(((Message) value.get(0)).getPayload()).getDestinationTLRegion()))
                .assertValue(value -> CURRENT_TL_REGION.equals(MPFBaseUtil
                        .decodeOutboundAppS3Message(((Message) value.get(0)).getPayload()).getOriginatingTLRegion()))
                .assertValue(value -> s3StaticMessageCaptor.getAllValues().get(0).getMessageProcessingId().equals(MPFBaseUtil
                        .decodeOutboundAppS3Message(((Message) value.get(0)).getPayload()).getMessageProcessingId()))
                .assertValue(value -> s3StaticMessageCaptor.getAllValues().get(1).getMessageProcessingId().equals(MPFBaseUtil
                        .decodeOutboundAppS3Message(((Message) value.get(0)).getPayload()).getMessageProcessingId()))
                .assertValue(value -> OTHER_REGION.equals(decodeOutboundPayload(
                        ((Message) value.get(0)).getPayload()).getData().getDestinationTLRegion()))
                .assertValue(value -> StringUtils.isBlank(decodeOutboundPayload(
                        ((Message) value.get(0)).getPayload()).getData().getPresignedS3MessageFile()))
                .assertValue(value -> ((Message) value.get(0)).getMessageProcessingId().equals(
                        s3StaticMessageCaptor.getAllValues().get(1).getS3Details().getHistory().get(0).getMessageProcessingId()))
                .assertValue(val -> decodeOutboundAppS3Message(((Message) val.get(0)).getPayload()).getMessageType()
                        .equals(MPF_DECIDER_ERROR_MESSAGE_TYPE))
                .assertValue(val -> decodeOutboundAppS3Message(((Message) val.get(0)).getPayload()).getMessageService()
                        .equals(intermediateMessageV2.getMessage().getStack().get(0).getMessageService()))
                .assertValue(val -> decodeOutboundAppS3Message(((Message) val.get(0)).getPayload()).getCurrentRetryCount() == 1)
                .assertValue(val -> decodeOutboundAppS3Message(((Message) val.get(0)).getPayload()).getMessageError().getErrorArgs().get("key1").equals("val1"))
                .assertValue(val -> decodeOutboundAppS3Message(((Message) val.get(0)).getPayload()).getMessageError().getErrorArgs().get("key2").equals("val2"))
                .assertValue(val -> decodeOutboundAppS3Message(((Message) val.get(0)).getPayload()).getMessageError().getTime() > timeBefore)
                .assertValue(val -> decodeOutboundAppS3Message(((Message) val.get(0)).getPayload()).getMessageError().isRetryableError())
                .assertValue(val -> decodeOutboundAppS3Message(((Message) val.get(0)).getPayload()).getMessageError().getExceptionClass()
                        .equals("com.tracelink.dnp.api.exceptions.RetryableException"))
                .assertValue(val -> decodeOutboundAppS3Message(((Message) val.get(0)).getPayload()).getS3Details().getRequestDetails().getRequestMessageType()
                        .equals(intermediateMessageV2.getMessage().getMessageType()))
                .assertValue(val -> decodeOutboundAppS3Message(((Message) val.get(0)).getPayload()).getS3Details().getRequestDetails().getRequestMessageClass()
                        .equals(intermediateMessageV2.getMessage().getMessageClass()))
                .assertValue(val -> decodeOutboundAppS3Message(((Message) val.get(0)).getPayload()).getS3Details().getRequestDetails().getRequestMessageService()
                        .equals(intermediateMessageV2.getMessage().getMessageService()))
                .assertValue(val -> decodeOutboundAppS3Message(((Message) val.get(0)).getPayload()).getS3Details().getRequestDetails().getRequestPayloadSchemaName()
                        .equals(intermediateMessageV2.getMessage().getPayloadSchemaName()))
                .assertValue(val -> decodeOutboundAppS3Message(((Message) val.get(0)).getPayload()).getS3Details().getRequestDetails().getRequestPayload()
                        .equals(intermediateMessageV2.getMessage().getPayload()))
                .assertValue(val -> {
                    Data errorPayloadData = Json.decodeValue(decodeOutboundAppS3Message(((Message) val.get(0)).getPayload()).getPayload(),
                            EnvironmentManagerMpfErrorPayloadV2.class).get().getData();
                    return errorPayloadData.getMessageProcessingId().equals(message.getMessageProcessingId())
                            && errorPayloadData.getInitiatingMessageService().equals(message.getMessageService())
                            && errorPayloadData.getInitiatingMessageType().equals(message.getMessageType())
                            && errorPayloadData.getMessageProcessingStartedTime().equals(message.getMessageProcessingStartedTime());
                });
        verify(mpfS3Helper, times(2)).saveMPFMessageToS3(any(Message.class), eq(message.getS3MessageKey()));
        verify(mpfS3Helper, times(0)).saveMPFMessageToTransferS3(any(Message.class));
        Message savedMessageWithHistory = s3StaticMessageCaptor.getAllValues().get(1);
        assertEquals(1, savedMessageWithHistory.getS3Details().getHistory().size());
        assertEquals(FORWARDING_OUTBOUND_REQUEST_MESSAGE_TYPE, savedMessageWithHistory.getS3Details().getHistory().get(0).getMessageType());
        assertEquals(MPF_DECIDER_ERROR_MESSAGE_TYPE, savedMessageWithHistory.getMessageType());
    }

    @Test
    public void testHandleMultiRegionResponseError() {
        MessageStackEntry parentStackEntry = MessageUtils.getLatestMessageStackEntry(parentDeciderMessage);
        parentStackEntry.setOriginatingTLRegion(OTHER_REGION);
        Map<String, String> args = Maps.newHashMap();
        args.put("key1", "a".repeat(MessageUtils.MAX_PAYLOAD_SIZE_KAFKA_STORAGE_DEFAULT));
        MPFErrorHandlingUtil.handleMessageError(responseIntermediateMessageV2, responseMessage.getStack(),
                        intermediateMessageV2.getMessage().getContext().getHeaders().getStack(),
                        moduleContext, true,
                        new RetryableException("app.resource.err", args), mpfS3Helper)
                .test()
                .assertValue(val -> val.size() == 1)
                .assertValue(val -> ((Message) val.get(0)).getMessageType()
                        .equals(GlobalConstants.FORWARDING_OUTBOUND_REQUEST_MESSAGE_TYPE))
                .assertValue(val -> ((Message) val.get(0)).getMessageService()
                        .equals(FORWARDING_OUTBOUND_REQUEST_MESSAGE_SERVICE))
                .assertValue(value -> CURRENT_TL_REGION
                        .equals(((Message) value.get(0)).getDestinationTLRegion()))
                .assertValue(value -> CURRENT_TL_REGION
                        .equals(((Message) value.get(0)).getOriginatingTLRegion()))
                .assertValue(value -> OTHER_REGION.equals(decodeOutboundPayload(
                        ((Message) value.get(0)).getPayload()).getData().getDestinationTLRegion()))
                .assertValue(value -> StringUtils.isBlank(decodeOutboundPayload(
                        ((Message) value.get(0)).getPayload()).getData().getAppS3Message()))
                .assertValue(value -> ((Message) value.get(0)).getMessageProcessingId().equals(
                        s3StaticMessageCaptor.getAllValues().get(1).getS3Details().getHistory().get(0).getMessageProcessingId()))
                .assertValue(value -> parentDeciderMessage.getS3MessageKey().replace("static", "transfer")
                        .equals(decodeOutboundPayload(
                                ((Message) value.get(0)).getPayload()).getData().getPresignedS3MessageFile()));
        verify(mpfS3Helper, times(2)).saveMPFMessageToS3(any(Message.class), eq(parentDeciderMessage.getS3MessageKey()));
        verify(mpfS3Helper, times(1)).saveMPFMessageToTransferS3(any(Message.class));
        Message savedMessageWithHistory = s3StaticMessageCaptor.getAllValues().get(1);
        assertEquals(1, savedMessageWithHistory.getS3Details().getHistory().size());
        assertEquals(FORWARDING_OUTBOUND_REQUEST_MESSAGE_TYPE, savedMessageWithHistory.getS3Details().getHistory().get(0).getMessageType());
        assertEquals(MPF_DECIDER_ERROR_MESSAGE_TYPE, savedMessageWithHistory.getMessageType());
        assertEquals(MPF_DECIDER_ERROR_MESSAGE_TYPE, s3TransferMessageCaptor.getValue().getMessageType());
        assertEquals(parentDeciderMessage.getS3MessageKey(), s3TransferMessageCaptor.getValue().getS3MessageKey());
    }

    @Test
    public void testHandleOutboundAppS3MessageRequestError() {
        long timeBefore = Instant.now().getEpochSecond();
        message.setDestinationTLRegion(OTHER_REGION);
        Message failedOutboundMessage = createMockActivityOutboundMessage(message,
                createMockOutboundAppS3MessagePayload(message), context.log());
        intermediateMessageV2.setMessage(failedOutboundMessage);
        MPFErrorHandlingUtil.handleMessageError(intermediateMessageV2, intermediateMessageV2.getMessage().getStack(),
                        intermediateMessageV2.getMessage().getContext().getHeaders().getStack(),
                        moduleContext, true, new RetryableException(EXPECTED_ERROR_MESSAGE), mpfS3Helper)
                .test()
                .assertValue(val -> val.size() == 1)
                .assertValue(val -> ((Message) val.get(0)).getMessageType().equals(MPF_DECIDER_ERROR_MESSAGE_TYPE))
                .assertValue(val -> ((Message) val.get(0)).getMessageService()
                        .equals(MessageUtils.getMessageServiceFromStack(message)))
                .assertValue(value -> CURRENT_TL_REGION.equals(((Message) value.get(0)).getDestinationTLRegion()))
                .assertValue(value -> OTHER_REGION.equals(((Message) value.get(0)).getOriginatingTLRegion()))
                .assertValue(val -> ((Message) val.get(0)).getCurrentRetryCount() == 1)
                .assertValue(val -> ((Message) val.get(0)).getMessageError().getTime() > timeBefore)
                .assertValue(val -> ((Message) val.get(0)).getMessageError().isRetryableError())
                .assertValue(val -> ((Message) val.get(0)).getMessageError().getExceptionClass()
                        .equals("com.tracelink.dnp.api.exceptions.RetryableException"))
                .assertValue(val -> ((Message) val.get(0)).getS3Details().getRequestDetails().getRequestMessageType()
                        .equals(message.getMessageType()))
                .assertValue(val -> ((Message) val.get(0)).getS3Details().getRequestDetails().getRequestMessageClass()
                        .equals(message.getMessageClass()))
                .assertValue(val -> ((Message) val.get(0)).getS3Details().getRequestDetails().getRequestMessageService()
                        .equals(message.getMessageService()))
                .assertValue(val -> ((Message) val.get(0)).getS3Details().getRequestDetails().getRequestPayloadSchemaName()
                        .equals(message.getPayloadSchemaName()))
                .assertValue(val -> {
                    Data errorPayloadData = Json.decodeValue(((Message) val.get(0)).getPayload(),
                            EnvironmentManagerMpfErrorPayloadV2.class).get().getData();
                    return errorPayloadData.getMessageProcessingId().equals(message.getMessageProcessingId())
                            && errorPayloadData.getInitiatingMessageService().equals(message.getMessageService())
                            && errorPayloadData.getInitiatingMessageType().equals(message.getMessageType())
                            && errorPayloadData.getMessageProcessingStartedTime().equals(message.getMessageProcessingStartedTime());
                });
        verify(mpfS3Helper, times(0)).saveMPFMessageToS3(any(Message.class), eq(message.getS3MessageKey()));
        verify(mpfS3Helper, times(0)).saveMPFMessageToTransferS3(any(Message.class));
        verify(mpfS3Helper, times(1)).copyPresignedUrlsToMPFS3Location(anyList(), anyMap(),
                eq(message.getPayloadSchemaName()), any(Message.class), any(ContextLogger.class));
    }

    @Test
    public void testHandleOutboundPresignedMessageFileRequestError() {
        long timeBefore = Instant.now().getEpochSecond();
        message.setDestinationTLRegion(OTHER_REGION);
        Message failedOutboundMessage = createMockActivityOutboundMessage(message,
                createMockOutboundPresignedFilePayload(message, mpfS3Helper), context.log());
        intermediateMessageV2.setMessage(failedOutboundMessage);
        MPFErrorHandlingUtil.handleMessageError(intermediateMessageV2, intermediateMessageV2.getMessage().getStack(),
                        intermediateMessageV2.getMessage().getContext().getHeaders().getStack(),
                        moduleContext, true, new RetryableException(EXPECTED_ERROR_MESSAGE), mpfS3Helper)
                .test()
                .assertValue(val -> val.size() == 1)
                .assertValue(val -> ((Message) val.get(0)).getMessageType().equals(MPF_DECIDER_ERROR_MESSAGE_TYPE))
                .assertValue(val -> ((Message) val.get(0)).getMessageService()
                        .equals(MessageUtils.getMessageServiceFromStack(message)))
                .assertValue(value -> CURRENT_TL_REGION.equals(((Message) value.get(0)).getDestinationTLRegion()))
                .assertValue(value -> OTHER_REGION.equals(((Message) value.get(0)).getOriginatingTLRegion()))
                .assertValue(val -> ((Message) val.get(0)).getCurrentRetryCount() == 1)
                .assertValue(val -> ((Message) val.get(0)).getMessageError().getTime() > timeBefore)
                .assertValue(val -> ((Message) val.get(0)).getMessageError().isRetryableError())
                .assertValue(val -> ((Message) val.get(0)).getMessageError().getExceptionClass()
                        .equals("com.tracelink.dnp.api.exceptions.RetryableException"))
                .assertValue(val -> ((Message) val.get(0)).getS3Details().getRequestDetails().getRequestMessageType()
                        .equals(message.getMessageType()))
                .assertValue(val -> ((Message) val.get(0)).getS3Details().getRequestDetails().getRequestMessageClass()
                        .equals(message.getMessageClass()))
                .assertValue(val -> ((Message) val.get(0)).getS3Details().getRequestDetails().getRequestMessageService()
                        .equals(message.getMessageService()))
                .assertValue(val -> ((Message) val.get(0)).getS3Details().getRequestDetails().getRequestPayloadSchemaName()
                        .equals(message.getPayloadSchemaName()))
                .assertValue(val -> {
                    Data errorPayloadData = Json.decodeValue(((Message) val.get(0)).getPayload(),
                            EnvironmentManagerMpfErrorPayloadV2.class).get().getData();
                    return errorPayloadData.getMessageProcessingId().equals(message.getMessageProcessingId())
                            && errorPayloadData.getInitiatingMessageService().equals(message.getMessageService())
                            && errorPayloadData.getInitiatingMessageType().equals(message.getMessageType())
                            && errorPayloadData.getMessageProcessingStartedTime().equals(message.getMessageProcessingStartedTime());
                });
        verify(mpfS3Helper, times(0)).saveMPFMessageToS3(any(Message.class), eq(message.getS3MessageKey()));
        verify(mpfS3Helper, times(0)).saveMPFMessageToTransferS3(any(Message.class));
        verify(mpfS3Helper, times(1)).copyPresignedUrlsToMPFS3Location(anyList(), anyMap(),
                eq(message.getPayloadSchemaName()), any(Message.class), any(ContextLogger.class));
    }

    @Test
    public void testHandleOutboundAppS3MessageResponseError() {
        MessageRetrialConfiguration mockRetrialConfig =
                new MessageRetrialConfiguration().withParkBackOffInSeconds(10).withMaxRetryCount(3);
        int currentRetryCount = 2;
        Message multiRegionResponse = createMockMultiRegionResponseMessage(createMockDeciderResponseMessage(context.log(),
                new MPFBaseUtil.MessagePayload().withId("a".repeat(MessageUtils.MAX_PAYLOAD_SIZE_KAFKA_STORAGE_DEFAULT)))
                .withRetrialConfiguration(mockRetrialConfig));
        Message failedMessage = createMockActivityOutboundMessage(multiRegionResponse,
                createMockOutboundAppS3MessagePayload(multiRegionResponse), context.log())
                .withCurrentRetryCount(currentRetryCount);
        responseIntermediateMessageV2.setMessage(failedMessage);
        MPFErrorHandlingUtil.handleMessageError(responseIntermediateMessageV2, responseMessage.getStack(),
                        intermediateMessageV2.getMessage().getContext().getHeaders().getStack(),
                        moduleContext, true, new RetryableException(EXPECTED_ERROR_MESSAGE), mpfS3Helper)
                .test()
                .assertValue(val -> val.size() == 1)
                .assertValue(val -> ((Message) val.get(0)).getMessageType()
                        .equals(MessageTimerUtils.MESSAGE_SERVICE_MANAGER_SUBMIT_MESSAGE_TIMER_V6_TYPE))
                .assertValue(val -> StringUtils.isBlank(((Message) val.get(0)).getMessageService()))
                .assertValue(value -> CURRENT_TL_REGION.equals(((Message) value.get(0)).getDestinationTLRegion()))
                .assertValue(value -> CURRENT_TL_REGION.equals(((Message) value.get(0)).getOriginatingTLRegion()))
                .assertValue(value -> {
                    Message timerMessage = (Message) value.get(0);
                    assertTrue(StringUtils.isBlank(MPFBaseUtil.decodeOutboundPresignedS3MessageFile(timerMessage.getPayload())));
                    assertTrue(StringUtils.isBlank(timerMessage.getMessageService()));
                    MessageServiceManagerTimerMessagePayloadV5 timerMessagePayload = decodeSubmitTimerPayloadV5(timerMessage);
                    ForwardingOutboundMpfMessageV1 forwardingMsg = decodeOutboundPayload(timerMessagePayload.getData().getPayload());
                    TimerJsonData timerJsonData = decodeTimerJsonBlob(timerMessagePayload.getData().getJsonBlob());
                    Message decodedOutboundS3Message = decodeOutboundAppS3Message(timerMessagePayload.getData().getPayload());
                    assertEquals(OTHER_REGION, forwardingMsg.getData().getDestinationTLRegion());
                    assertEquals(mockRetrialConfig.getMaxRetryCount(), decodedOutboundS3Message.getRetrialConfiguration().getMaxRetryCount());
                    assertEquals(mockRetrialConfig.getParkBackOffInSeconds(), decodedOutboundS3Message.getRetrialConfiguration().getParkBackOffInSeconds());
                    assertTrue(StringUtils.isBlank(MPFBaseUtil.decodeOutboundPresignedS3MessageFile(timerMessage.getPayload())));
                    assertEquals(FORWARDING_OUTBOUND_REQUEST_MESSAGE_TYPE, timerMessagePayload.getData().getMessageType());
                    assertEquals(FORWARDING_OUTBOUND_REQUEST_MESSAGE_SERVICE, timerJsonData.getMessageService());
                    assertEquals(Long.valueOf(mockRetrialConfig.getMaxRetryCount()), Long.valueOf(timerJsonData.getMaxRetryCount()));
                    assertEquals(Long.valueOf(mockRetrialConfig.getParkBackOffInSeconds()), timerJsonData.getParkBackOffInSeconds());
                    assertEquals(Integer.valueOf(currentRetryCount + 1), timerJsonData.getCurrentRetryCount());
                    assertTrue(timerMessagePayload.getData().getTimerName().contains("pauseDurationTimer-"));
                    return true;
                });
        verify(mpfS3Helper, times(0)).saveMPFMessageToS3(any(Message.class), anyString());
        verify(mpfS3Helper, times(1)).copyPresignedUrlsToMPFS3Location(anyList(), anyMap(),
                eq(multiRegionResponse.getPayloadSchemaName()), any(Message.class), any(ContextLogger.class));
    }

    @Test
    public void testHandleOutboundAppS3MessageResponseErrorNullContext() {
        MessageRetrialConfiguration mockRetrialConfig =
                new MessageRetrialConfiguration().withParkBackOffInSeconds(10).withMaxRetryCount(3);
        int currentRetryCount = 2;
        Message multiRegionResponse = createMockMultiRegionResponseMessage(createMockDeciderResponseMessage(context.log(),
                new MPFBaseUtil.MessagePayload().withId("a".repeat(MessageUtils.MAX_PAYLOAD_SIZE_KAFKA_STORAGE_DEFAULT)))
                .withRetrialConfiguration(mockRetrialConfig));
        Message failedMessage = createMockActivityOutboundMessage(multiRegionResponse,
                createMockOutboundAppS3MessagePayload(multiRegionResponse), context.log())
                .withCurrentRetryCount(currentRetryCount);
        responseIntermediateMessageV2.setMessage(failedMessage);
        responseIntermediateMessageV2.setContext(null);
        MPFErrorHandlingUtil.handleMessageError(responseIntermediateMessageV2, responseMessage.getStack(),
                        intermediateMessageV2.getMessage().getContext().getHeaders().getStack(),
                        moduleContext, true, new RetryableException(EXPECTED_ERROR_MESSAGE), mpfS3Helper)
                .test()
                .assertValue(val -> val.size() == 1)
                .assertValue(val -> ((Message) val.get(0)).getMessageType()
                        .equals(MessageTimerUtils.MESSAGE_SERVICE_MANAGER_SUBMIT_MESSAGE_TIMER_V6_TYPE))
                .assertValue(val -> StringUtils.isBlank(((Message) val.get(0)).getMessageService()))
                .assertValue(value -> CURRENT_TL_REGION.equals(((Message) value.get(0)).getDestinationTLRegion()))
                .assertValue(value -> CURRENT_TL_REGION.equals(((Message) value.get(0)).getOriginatingTLRegion()))
                .assertValue(value -> {
                    MessageServiceManagerTimerMessagePayloadV5 timerMessagePayload = decodeSubmitTimerPayloadV5((Message) value.get(0));
                    ForwardingOutboundMpfMessageV1 forwardingMsg = decodeOutboundPayload(timerMessagePayload.getData().getPayload());
                    TimerJsonData timerJsonData = decodeTimerJsonBlob(timerMessagePayload.getData().getJsonBlob());
                    Message decodedOutboundS3Message = decodeOutboundAppS3Message(timerMessagePayload.getData().getPayload());
                    assertEquals(OTHER_REGION, forwardingMsg.getData().getDestinationTLRegion());
                    assertEquals(mockRetrialConfig.getMaxRetryCount(), decodedOutboundS3Message.getRetrialConfiguration().getMaxRetryCount());
                    assertEquals(mockRetrialConfig.getParkBackOffInSeconds(), decodedOutboundS3Message.getRetrialConfiguration().getParkBackOffInSeconds());
                    assertTrue(StringUtils.isBlank(MPFBaseUtil.decodeOutboundPresignedS3MessageFile(((Message) value.get(0)).getPayload())));
                    assertEquals(FORWARDING_OUTBOUND_REQUEST_MESSAGE_TYPE, timerMessagePayload.getData().getMessageType());
                    assertEquals(FORWARDING_OUTBOUND_REQUEST_MESSAGE_SERVICE, timerJsonData.getMessageService());
                    assertEquals(Long.valueOf(mockRetrialConfig.getMaxRetryCount()), Long.valueOf(timerJsonData.getMaxRetryCount()));
                    assertEquals(Long.valueOf(mockRetrialConfig.getParkBackOffInSeconds()), timerJsonData.getParkBackOffInSeconds());
                    assertEquals(Integer.valueOf(currentRetryCount + 1), timerJsonData.getCurrentRetryCount());
                    assertTrue(timerMessagePayload.getData().getTimerName().contains("pauseDurationTimer-"));
                    return true;
                });
        verify(mpfS3Helper, times(0)).saveMPFMessageToS3(any(Message.class), anyString());
        verify(mpfS3Helper, times(1)).copyPresignedUrlsToMPFS3Location(anyList(), anyMap(),
                eq(multiRegionResponse.getPayloadSchemaName()), any(Message.class), any(ContextLogger.class));
    }

    @Test
    public void testHandleOutboundPresignedMessageFileResponseError() {
        MessageRetrialConfiguration mockRetrialConfig =
                new MessageRetrialConfiguration().withParkBackOffInSeconds(10).withMaxRetryCount(3);
        int currentRetryCount = 2;
        Message multiRegionResponse = createMockMultiRegionResponseMessage(createMockDeciderResponseMessage(context.log(),
                new MPFBaseUtil.MessagePayload().withId("a".repeat(MessageUtils.MAX_PAYLOAD_SIZE_KAFKA_STORAGE_DEFAULT)))
                .withRetrialConfiguration(mockRetrialConfig));
        Message failedMessage = createMockActivityOutboundMessage(multiRegionResponse,
                createMockOutboundPresignedFilePayload(multiRegionResponse, mpfS3Helper), context.log())
                .withCurrentRetryCount(currentRetryCount);
        responseIntermediateMessageV2.setMessage(failedMessage);
        MPFErrorHandlingUtil.handleMessageError(responseIntermediateMessageV2, responseMessage.getStack(),
                        intermediateMessageV2.getMessage().getContext().getHeaders().getStack(),
                        moduleContext, true, new RetryableException(EXPECTED_ERROR_MESSAGE), mpfS3Helper)
                .test()
                .awaitCount(1)
                .assertNoErrors()
                .assertValue(val -> val.size() == 1)
                .assertValue(val -> ((Message) val.get(0)).getMessageType()
                        .equals(MessageTimerUtils.MESSAGE_SERVICE_MANAGER_SUBMIT_MESSAGE_TIMER_V6_TYPE))
                .assertValue(val -> StringUtils.isBlank(((Message) val.get(0)).getMessageService()))
                .assertValue(value -> CURRENT_TL_REGION.equals(((Message) value.get(0)).getDestinationTLRegion()))
                .assertValue(value -> CURRENT_TL_REGION.equals(((Message) value.get(0)).getOriginatingTLRegion()))
                .assertValue(value -> {
                    MessageServiceManagerTimerMessagePayloadV5 timerMessagePayload = decodeSubmitTimerPayloadV5((Message) value.get(0));
                    ForwardingOutboundMpfMessageV1 forwardingMsg = decodeOutboundPayload(timerMessagePayload.getData().getPayload());
                    TimerJsonData timerJsonData = decodeTimerJsonBlob(timerMessagePayload.getData().getJsonBlob());
                    assertTrue(StringUtils.isBlank(forwardingMsg.getData().getAppS3Message()));
                    assertEquals(OTHER_REGION, forwardingMsg.getData().getDestinationTLRegion());
                    assertEquals(FORWARDING_OUTBOUND_REQUEST_MESSAGE_TYPE, timerMessagePayload.getData().getMessageType());
                    assertEquals(FORWARDING_OUTBOUND_REQUEST_MESSAGE_SERVICE, timerJsonData.getMessageService());
                    assertEquals(Long.valueOf(mockRetrialConfig.getMaxRetryCount()), Long.valueOf(timerJsonData.getMaxRetryCount()));
                    assertEquals(Long.valueOf(mockRetrialConfig.getParkBackOffInSeconds()), timerJsonData.getParkBackOffInSeconds());
                    assertEquals(Integer.valueOf(currentRetryCount + 1), timerJsonData.getCurrentRetryCount());
                    assertTrue(timerMessagePayload.getData().getTimerName().contains("pauseDurationTimer-"));
                    return true;
                });
        verify(mpfS3Helper, times(0)).saveMPFMessageToS3(any(Message.class), anyString());
        verify(mpfS3Helper, times(1)).putObjectAsBytes(eq(MessageKeyUtils.createS3TransferMessageKeyForSelf(multiRegionResponse)),
                any(), eq(S3TypeEnum.TRANSFER));
        verify(mpfS3Helper, times(1)).copyPresignedUrlsToMPFS3Location(anyList(), anyMap(),
                eq(multiRegionResponse.getPayloadSchemaName()), any(Message.class), any(ContextLogger.class));
    }

    @Test
    public void testHandleOutboundResponseErrorExceededRetries() {
        MessageRetrialConfiguration mockRetrialConfig =
                new MessageRetrialConfiguration().withParkBackOffInSeconds(10).withMaxRetryCount(2);
        int currentRetryCount = 3;
        Message multiRegionResponse = createMockMultiRegionResponseMessage(createMockDeciderResponseMessage(context.log(),
                new MPFBaseUtil.MessagePayload().withId("a".repeat(MessageUtils.MAX_PAYLOAD_SIZE_KAFKA_STORAGE_DEFAULT)))
                .withRetrialConfiguration(mockRetrialConfig));
        Message failedMessage = createMockActivityOutboundMessage(multiRegionResponse,
                createMockOutboundPresignedFilePayload(multiRegionResponse, mpfS3Helper), context.log())
                .withCurrentRetryCount(currentRetryCount);
        responseIntermediateMessageV2.setMessage(failedMessage);
        MPFErrorHandlingUtil.handleMessageError(responseIntermediateMessageV2, responseMessage.getStack(),
                        intermediateMessageV2.getMessage().getContext().getHeaders().getStack(),
                        moduleContext, true, new RetryableException(EXPECTED_ERROR_MESSAGE), mpfS3Helper)
                .test()
                .awaitCount(1)
                .assertError(RetryableException.class)
                .assertErrorMessage(EXPECTED_ERROR_MESSAGE);
        verify(mpfS3Helper, times(0)).saveMPFMessageToS3(any(Message.class), anyString());
        verify(mpfS3Helper, times(0)).putObjectAsBytes(eq(MessageKeyUtils.createS3TransferMessageKeyForSelf(multiRegionResponse)),
                any(), eq(S3TypeEnum.TRANSFER));
        verify(mpfS3Helper, times(0)).copyPresignedUrlsToMPFS3Location(anyList(), anyMap(),
                eq(multiRegionResponse.getPayloadSchemaName()), any(Message.class), any(ContextLogger.class));
    }

    @Test
    public void testHandleReprocessedRequestError() {
        long timeBefore = Instant.now().getEpochSecond();
        Map<String, String> args = Maps.newHashMap();
        args.put("key1", "val1");
        args.put("key2", "val2");
        Message updatedRequestMessage = message.clone().withMessageClass(
                ActionFetchMessageTypeMessageTypeTypeDef.MessageClass.DECIDER_RESPONSE);
        updatedRequestMessage.getS3Details().getChildList()
                .add(MessageChildListEntry.convertToChildListEntry(MPFBaseUtil.createMockDeciderMessage(context.log())));
        when(mpfS3Helper.getAndDecodeS3File(eq(message.getS3MessageKey()), any(ContextLogger.class)))
                .thenReturn(Single.just(updatedRequestMessage));
        MPFErrorHandlingUtil.handleMessageError(intermediateMessageV2, intermediateMessageV2.getMessage().getStack(),
                        intermediateMessageV2.getMessage().getContext().getHeaders().getStack(),
                        moduleContext, true,
                        new RetryableException("app.resource.err", args), mpfS3Helper)
                .test()
                .assertValue(val -> val.size() == 1)
                .assertValue(val -> ((Message) val.get(0)).getMessageType()
                        .equals(MPF_DECIDER_ERROR_MESSAGE_TYPE))
                .assertValue(val -> ((Message) val.get(0)).getMessageService()
                        .equals(intermediateMessageV2.getMessage().getStack().get(0).getMessageService()))
                .assertValue(val -> ((Message) val.get(0)).getStack().equals(message.getStack()))
                .assertValue(val -> ((Message) val.get(0)).getMessageError().getErrorArgs().get("key1").equals("val1"))
                .assertValue(val -> ((Message) val.get(0)).getMessageError().getErrorArgs().get("key2").equals("val2"))
                .assertValue(val -> ((Message) val.get(0)).getMessageError().getTime() > timeBefore)
                .assertValue(val -> ((Message) val.get(0)).getMessageError().isRetryableError())
                .assertValue(val -> ((Message) val.get(0)).getS3Details().getRequestDetails().getRequestMessageClass()
                        .equals(intermediateMessageV2.getMessage().getMessageClass()))
                .assertValue(val -> ((Message) val.get(0)).getS3Details().getChildList().size() == 1);
    }

    @Test
    public void testHandleReprocessedRequestError_readFailure() {
        long timeBefore = Instant.now().getEpochSecond();
        Map<String, String> args = Maps.newHashMap();
        args.put("key1", "val1");
        args.put("key2", "val2");
        when(mpfS3Helper.getAndDecodeS3File(eq(message.getS3MessageKey()), any(ContextLogger.class)))
                .thenReturn(Single.error(new RuntimeException("Failed to read latest message from s3.")));
        MPFErrorHandlingUtil.handleMessageError(intermediateMessageV2, intermediateMessageV2.getMessage().getStack(),
                        intermediateMessageV2.getMessage().getContext().getHeaders().getStack(),
                        moduleContext, true,
                        new RetryableException("app.resource.err", args), mpfS3Helper)
                .test()
                .assertValue(val -> val.size() == 1)
                .assertValue(val -> ((Message) val.get(0)).getMessageType()
                        .equals(MPF_DECIDER_ERROR_MESSAGE_TYPE))
                .assertValue(val -> ((Message) val.get(0)).getMessageService()
                        .equals(intermediateMessageV2.getMessage().getStack().get(0).getMessageService()))
                .assertValue(val -> ((Message) val.get(0)).getStack().equals(message.getStack()))
                .assertValue(val -> ((Message) val.get(0)).getMessageError().getErrorArgs().get("key1").equals("val1"))
                .assertValue(val -> ((Message) val.get(0)).getMessageError().getErrorArgs().get("key2").equals("val2"))
                .assertValue(val -> ((Message) val.get(0)).getMessageError().getTime() > timeBefore)
                .assertValue(val -> ((Message) val.get(0)).getMessageError().isRetryableError())
                .assertValue(val -> ((Message) val.get(0)).getS3Details().getRequestDetails().getRequestMessageClass()
                        .equals(intermediateMessageV2.getMessage().getMessageClass()))
                .assertValue(val -> ((Message) val.get(0)).getS3Details().getChildList().isEmpty());
    }

    @Test
    public void testHandleResponseError() {
        long timeBefore = Instant.now().getEpochSecond();
        Map<String, String> args = Maps.newHashMap();
        args.put("key1", "val1");
        args.put("key2", "val2");
        when(adapter.determineCallerProcessingId()).thenReturn("parent-id");
        Message originalParentMessage = MPFBaseUtil.createMockParentDeciderMessage(contextLogger, responseMessage, false)
                .withMessageProcessingId("originalParentProcessingId")
                .withMessageService("originalParentMessageService");
        parentDeciderMessage.setS3VersionId("latestVersionId");
        when(mpfS3Helper.getAndDecodeS3File(eq(MessageUtils.getLatestMessageStackEntry(responseMessage)), eq(false),
                any(ContextLogger.class)))
                .thenReturn(Single.just(originalParentMessage));
        MPFErrorHandlingUtil.handleMessageError(responseIntermediateMessageV2,
                        responseIntermediateMessageV2.getMessage().getStack(),
                        intermediateMessageV2.getMessage().getContext().getHeaders().getStack(),
                        moduleContext, true,
                        new RetryableException("Expected", args), mpfS3Helper)
                .test()
                .assertValue(val -> val.size() == 1)
                .assertValue(val -> ((Message) val.get(0)).getMessageType()
                        .equals(MPF_DECIDER_ERROR_MESSAGE_TYPE))
                .assertValue(val -> ((Message) val.get(0)).getMessageService()
                        .equals(responseIntermediateMessageV2.getMessage().getStack().get(0).getMessageService()))
                .assertValue(val -> ((Message) val.get(0)).getStack().equals(parentDeciderMessage.getStack()))
                .assertValue(val -> ((Message) val.get(0)).getContext().getHeaders().getLicensePlate()
                        .equals(responseMessage.getContext().getHeaders().getLicensePlate()))
                .assertValue(val -> ((Message) val.get(0)).getContext().getHeaders().getLocalizationCode()
                        .equals(responseMessage.getContext().getHeaders().getLocalizationCode()))
                .assertValue(val -> ((Message) val.get(0)).getContext().getHeaders().getPartnerNetworkNodeId()
                        .equals(responseMessage.getContext().getHeaders().getPartnerNetworkNodeId()))
                .assertValue(val -> ((Message) val.get(0)).getContext().getHeaders().getContextualOwner()
                        .equals(responseMessage.getContext().getHeaders().getContextualOwner()))
                .assertValue(val -> ((Message) val.get(0)).getCurrentRetryCount() == 1)
                .assertValue(val -> ((Message) val.get(0)).getMessageError().getErrorArgs().get("key1").equals("val1"))
                .assertValue(val -> ((Message) val.get(0)).getMessageError().getErrorArgs().get("key2").equals("val2"))
                .assertValue(val -> ((Message) val.get(0)).getMessageError().getTime() > timeBefore)
                .assertValue(val -> ((Message) val.get(0)).getMessageError().isRetryableError())
                .assertValue(val -> ((Message) val.get(0)).getMessageError().getExceptionClass()
                        .equals("com.tracelink.dnp.api.exceptions.RetryableException"))
                .assertValue(val -> ((Message) val.get(0)).getS3Details().getRequestDetails().getRequestMessageType()
                        .equals(originalParentMessage.getMessageType()))
                .assertValue(val -> ((Message) val.get(0)).getS3Details().getRequestDetails().getRequestMessageClass()
                        .equals(originalParentMessage.getMessageClass()))
                .assertValue(val -> ((Message) val.get(0)).getS3Details().getRequestDetails().getRequestMessageService()
                        .equals(originalParentMessage.getMessageService()))
                .assertValue(val -> ((Message) val.get(0)).getS3Details().getRequestDetails().getRequestPayloadSchemaName()
                        .equals(originalParentMessage.getPayloadSchemaName()))
                .assertValue(val -> ((Message) val.get(0)).getS3Details().getRequestDetails().getRequestPayload()
                        .equals(originalParentMessage.getPayload()))
                .assertValue(val -> ((Message) val.get(0)).getS3Details().getRequestDetails().getRequestMessageContext()
                        .equals(originalParentMessage.getContext()))
                .assertValue(val -> {
                    Data errorPayloadData = Json.decodeValue(((Message) val.get(0)).getPayload(),
                            EnvironmentManagerMpfErrorPayloadV2.class).get().getData();
                    assertEquals(errorPayloadData.getMessageProcessingId(), originalParentMessage.getMessageProcessingId());
                    assertEquals(errorPayloadData.getInitiatingMessageService(), originalParentMessage.getMessageService());
                    assertEquals(errorPayloadData.getInitiatingMessageType(), originalParentMessage.getMessageType());
                    assertEquals(errorPayloadData.getMessageProcessingStartedTime().longValue(), originalParentMessage.getMessageProcessingStartedTime());
                    return errorPayloadData.getInitiatingPayload().contains(PARENT_PAYLOAD_ID);
                });
        assertEquals(responseIntermediateMessageV2.getMessage().getMessageState(), MPFMessageState.ERROR);
    }

    @Test
    public void testHandleResponseErrorGettingS3File() {
        Map<String, String> args = Maps.newHashMap();
        args.put("key1", "val1");
        args.put("key2", "val2");
        when(adapter.determineCallerProcessingId()).thenReturn("parent-id");
        parentDeciderMessage.setS3VersionId("latestVersionId");
        when(mpfS3Helper.getAndDecodeS3File(eq(MessageUtils.getLatestMessageStackEntry(responseMessage)), eq(false),
                any(ContextLogger.class)))
                .thenReturn(Single.error(SdkClientException.builder().message("Failed to get latest message from s3.").build()));
        MPFErrorHandlingUtil.handleMessageError(responseIntermediateMessageV2,
                        responseIntermediateMessageV2.getMessage().getStack(),
                        intermediateMessageV2.getMessage().getContext().getHeaders().getStack(),
                        moduleContext, true,
                        new RetryableException("Expected", args), mpfS3Helper)
                .test()
                .assertFailureAndMessage(MPFPostProcessingException.class, ENCOUNTERED_ERROR_DURING_ERROR_HANDLING + "Expected");
        assertEquals(responseIntermediateMessageV2.getMessage().getMessageState(), MPFMessageState.ERROR);
    }

    @Test
    public void testHandleResponseErrorGettingS3FileNonRetrryable() {
        Map<String, String> args = Maps.newHashMap();
        args.put("key1", "val1");
        args.put("key2", "val2");
        when(adapter.determineCallerProcessingId()).thenReturn("parent-id");
        parentDeciderMessage.setS3VersionId("latestVersionId");
        when(mpfS3Helper.getAndDecodeS3File(eq(MessageUtils.getLatestMessageStackEntry(responseMessage)), eq(false),
                any(ContextLogger.class)))
                .thenReturn(Single.error(new NonRetryableException("Non retry-able error encountered in error handling")));
        MPFErrorHandlingUtil.handleMessageError(responseIntermediateMessageV2,
                        responseIntermediateMessageV2.getMessage().getStack(),
                        intermediateMessageV2.getMessage().getContext().getHeaders().getStack(),
                        moduleContext, true,
                        new RetryableException("Expected", args), mpfS3Helper)
                .test()
                .assertFailureAndMessage(RetryableException.class, "Expected");
        assertEquals(responseIntermediateMessageV2.getMessage().getMessageState(), MPFMessageState.ERROR);
    }

    @Test
    public void testHandleResponsePreProcessingError() {
        when(adapter.determineCallerProcessingId()).thenReturn("parent-id");
        Message originalParentMessage = MPFBaseUtil.createMockParentDeciderMessage(contextLogger, responseMessage, false)
                .withMessageProcessingId("originalParentProcessingId")
                .withMessageService("originalParentMessageService");
        parentDeciderMessage.setS3VersionId("latestVersionId");
        when(mpfS3Helper.getAndDecodeS3File(eq(MessageUtils.getLatestMessageStackEntry(responseMessage)), eq(false),
                any(ContextLogger.class)))
                .thenReturn(Single.just(originalParentMessage));
        MPFErrorHandlingUtil.handleMessageError(responseIntermediateMessageV2,
                        responseIntermediateMessageV2.getMessage().getStack(),
                        intermediateMessageV2.getMessage().getContext().getHeaders().getStack(),
                        moduleContext, true,
                        new KeyNotFoundException("Key not found"), mpfS3Helper, false)
                .test()
                .assertValue(val -> val.size() == 1)
                .assertValue(val -> ((Message) val.get(0)).getMessageType()
                        .equals(MPF_DECIDER_ERROR_MESSAGE_TYPE))
                .assertValue(val -> {
                    Map<String, Object> stack = ((Message) val.get(0)).getContext().getHeaders().getStack();
                    return "local|app-name|MPFTestBaseHelper|app-name:decider-response:v1|app-name:decider-service:v1"
                            .equals(stack.get(String.valueOf(stack.size() - 1)));
                });
    }

    @Test
    public void testHandleResponseError_nonRetryable() {
        long timeBefore = Instant.now().getEpochSecond();
        List<MessageStackEntry> responseStack = responseIntermediateMessageV2.getMessage().getStack();
        List<MessageStackEntry> originalStack = new ArrayList<>(responseStack);
        responseStack.remove(responseStack.size() - 1);
        MPFErrorHandlingUtil.handleMessageError(responseIntermediateMessageV2, originalStack,
                        intermediateMessageV2.getMessage().getContext().getHeaders().getStack(),
                        moduleContext, true,
                        new IllegalArgumentException("messageType on outgoing response is empty"),
                        mpfS3Helper)
                .test()
                .assertValue(val -> val.size() == 1)
                .assertValue(val -> ((Message) val.get(0)).getMessageType()
                        .equals(MPF_DECIDER_ERROR_MESSAGE_TYPE))
                .assertValue(val -> ((Message) val.get(0)).getMessageService()
                        .equals(originalStack.get(0).getMessageService()))
                .assertValue(val -> ((Message) val.get(0)).getStack().equals(parentDeciderMessage.getStack()))
                .assertValue(val -> ((Message) val.get(0)).getContext().getHeaders().getLicensePlate()
                        .equals(responseMessage.getContext().getHeaders().getLicensePlate()))
                .assertValue(val -> ((Message) val.get(0)).getContext().getHeaders().getLocalizationCode()
                        .equals(responseMessage.getContext().getHeaders().getLocalizationCode()))
                .assertValue(val -> ((Message) val.get(0)).getContext().getHeaders().getPartnerNetworkNodeId()
                        .equals(responseMessage.getContext().getHeaders().getPartnerNetworkNodeId()))
                .assertValue(val -> ((Message) val.get(0)).getContext().getHeaders().getContextualOwner()
                        .equals(responseMessage.getContext().getHeaders().getContextualOwner()))
                .assertValue(val -> ((Message) val.get(0)).getCurrentRetryCount() == 1)
                .assertValue(val -> ((Message) val.get(0)).getMessageError().getTime() > timeBefore)
                .assertValue(val -> ((Message) val.get(0)).getMessageError().getErrorCode()
                        .equals(String.valueOf(DEFAULT_ERROR_CODE)))
                .assertValue(val -> ((Message) val.get(0)).getMessageError().isRetryableError())
                .assertValue(val -> ((Message) val.get(0)).getMessageError().getExceptionClass()
                        .equals("java.lang.IllegalArgumentException"))
                .assertValue(val -> ((Message) val.get(0)).getS3Details().getRequestDetails().getRequestMessageType()
                        .equals(parentDeciderMessage.getMessageType()))
                .assertValue(val -> ((Message) val.get(0)).getS3Details().getRequestDetails().getRequestMessageClass()
                        .equals(parentDeciderMessage.getMessageClass()))
                .assertValue(val -> ((Message) val.get(0)).getS3Details().getRequestDetails().getRequestMessageService()
                        .equals(parentDeciderMessage.getMessageService()))
                .assertValue(val -> ((Message) val.get(0)).getS3Details().getRequestDetails().getRequestPayloadSchemaName()
                        .equals(parentDeciderMessage.getPayloadSchemaName()))
                .assertValue(val -> ((Message) val.get(0)).getS3Details().getRequestDetails().getRequestPayload()
                        .equals(parentDeciderMessage.getPayload()))
                .assertValue(val -> ((Message) val.get(0)).getS3Details().getRequestDetails().getRequestMessageContext()
                        .equals(parentDeciderMessage.getContext()))
                .assertValue(val -> {
                    Data errorPayloadData = Json.decodeValue(((Message) val.get(0)).getPayload(),
                            EnvironmentManagerMpfErrorPayloadV2.class).get().getData();
                    assertEquals(errorPayloadData.getInitiatingMessageType(), parentDeciderMessage.getMessageType());
                    assertEquals(errorPayloadData.getMessageProcessingId(), parentDeciderMessage.getMessageProcessingId());
                    assertEquals(errorPayloadData.getInitiatingMessageService(), parentDeciderMessage.getMessageService());
                    assertEquals(errorPayloadData.getMessageProcessingStartedTime().longValue(), parentDeciderMessage.getMessageProcessingStartedTime());
                    return errorPayloadData.getInitiatingPayload().contains(PARENT_PAYLOAD_ID);
                });
    }

    @Test
    public void testHandleFactNoStackRetry() {
        MessageRetrialConfiguration mockRetrialConfig =
                new MessageRetrialConfiguration().withParkBackOffInSeconds(10).withMaxRetryCount(3);
        int currentRetryCount = 2;
        Message failedMessage = createMockNotificationMessage(context.log(), new MPFBaseUtil.MessagePayload()
                .withId("a".repeat(MessageUtils.MAX_PAYLOAD_SIZE_KAFKA_STORAGE_DEFAULT)))
                .withCurrentRetryCount(currentRetryCount).withStack(new ArrayList<>()).
                withRetrialConfiguration(mockRetrialConfig);
        responseIntermediateMessageV2.setMessage(failedMessage);
        Map<String, Object> originalCallStack = pushMessageToAndGetOriginalStack(responseIntermediateMessageV2);
        MPFErrorHandlingUtil.handleMessageError(responseIntermediateMessageV2, new ArrayList<>(),
                        intermediateMessageV2.getMessage().getContext().getHeaders().getStack(),
                        moduleContext, true, new RetryableException(EXPECTED_ERROR_MESSAGE), mpfS3Helper)
                .test()
                .assertValue(val -> val.size() == 1)
                .assertValue(val -> ((Message) val.get(0)).getMessageType()
                        .equals(MessageTimerUtils.MESSAGE_SERVICE_MANAGER_SUBMIT_MESSAGE_TIMER_V6_TYPE))
                .assertValue(val -> StringUtils.isBlank(((Message) val.get(0)).getMessageService()))
                .assertValue(value -> CURRENT_TL_REGION.equals(((Message) value.get(0)).getDestinationTLRegion()))
                .assertValue(value -> CURRENT_TL_REGION.equals(((Message) value.get(0)).getOriginatingTLRegion()))
                .assertValue(value -> {
                    MessageServiceManagerTimerMessagePayloadV5 timerMessagePayload = decodeSubmitTimerPayloadV5((Message) value.get(0));
                    TimerJsonData timerJsonData = decodeTimerJsonBlob(timerMessagePayload.getData().getJsonBlob());
                    assertTrue(StringUtils.isBlank(MPFBaseUtil.decodeOutboundPresignedS3MessageFile(((Message) value.get(0)).getPayload())));
                    assertEquals(FACT_MESSAGE_TYPE, timerMessagePayload.getData().getMessageType());
                    assertEquals(FACT_MESSAGE_SERVICE, timerJsonData.getMessageService());
                    assertEquals(Long.valueOf(mockRetrialConfig.getMaxRetryCount()), Long.valueOf(timerJsonData.getMaxRetryCount()));
                    assertEquals(Long.valueOf(mockRetrialConfig.getParkBackOffInSeconds()), timerJsonData.getParkBackOffInSeconds());
                    assertEquals(Integer.valueOf(currentRetryCount + 1), timerJsonData.getCurrentRetryCount());
                    assertTrue(timerMessagePayload.getData().getTimerName().contains("pauseDurationTimer-"));
                    assertTrue(timerMessagePayload.getData().getTimerName().contains("_" + APP_NAME));
                    assertEquals(ERROR_RETRY_PARTITION_GROUP, ((Message) value.get(0)).getPartitionGroupConfiguration().getPartitionGroupName());
                    assertEquals(APP_NAME, timerJsonData.getTargetApplication());
                    verifyStackUnchanged(timerJsonData, originalCallStack);
                    return true;
                });
        verify(mpfS3Helper, times(0)).saveMPFMessageToS3(any(Message.class), anyString());
        verify(mpfS3Helper, times(1)).copyPresignedUrlsToMPFS3Location(anyList(), anyMap(),
                anyString(), any(Message.class), any(ContextLogger.class));
    }

    @Test
    public void testHandleFactNoMessageFileRetryableErrorGettingRegions() {
        when(regionUtils.getTlRegions())
                .thenReturn(Single.error(new ServiceTemporaryUnavailableException("Error getting regions")));
        MessageRetrialConfiguration mockRetrialConfig =
                new MessageRetrialConfiguration().withParkBackOffInSeconds(10).withMaxRetryCount(3);
        int currentRetryCount = 2;
        Message failedMessage = createMockNotificationMessage(context.log(), new MPFBaseUtil.MessagePayload()
                .withId("a".repeat(MessageUtils.MAX_PAYLOAD_SIZE_KAFKA_STORAGE_DEFAULT)))
                .withCurrentRetryCount(currentRetryCount).withStack(new ArrayList<>()).
                withRetrialConfiguration(mockRetrialConfig);
        responseIntermediateMessageV2.setMessage(failedMessage);
        MPFErrorHandlingUtil.handleMessageError(responseIntermediateMessageV2, new ArrayList<>(),
                        intermediateMessageV2.getMessage().getContext().getHeaders().getStack(),
                        moduleContext, true, new RetryableException(EXPECTED_ERROR_MESSAGE), mpfS3Helper)
                .test()
                .assertFailureAndMessage(MPFPostProcessingException.class, ENCOUNTERED_ERROR_DURING_ERROR_HANDLING + "expected error");
    }

    @Test
    public void testHandleFactNoStackRetryJs() {
        MessageRetrialConfiguration mockRetrialConfig =
                new MessageRetrialConfiguration().withParkBackOffInSeconds(10).withMaxRetryCount(3);
        int currentRetryCount = 2;
        Message failedMessage = createMockNotificationMessage(context.log(), new MPFBaseUtil.MessagePayload()
                .withId("a".repeat(MessageUtils.MAX_PAYLOAD_SIZE_KAFKA_STORAGE_DEFAULT)))
                .withCurrentRetryCount(currentRetryCount).withStack(new ArrayList<>()).
                withRetrialConfiguration(mockRetrialConfig);
        responseIntermediateMessageV2.setMessage(failedMessage);
        responseIntermediateMessageV2.setContext(contextJs);
        setupContextJs();
        MPFErrorHandlingUtil.handleMessageError(responseIntermediateMessageV2, new ArrayList<>(),
                        intermediateMessageV2.getMessage().getContext().getHeaders().getStack(),
                        moduleContext, true, new RetryableException(EXPECTED_ERROR_MESSAGE), mpfS3Helper)
                .test()
                .assertValue(val -> val.size() == 1)
                .assertValue(val -> ((Message) val.get(0)).getMessageType()
                        .equals(MessageTimerUtils.MESSAGE_SERVICE_MANAGER_SUBMIT_MESSAGE_TIMER_V6_TYPE))
                .assertValue(val -> StringUtils.isBlank(((Message) val.get(0)).getMessageService()))
                .assertValue(value -> CURRENT_TL_REGION.equals(((Message) value.get(0)).getDestinationTLRegion()))
                .assertValue(value -> CURRENT_TL_REGION.equals(((Message) value.get(0)).getOriginatingTLRegion()))
                .assertValue(value -> {
                    MessageServiceManagerTimerMessagePayloadV5 timerMessagePayload = decodeSubmitTimerPayloadV5((Message) value.get(0));
                    TimerJsonData timerJsonData = decodeTimerJsonBlob(timerMessagePayload.getData().getJsonBlob());
                    assertTrue(StringUtils.isBlank(MPFBaseUtil.decodeOutboundPresignedS3MessageFile(((Message) value.get(0)).getPayload())));
                    assertEquals(FACT_MESSAGE_TYPE, timerMessagePayload.getData().getMessageType());
                    assertEquals(FACT_MESSAGE_SERVICE, timerJsonData.getMessageService());
                    assertEquals(Long.valueOf(mockRetrialConfig.getMaxRetryCount()), Long.valueOf(timerJsonData.getMaxRetryCount()));
                    assertEquals(Long.valueOf(mockRetrialConfig.getParkBackOffInSeconds()), timerJsonData.getParkBackOffInSeconds());
                    assertEquals(Integer.valueOf(currentRetryCount + 1), timerJsonData.getCurrentRetryCount());
                    assertTrue(timerMessagePayload.getData().getTimerName().contains("pauseDurationTimer-"));
                    assertTrue(timerMessagePayload.getData().getTimerName().contains("_" + APP_NAME));
                    assertEquals(APP_NAME, timerJsonData.getTargetApplication());
                    return true;
                });
        verify(mpfS3Helper, times(0)).saveMPFMessageToS3(any(Message.class), anyString());
        verify(mpfS3Helper, times(1)).copyPresignedUrlsToMPFS3Location(anyList(), anyMap(),
                anyString(), any(Message.class), any(ContextLogger.class));
    }

    @Test
    public void testHandleFactNoStackNoRetry() {
        MessageRetrialConfiguration mockRetrialConfig =
                new MessageRetrialConfiguration().withParkBackOffInSeconds(10).withMaxRetryCount(3);
        int currentRetryCount = 2;
        Message failedMessage = createMockNotificationMessage(context.log(), new MPFBaseUtil.MessagePayload()
                .withId("a".repeat(MessageUtils.MAX_PAYLOAD_SIZE_KAFKA_STORAGE_DEFAULT)))
                .withCurrentRetryCount(currentRetryCount).withStack(new ArrayList<>()).
                withRetrialConfiguration(mockRetrialConfig);
        responseIntermediateMessageV2.setMessage(failedMessage);
        MPFErrorHandlingUtil.handleMessageError(responseIntermediateMessageV2, new ArrayList<>(),
                        intermediateMessageV2.getMessage().getContext().getHeaders().getStack(),
                        moduleContext, true, new NonRetryableException(EXPECTED_ERROR_MESSAGE), mpfS3Helper)
                .test()
                .assertError(NonRetryableException.class);
    }

    @Test
    public void testHandleFactRetry_uploadMessageFileSinceNotPresentInS3() {
        Message failedMessage = createMockNotificationMessage(context.log(), new MPFBaseUtil.MessagePayload()
                .withId("a".repeat(MessageUtils.MAX_PAYLOAD_SIZE_KAFKA_STORAGE_DEFAULT)))
                .withS3VersionId(null);

        responseIntermediateMessageV2.setMessage(failedMessage);
        MPFErrorHandlingUtil.handleMessageError(responseIntermediateMessageV2, new ArrayList<>(),
                        intermediateMessageV2.getMessage().getContext().getHeaders().getStack(),
                        moduleContext, true, new RetryableException(EXPECTED_ERROR_MESSAGE), mpfS3Helper)
                .test()
                .assertNoErrors();

        verify(mpfS3Helper, times(1)).saveMPFMessageToS3(eq(failedMessage), eq(failedMessage.getS3MessageKey()));
    }

    @Test
    public void testHandleFactRetry_uploadMessageFileSinceNotPresentInS3_errorInUploadingFile() {
        Message failedMessage = createMockNotificationMessage(context.log(), new MPFBaseUtil.MessagePayload()
                .withId("a".repeat(MessageUtils.MAX_PAYLOAD_SIZE_KAFKA_STORAGE_DEFAULT)))
                .withS3VersionId(null);

        RuntimeException mockErr = new RuntimeException("mock exception");
        when(mpfS3Helper.saveMPFMessageToS3(eq(failedMessage), eq(failedMessage.getS3MessageKey())))
                .thenReturn(Single.error(mockErr));

        ContextLogger spiedLogger = spy(contextLogger);
        responseIntermediateMessageV2.setMessage(failedMessage);
        responseIntermediateMessageV2.setContextLogger(spiedLogger);

        MPFErrorHandlingUtil.handleMessageError(responseIntermediateMessageV2, new ArrayList<>(),
                        intermediateMessageV2.getMessage().getContext().getHeaders().getStack(),
                        moduleContext, true, new RetryableException(EXPECTED_ERROR_MESSAGE), mpfS3Helper)
                .test()
                .assertNoErrors();

        verify(mpfS3Helper, times(1)).saveMPFMessageToS3(eq(failedMessage), eq(failedMessage.getS3MessageKey()));
        verify(spiedLogger, times(1)).error(eq("Failed to upload message file to S3 with message key: " + failedMessage.getS3MessageKey()), eq(mockErr));
    }

    @Test
    public void testHandleS3ThrottlingExceptionNoRetry() {
        MessageRetrialConfiguration mockRetrialConfig =
                new MessageRetrialConfiguration().withParkBackOffInSeconds(10).withMaxRetryCount(3);
        int currentRetryCount = 0;
        Message failedMessage = createMockNotificationMessage(context.log(), new MPFBaseUtil.MessagePayload()
                .withId("a".repeat(MessageUtils.MAX_PAYLOAD_SIZE_KAFKA_STORAGE_DEFAULT)))
                .withCurrentRetryCount(currentRetryCount).withStack(new ArrayList<>()).
                withRetrialConfiguration(mockRetrialConfig);
        responseIntermediateMessageV2.setMessage(failedMessage);
        MPFErrorHandlingUtil.handleMessageError(responseIntermediateMessageV2, new ArrayList<>(),
                        intermediateMessageV2.getMessage().getContext().getHeaders().getStack(),
                        moduleContext, true, getMockS3ThrottlingException(), mpfS3Helper)
                .test()
                .assertError(S3Exception.class);
    }

    @Test
    public void testHandleRequestNoStackRetry() {
        MessageRetrialConfiguration mockRetrialConfig =
                new MessageRetrialConfiguration().withParkBackOffInSeconds(10).withMaxRetryCount(3);
        int currentRetryCount = 2;
        Message response = createMockDeciderResponseMessage(context.log(),
                new MPFBaseUtil.MessagePayload().withId("a".repeat(MessageUtils.MAX_PAYLOAD_SIZE_KAFKA_STORAGE_DEFAULT)))
                .withRetrialConfiguration(mockRetrialConfig);
        Message failedMessage = createMockActivityMessage(context.log(), new MPFBaseUtil.MessagePayload()
                .withId("a".repeat(MessageUtils.MAX_PAYLOAD_SIZE_KAFKA_STORAGE_DEFAULT)))
                .withCurrentRetryCount(currentRetryCount)
                .withStack(new ArrayList<>())
                .withRetrialConfiguration(mockRetrialConfig)
                .withPartitionGroupConfiguration(MPFBaseUtil.createMockPartitionGroupConfiguration());
        responseIntermediateMessageV2.setMessage(failedMessage);
        MPFErrorHandlingUtil.handleMessageError(responseIntermediateMessageV2, new ArrayList<>(),
                        intermediateMessageV2.getMessage().getContext().getHeaders().getStack(),
                        moduleContext, true, new RetryableException(EXPECTED_ERROR_MESSAGE), mpfS3Helper)
                .test()
                .assertValue(val -> val.size() == 1)
                .assertValue(val -> ((Message) val.get(0)).getMessageType()
                        .equals(MessageTimerUtils.MESSAGE_SERVICE_MANAGER_SUBMIT_MESSAGE_TIMER_V6_TYPE))
                .assertValue(val -> StringUtils.isBlank(((Message) val.get(0)).getMessageService()))
                .assertValue(value -> CURRENT_TL_REGION.equals(((Message) value.get(0)).getDestinationTLRegion()))
                .assertValue(value -> CURRENT_TL_REGION.equals(((Message) value.get(0)).getOriginatingTLRegion()))
                .assertValue(value -> {
                    MessageServiceManagerTimerMessagePayloadV5 timerMessagePayload = decodeSubmitTimerPayloadV5((Message) value.get(0));
                    TimerJsonData timerJsonData = decodeTimerJsonBlob(timerMessagePayload.getData().getJsonBlob());
                    assertTrue(StringUtils.isBlank(MPFBaseUtil.decodeOutboundPresignedS3MessageFile(((Message) value.get(0)).getPayload())));
                    assertEquals(ACTIVITY_MESSAGE_TYPE, timerMessagePayload.getData().getMessageType());
                    assertEquals(ACTIVITY_MESSAGE_SERVICE, timerJsonData.getMessageService());
                    assertEquals(Long.valueOf(mockRetrialConfig.getMaxRetryCount()), Long.valueOf(timerJsonData.getMaxRetryCount()));
                    assertEquals(Long.valueOf(mockRetrialConfig.getParkBackOffInSeconds()), timerJsonData.getParkBackOffInSeconds());
                    assertEquals(Integer.valueOf(currentRetryCount + 1), timerJsonData.getCurrentRetryCount());
                    assertEquals(failedMessage.getPartitionGroupConfiguration().getPartitionKey(),
                            timerJsonData.getPartitionGroupConfiguration().getPartitionKey());
                    assertEquals(failedMessage.getPartitionGroupConfiguration().getPartitionGroupName(),
                            timerJsonData.getPartitionGroupConfiguration().getPartitionGroupName());
                    assertEquals(failedMessage.getPartitionGroupConfiguration().getResponsePartitionGroupName(),
                            timerJsonData.getPartitionGroupConfiguration().getResponsePartitionGroupName());
                    assertEquals(failedMessage.getPartitionGroupConfiguration().getResponsePartitionKey(),
                            timerJsonData.getPartitionGroupConfiguration().getResponsePartitionKey());
                    assertTrue(timerMessagePayload.getData().getTimerName().contains("pauseDurationTimer-"));
                    assertFalse(timerMessagePayload.getData().getTimerName().contains("_" + APP_NAME));
                    assertNull(timerJsonData.getTargetApplication());
                    return true;
                });
        verify(mpfS3Helper, times(0)).saveMPFMessageToS3(any(Message.class), anyString());
        verify(mpfS3Helper, times(1)).copyPresignedUrlsToMPFS3Location(anyList(), anyMap(),
                eq(response.getPayloadSchemaName()), any(Message.class), any(ContextLogger.class));
    }

    @Test
    public void testHandleRequestNoStackNoRetryJs() {
        MessageRetrialConfiguration mockRetrialConfig =
                new MessageRetrialConfiguration().withParkBackOffInSeconds(10).withMaxRetryCount(3);
        int currentRetryCount = 2;
        Message response = createMockDeciderResponseMessage(context.log(),
                new MPFBaseUtil.MessagePayload().withId("a".repeat(MessageUtils.MAX_PAYLOAD_SIZE_KAFKA_STORAGE_DEFAULT)))
                .withRetrialConfiguration(mockRetrialConfig);
        Message failedMessage = createMockActivityMessage(context.log(), new MPFBaseUtil.MessagePayload()
                .withId("a".repeat(MessageUtils.MAX_PAYLOAD_SIZE_KAFKA_STORAGE_DEFAULT)))
                .withCurrentRetryCount(currentRetryCount).withStack(new ArrayList<>()).
                withRetrialConfiguration(mockRetrialConfig);
        responseIntermediateMessageV2.setMessage(failedMessage);
        setupContextJs();
        MPFErrorHandlingUtil.handleMessageError(responseIntermediateMessageV2, new ArrayList<>(),
                        intermediateMessageV2.getMessage().getContext().getHeaders().getStack(),
                        moduleContext, true, new RetryableException(EXPECTED_ERROR_MESSAGE), mpfS3Helper)
                .test()
                .assertValue(val -> val.size() == 1)
                .assertValue(val -> ((Message) val.get(0)).getMessageType()
                        .equals(MessageTimerUtils.MESSAGE_SERVICE_MANAGER_SUBMIT_MESSAGE_TIMER_V6_TYPE))
                .assertValue(val -> StringUtils.isBlank(((Message) val.get(0)).getMessageService()))
                .assertValue(value -> CURRENT_TL_REGION.equals(((Message) value.get(0)).getDestinationTLRegion()))
                .assertValue(value -> CURRENT_TL_REGION.equals(((Message) value.get(0)).getOriginatingTLRegion()))
                .assertValue(value -> {
                    MessageServiceManagerTimerMessagePayloadV5 timerMessagePayload = decodeSubmitTimerPayloadV5((Message) value.get(0));
                    TimerJsonData timerJsonData = decodeTimerJsonBlob(timerMessagePayload.getData().getJsonBlob());
                    assertTrue(StringUtils.isBlank(MPFBaseUtil.decodeOutboundPresignedS3MessageFile(((Message) value.get(0)).getPayload())));
                    assertEquals(ACTIVITY_MESSAGE_TYPE, timerMessagePayload.getData().getMessageType());
                    assertEquals(ACTIVITY_MESSAGE_SERVICE, timerJsonData.getMessageService());
                    assertEquals(Long.valueOf(mockRetrialConfig.getMaxRetryCount()), Long.valueOf(timerJsonData.getMaxRetryCount()));
                    assertEquals(Long.valueOf(mockRetrialConfig.getParkBackOffInSeconds()), timerJsonData.getParkBackOffInSeconds());
                    assertEquals(Integer.valueOf(currentRetryCount + 1), timerJsonData.getCurrentRetryCount());
                    assertTrue(timerMessagePayload.getData().getTimerName().contains("pauseDurationTimer-"));
                    assertFalse(timerMessagePayload.getData().getTimerName().contains("_" + APP_NAME));
                    assertNull(timerJsonData.getTargetApplication());
                    return true;
                });;
        verify(mpfS3Helper, times(0)).saveMPFMessageToS3(any(Message.class), anyString());
        verify(mpfS3Helper, times(1)).copyPresignedUrlsToMPFS3Location(anyList(), anyMap(),
                eq(response.getPayloadSchemaName()), any(Message.class), any(ContextLogger.class));
    }

    @Test
    public void testHandleRequestNoStackNoRetry() {
        MessageRetrialConfiguration mockRetrialConfig =
                new MessageRetrialConfiguration().withParkBackOffInSeconds(10).withMaxRetryCount(3);
        int currentRetryCount = 2;
        Message failedMessage = createMockActivityMessage(context.log(), new MPFBaseUtil.MessagePayload()
                .withId("a".repeat(MessageUtils.MAX_PAYLOAD_SIZE_KAFKA_STORAGE_DEFAULT)))
                .withCurrentRetryCount(currentRetryCount).withStack(new ArrayList<>()).
                withRetrialConfiguration(mockRetrialConfig);
        responseIntermediateMessageV2.setMessage(failedMessage);
        MPFErrorHandlingUtil.handleMessageError(responseIntermediateMessageV2, new ArrayList<>(),
                        intermediateMessageV2.getMessage().getContext().getHeaders().getStack(),
                        moduleContext, true, new NonRetryableException(EXPECTED_ERROR_MESSAGE), mpfS3Helper)
                .test()
                .assertError(NonRetryableException.class);
    }

    @Test
    public void testHandleMultiRegionResponseNoStackError() {
        MessageRetrialConfiguration mockRetrialConfig =
                new MessageRetrialConfiguration().withParkBackOffInSeconds(10).withMaxRetryCount(3);
        int currentRetryCount = 2;
        Message multiRegionResponse = createMockMultiRegionResponseMessage(createMockDeciderResponseMessage(context.log(),
                new MPFBaseUtil.MessagePayload().withId("a".repeat(MessageUtils.MAX_PAYLOAD_SIZE_KAFKA_STORAGE_DEFAULT)))
                .withRetrialConfiguration(mockRetrialConfig));
        Message failedMessage = createMockActivityOutboundMessage(multiRegionResponse,
                createMockOutboundPresignedFilePayload(multiRegionResponse, mpfS3Helper), context.log())
                .withCurrentRetryCount(currentRetryCount).withStack(new ArrayList<>());
        responseIntermediateMessageV2.setMessage(failedMessage);
        MPFErrorHandlingUtil.handleMessageError(responseIntermediateMessageV2, new ArrayList<>(),
                        intermediateMessageV2.getMessage().getContext().getHeaders().getStack(),
                        moduleContext, true, new RetryableException("Expected"),
                        mpfS3Helper)
                .test()
                .assertError(RetryableException.class);
    }

    @Test
    public void testHandleRequestNullStackRetry() {
        MessageRetrialConfiguration mockRetrialConfig =
                new MessageRetrialConfiguration().withParkBackOffInSeconds(10).withMaxRetryCount(3);
        int currentRetryCount = 2;
        Message response = createMockDeciderResponseMessage(context.log(),
                new MPFBaseUtil.MessagePayload().withId("a".repeat(MessageUtils.MAX_PAYLOAD_SIZE_KAFKA_STORAGE_DEFAULT)))
                .withRetrialConfiguration(mockRetrialConfig);
        Message failedMessage = createMockActivityMessage(context.log(), new MPFBaseUtil.MessagePayload()
                .withId("a".repeat(MessageUtils.MAX_PAYLOAD_SIZE_KAFKA_STORAGE_DEFAULT)))
                .withCurrentRetryCount(currentRetryCount).withStack(null).
                withRetrialConfiguration(mockRetrialConfig);
        responseIntermediateMessageV2.setMessage(failedMessage);
        Map<String, Object> originalStack = pushMessageToAndGetOriginalStack(responseIntermediateMessageV2);
        responseIntermediateMessageV2.setDecodedPayload(Json.decodeValue(failedMessage.getPayload(), EnvironmentManagerMpfErrorPayloadV2.class).get());
        MPFErrorHandlingUtil.handleMessageError(responseIntermediateMessageV2, null, originalStack,
                        moduleContext, true, new RetryableException(EXPECTED_ERROR_MESSAGE), mpfS3Helper)
                .test()
                .assertValue(val -> val.size() == 1)
                .assertValue(val -> ((Message) val.get(0)).getMessageType()
                        .equals(MessageTimerUtils.MESSAGE_SERVICE_MANAGER_SUBMIT_MESSAGE_TIMER_V6_TYPE))
                .assertValue(val -> StringUtils.isBlank(((Message) val.get(0)).getMessageService()))
                .assertValue(value -> CURRENT_TL_REGION.equals(((Message) value.get(0)).getDestinationTLRegion()))
                .assertValue(value -> CURRENT_TL_REGION.equals(((Message) value.get(0)).getOriginatingTLRegion()))
                .assertValue(value -> {
                    MessageServiceManagerTimerMessagePayloadV5 timerMessagePayload = decodeSubmitTimerPayloadV5((Message) value.get(0));
                    TimerJsonData timerJsonData = decodeTimerJsonBlob(timerMessagePayload.getData().getJsonBlob());
                    assertTrue(StringUtils.isBlank(MPFBaseUtil.decodeOutboundPresignedS3MessageFile(((Message) value.get(0)).getPayload())));
                    assertEquals(ACTIVITY_MESSAGE_TYPE, timerMessagePayload.getData().getMessageType());
                    assertEquals(ACTIVITY_MESSAGE_SERVICE, timerJsonData.getMessageService());
                    assertEquals(Long.valueOf(mockRetrialConfig.getMaxRetryCount()), Long.valueOf(timerJsonData.getMaxRetryCount()));
                    assertEquals(Long.valueOf(mockRetrialConfig.getParkBackOffInSeconds()), timerJsonData.getParkBackOffInSeconds());
                    assertEquals(Integer.valueOf(currentRetryCount + 1), timerJsonData.getCurrentRetryCount());
                    assertTrue(timerMessagePayload.getData().getTimerName().contains("pauseDurationTimer-"));
                    verifyStackUnchanged(timerJsonData, originalStack);
                    return true;
                });;
        verify(mpfS3Helper, times(0)).saveMPFMessageToS3(any(Message.class), anyString());
        verify(mpfS3Helper, times(1)).copyPresignedUrlsToMPFS3Location(anyList(), anyMap(),
                eq(response.getPayloadSchemaName()), any(Message.class), any(ContextLogger.class));
    }

    @Test
    public void testHandleMultiRegionResponseNullStackError() {
        MessageRetrialConfiguration mockRetrialConfig =
                new MessageRetrialConfiguration().withParkBackOffInSeconds(10).withMaxRetryCount(3);
        int currentRetryCount = 2;

        Message multiRegionResponse = createMockMultiRegionResponseMessage(createMockDeciderResponseMessage(context.log(),
                new MPFBaseUtil.MessagePayload().withId("a".repeat(MessageUtils.MAX_PAYLOAD_SIZE_KAFKA_STORAGE_DEFAULT)))
                .withRetrialConfiguration(mockRetrialConfig));
        Message failedMessage = createMockActivityOutboundMessage(multiRegionResponse,
                createMockOutboundPresignedFilePayload(multiRegionResponse, mpfS3Helper), context.log())
                .withCurrentRetryCount(currentRetryCount).withStack(null).withRetrialConfiguration(mockRetrialConfig);
        responseIntermediateMessageV2.setMessage(failedMessage);
        MPFErrorHandlingUtil.handleMessageError(responseIntermediateMessageV2, null,
                        intermediateMessageV2.getMessage().getContext().getHeaders().getStack(),
                        moduleContext, true, new RetryableException("Expected"),
                        mpfS3Helper)
                .test()
                .assertError(RetryableException.class);
    }

    @Test
    public void testHandleRequestNoStackErrorExceedsRetries() {
        MessageRetrialConfiguration mockRetrialConfig =
                new MessageRetrialConfiguration().withParkBackOffInSeconds(10).withMaxRetryCount(3);
        int currentRetryCount = 3;
        Message response = createMockDeciderResponseMessage(context.log(),
                new MPFBaseUtil.MessagePayload().withId("a".repeat(MessageUtils.MAX_PAYLOAD_SIZE_KAFKA_STORAGE_DEFAULT)))
                .withRetrialConfiguration(mockRetrialConfig);
        Message failedMessage = createMockActivityMessage(context.log(), new MPFBaseUtil.MessagePayload()
                .withId("a".repeat(MessageUtils.MAX_PAYLOAD_SIZE_KAFKA_STORAGE_DEFAULT)))
                .withCurrentRetryCount(currentRetryCount).withStack(new ArrayList<>()).
                withRetrialConfiguration(mockRetrialConfig);
        responseIntermediateMessageV2.setMessage(failedMessage);
        MPFErrorHandlingUtil.handleMessageError(responseIntermediateMessageV2, new ArrayList<>(),
                        intermediateMessageV2.getMessage().getContext().getHeaders().getStack(),
                        moduleContext, true, new RetryableException(EXPECTED_ERROR_MESSAGE), mpfS3Helper)
                .test()
                .awaitCount(1)
                .assertError(RetryableException.class)
                .assertErrorMessage(EXPECTED_ERROR_MESSAGE);
        verify(mpfS3Helper, times(0)).saveMPFMessageToS3(any(Message.class), anyString());
        verify(mpfS3Helper, times(0)).putObjectAsBytes(eq(MessageKeyUtils.createS3TransferMessageKeyForSelf(response)),
                any(), eq(S3TypeEnum.TRANSFER));
        verify(mpfS3Helper, times(0)).copyPresignedUrlsToMPFS3Location(anyList(), anyMap(),
                eq(response.getPayloadSchemaName()), any(Message.class), any(ContextLogger.class));
    }

    @Test
    public void testHandleRequestNullStackErrorExceedsRetries() {
        MessageRetrialConfiguration mockRetrialConfig =
                new MessageRetrialConfiguration().withParkBackOffInSeconds(10).withMaxRetryCount(3);
        int currentRetryCount = 3;
        Message response = createMockDeciderResponseMessage(context.log(),
                new MPFBaseUtil.MessagePayload().withId("a".repeat(MessageUtils.MAX_PAYLOAD_SIZE_KAFKA_STORAGE_DEFAULT)))
                .withRetrialConfiguration(mockRetrialConfig);
        Message failedMessage = createMockActivityMessage(context.log(), new MPFBaseUtil.MessagePayload()
                .withId("a".repeat(MessageUtils.MAX_PAYLOAD_SIZE_KAFKA_STORAGE_DEFAULT)))
                .withCurrentRetryCount(currentRetryCount).withStack(null).
                withRetrialConfiguration(mockRetrialConfig);
        responseIntermediateMessageV2.setMessage(failedMessage);
        MPFErrorHandlingUtil.handleMessageError(responseIntermediateMessageV2, null,
                        intermediateMessageV2.getMessage().getContext().getHeaders().getStack(),
                        moduleContext, true, new RetryableException(EXPECTED_ERROR_MESSAGE), mpfS3Helper)
                .test()
                .awaitCount(1)
                .assertError(RetryableException.class)
                .assertErrorMessage(EXPECTED_ERROR_MESSAGE);
        verify(mpfS3Helper, times(0)).saveMPFMessageToS3(any(Message.class), anyString());
        verify(mpfS3Helper, times(0)).putObjectAsBytes(eq(MessageKeyUtils.createS3TransferMessageKeyForSelf(response)),
                any(), eq(S3TypeEnum.TRANSFER));
        verify(mpfS3Helper, times(0)).copyPresignedUrlsToMPFS3Location(anyList(), anyMap(),
                eq(response.getPayloadSchemaName()), any(Message.class), any(ContextLogger.class));
    }

    @Test
    public void testHandleFactNoStackErrorExceedsRetries() {
        MessageRetrialConfiguration mockRetrialConfig =
                new MessageRetrialConfiguration().withParkBackOffInSeconds(10).withMaxRetryCount(3);
        int currentRetryCount = 3;
        Message failedMessage = createMockNotificationMessage(context.log(), new MPFBaseUtil.MessagePayload()
                .withId("a".repeat(MessageUtils.MAX_PAYLOAD_SIZE_KAFKA_STORAGE_DEFAULT)))
                .withCurrentRetryCount(currentRetryCount).withStack(new ArrayList<>()).
                withRetrialConfiguration(mockRetrialConfig);
        responseIntermediateMessageV2.setMessage(failedMessage);
        MPFErrorHandlingUtil.handleMessageError(responseIntermediateMessageV2, new ArrayList<>(),
                        intermediateMessageV2.getMessage().getContext().getHeaders().getStack(),
                        moduleContext, true, new RetryableException(EXPECTED_ERROR_MESSAGE), mpfS3Helper)
                .test()
                .awaitCount(1)
                .assertError(RetryableException.class)
                .assertErrorMessage(EXPECTED_ERROR_MESSAGE);
        verify(mpfS3Helper, times(0)).saveMPFMessageToS3(any(Message.class), anyString());
        verify(mpfS3Helper, times(0)).putObjectAsBytes(anyString(),
                any(), eq(S3TypeEnum.TRANSFER));
        verify(mpfS3Helper, times(0)).copyPresignedUrlsToMPFS3Location(anyList(), anyMap(),
                anyString(), any(Message.class), any(ContextLogger.class));
    }

    @Test
    public void testHandleResponseParentEmptyStackRetry() {
        MessageRetrialConfiguration mockRetrialConfig =
                new MessageRetrialConfiguration().withParkBackOffInSeconds(10).withMaxRetryCount(3);
        parentDeciderMessage.getStack().clear();
        responseIntermediateMessageV2.getMessage().setRetrialConfiguration(mockRetrialConfig);
        Map<String, Object> originalCallStack = pushMessageToAndGetOriginalStack(responseIntermediateMessageV2);
        MPFErrorHandlingUtil.handleMessageError(responseIntermediateMessageV2,
                        responseIntermediateMessageV2.getMessage().getStack(),
                        intermediateMessageV2.getMessage().getContext().getHeaders().getStack(),
                        moduleContext, true, new RetryableException("Expected"),
                        mpfS3Helper)
                .test()
                .assertNoErrors()
                .assertValue(val -> val.size() == 1)
                .assertValue(val -> ((Message) val.get(0)).getMessageType()
                        .equals(MessageTimerUtils.MESSAGE_SERVICE_MANAGER_SUBMIT_MESSAGE_TIMER_V6_TYPE))
                .assertValue(val -> StringUtils.isBlank(((Message) val.get(0)).getMessageService()))
                .assertValue(value -> CURRENT_TL_REGION.equals(((Message) value.get(0)).getDestinationTLRegion()))
                .assertValue(value -> CURRENT_TL_REGION.equals(((Message) value.get(0)).getOriginatingTLRegion()))
                .assertValue(value -> {
                    MessageServiceManagerTimerMessagePayloadV5 timerMessagePayload = decodeSubmitTimerPayloadV5((Message) value.get(0));
                    TimerJsonData timerJsonData = decodeTimerJsonBlob(timerMessagePayload.getData().getJsonBlob());
                    assertTrue(StringUtils.isBlank(MPFBaseUtil.decodeOutboundPresignedS3MessageFile(((Message) value.get(0)).getPayload())));
                    assertEquals(DECIDER_RESPONSE_MESSAGE_TYPE, timerMessagePayload.getData().getMessageType());
                    assertEquals(DECIDER_MESSAGE_SERVICE, timerJsonData.getMessageService());
                    assertEquals(Long.valueOf(mockRetrialConfig.getMaxRetryCount()), Long.valueOf(timerJsonData.getMaxRetryCount()));
                    assertEquals(Long.valueOf(mockRetrialConfig.getParkBackOffInSeconds()), timerJsonData.getParkBackOffInSeconds());
                    assertTrue(timerMessagePayload.getData().getTimerName().contains("pauseDurationTimer-"));
                    assertFalse(timerMessagePayload.getData().getTimerName().contains("_" + APP_NAME));
                    assertNull(timerJsonData.getTargetApplication());
                    verifyStackUnchanged(timerJsonData, originalCallStack);
                    return true;
                });;
        verify(mpfS3Helper, times(0)).saveMPFMessageToS3(any(Message.class), anyString());
        verify(mpfS3Helper, times(1)).copyPresignedUrlsToMPFS3Location(anyList(), anyMap(),
                anyString(), any(Message.class), any(ContextLogger.class));
    }

    @Test
    public void testHandleResponseParentEmptyStackRetryJs() {
        MessageRetrialConfiguration mockRetrialConfig =
                new MessageRetrialConfiguration().withParkBackOffInSeconds(10).withMaxRetryCount(3);
        parentDeciderMessage.getStack().clear();
        responseIntermediateMessageV2.setContext(contextJs);
        responseIntermediateMessageV2.getMessage().setRetrialConfiguration(mockRetrialConfig);
        setupContextJs();
        MPFErrorHandlingUtil.handleMessageError(responseIntermediateMessageV2,
                        responseIntermediateMessageV2.getMessage().getStack(),
                        intermediateMessageV2.getMessage().getContext().getHeaders().getStack(),
                        moduleContext, true, new RetryableException("Expected"),
                        mpfS3Helper)
                .test()
                .assertNoErrors()
                .assertValue(val -> val.size() == 1)
                .assertValue(val -> ((Message) val.get(0)).getMessageType()
                        .equals(MessageTimerUtils.MESSAGE_SERVICE_MANAGER_SUBMIT_MESSAGE_TIMER_V6_TYPE))
                .assertValue(val -> StringUtils.isBlank(((Message) val.get(0)).getMessageService()))
                .assertValue(value -> CURRENT_TL_REGION.equals(((Message) value.get(0)).getDestinationTLRegion()))
                .assertValue(value -> CURRENT_TL_REGION.equals(((Message) value.get(0)).getOriginatingTLRegion()))
                .assertValue(value -> {
                    MessageServiceManagerTimerMessagePayloadV5 timerMessagePayload = decodeSubmitTimerPayloadV5((Message) value.get(0));
                    TimerJsonData timerJsonData = decodeTimerJsonBlob(timerMessagePayload.getData().getJsonBlob());
                    assertTrue(StringUtils.isBlank(MPFBaseUtil.decodeOutboundPresignedS3MessageFile(((Message) value.get(0)).getPayload())));
                    assertEquals(DECIDER_RESPONSE_MESSAGE_TYPE, timerMessagePayload.getData().getMessageType());
                    assertEquals(DECIDER_MESSAGE_SERVICE, timerJsonData.getMessageService());
                    assertEquals(Long.valueOf(mockRetrialConfig.getMaxRetryCount()), Long.valueOf(timerJsonData.getMaxRetryCount()));
                    assertEquals(Long.valueOf(mockRetrialConfig.getParkBackOffInSeconds()), timerJsonData.getParkBackOffInSeconds());
                    assertTrue(timerMessagePayload.getData().getTimerName().contains("pauseDurationTimer-"));
                    assertFalse(timerMessagePayload.getData().getTimerName().contains("_" + APP_NAME));
                    assertNull(timerJsonData.getTargetApplication());
                    return true;
                });;
        verify(mpfS3Helper, times(0)).saveMPFMessageToS3(any(Message.class), anyString());
        verify(mpfS3Helper, times(1)).copyPresignedUrlsToMPFS3Location(anyList(), anyMap(),
                anyString(), any(Message.class), any(ContextLogger.class));
    }

    @Test
    public void testHandleResponseParentEmptyStackNoRetry() {
        parentDeciderMessage.getStack().clear();
        MPFErrorHandlingUtil.handleMessageError(responseIntermediateMessageV2,
                        responseIntermediateMessageV2.getMessage().getStack(),
                        intermediateMessageV2.getMessage().getContext().getHeaders().getStack(),
                        moduleContext, true, new NonRetryableException("Expected"),
                        mpfS3Helper)
                .test()
                .assertError(NonRetryableException.class);
    }

    @Test
    public void testCreateErrorMessageForDLQFact() {
        Message failedMessage = createMockNotificationMessage(context.log())
                .withOriginatingTLRegion(OTHER_REGION)
                .withPartitionGroupConfiguration(new PartitionGroupConfiguration()
                        .withPartitionGroupName(PARTITION_GROUP_NAME))
                .withMessagePublishedTime(0)
                .withMessageProcessingStartedTime(0);
        long testStartTime = getTimeNow();
        failedMessage.setMessagePublishedTime(testStartTime);
        MPFErrorHandlingUtil.createMpfErrorMessageForDLQ(context.log(), failedMessage,
                new RetryableException("Expected"), mpfS3Helper, moduleContext, DEAD_LETTER_QUEUE)
                .doOnSuccess(message -> {
                    MpfDlqManagerIndexDlqMessageTypeDefV1 payload = Json.decodeValue(message.getPayload(),
                            MpfDlqManagerIndexDlqMessageTypeDefV1.class).get();
                    assertEquals(failedMessage.getS3MessageKey(), payload.getData().getMessageFilePreSignedUrl());
                    assertEquals(APP_NAME, payload.getData().getDlqMessage().getMessageFailedAtApplication());
                    assertTrue(payload.getData().getDlqMessage().getMessageFailedAtTimestamp() <= getTimeNow()
                            && payload.getData().getDlqMessage().getMessageFailedAtTimestamp() >= testStartTime);
                    assertEquals(RetryableException.class.getCanonicalName(), payload.getData().getDlqMessage().getExceptionClass());
                    assertEquals("Expected", payload.getData().getDlqMessage().getErrorMessage());
                    assertEquals(DEAD_LETTER_QUEUE, payload.getData().getDlqMessage().getDlqTopicName());
                    assertEquals(FACT_MESSAGE_TYPE, payload.getData().getDlqMessage().getMessageType());
                    assertEquals(FACT_MESSAGE_SERVICE, payload.getData().getDlqMessage().getMessageService());
                    assertEquals(MPFMessageClass.FACT.toString(), payload.getData().getDlqMessage().getMessageClass().toString());
                    assertEquals(failedMessage.getMessageProcessingId(), payload.getData().getDlqMessage().getMessageProcessingIdentifier());
                    assertEquals(failedMessage.getS3MessageKey(), payload.getData().getDlqMessage().getMpfS3MessageKey());
                    assertEquals(OWNER_ID, payload.getData().getDlqMessage().getOwnerIdentifier());
                    assertEquals(CONTEXTUAL_OWNER_ID, payload.getData().getDlqMessage().getContextualOwnerIdentifier());
                    assertEquals(APP_NAME, payload.getData().getDlqMessage().getPublishingApplication());
                    assertEquals((Long) testStartTime, payload.getData().getDlqMessage().getMessagePublishedTimestamp());
                    System.out.println("messageType: " + message.getMessageType());
                })
                .test()
                .assertNoErrors()
                .assertValue(message -> message.getMessageType().equals(INDEX_DLQ_MESSAGE_TYPE_V_1))
                .assertValue(message -> OTHER_REGION.equals(message.getOriginatingTLRegion()))
                .assertValue(message -> CURRENT_TL_REGION.equals(message.getDestinationTLRegion()))
                .assertValue(message -> message.getMessageClass() == MPFMessageClass.FACT)
                .assertValue(message -> Objects.isNull(message.getMessageError()))
                .assertValue(message -> !message.getMessageProcessingId().equals(failedMessage.getMessageProcessingId()))
                .assertValue(message -> message.getMessageProcessingStartedTime() == failedMessage.getMessageProcessingStartedTime())
                .assertValue(message -> message.getMessagePublishedTime() > failedMessage.getMessagePublishedTime())
                .assertValue(message -> StringUtils.isEmpty(message.getPartitionGroupConfiguration().getPartitionGroupName()));
    }

    @Test
    public void testCreateErrorMessageForDLQLegacyFact() {
        PowerMockito.when(FeatureToggleClient.check(anyString(), anyBoolean(), any(DnpContextRx.class))).thenReturn(false);
        Message failedMessage = createMockNotificationMessage(context.log())
                .withOriginatingTLRegion(OTHER_REGION)
                .withPartitionGroupConfiguration(new PartitionGroupConfiguration()
                        .withPartitionGroupName(PARTITION_GROUP_NAME))
                .withMessagePublishedTime(0)
                .withMessageProcessingStartedTime(0);
        MPFErrorHandlingUtil.createMpfErrorMessageForDLQLegacy(context.log(), failedMessage,
                        new RetryableException("Expected"), mpfS3Helper, moduleContext)
                .test()
                .assertNoErrors()
                .assertValue(message -> message.getMessageType().equals(MPF_FACT_ERROR_MESSAGE_TYPE))
                .assertValue(message -> OTHER_REGION.equals(message.getOriginatingTLRegion()))
                .assertValue(message -> CURRENT_TL_REGION.equals(message.getDestinationTLRegion()))
                .assertValue(message -> message.getMessageClass() == MPFMessageClass.FACT)
                .assertValue(message -> message.getMessageError().isRetryableError())
                .assertValue(message -> message.getMessageError().getErrorMessage().equals("Expected"))
                .assertValue(message -> Json.decodeValue(message.getPayload(),
                        EnvironmentManagerMpfErrorPayloadV2.class).get().getData().getErrorMessage().equals("Expected"))
                .assertValue(message -> MapUtils.isEmpty(message.getMessageError().getErrorArgs()))
                .assertValue(message -> Objects.isNull(message.getMessageError().getErrorLocalizationKey()))
                .assertValue(message -> Objects.isNull(Json.decodeValue(message.getPayload(),
                        EnvironmentManagerMpfErrorPayloadV2.class).get().getData().getInitiatingPayload()))
                .assertValue(message -> CollectionUtils.isEmpty(Json.decodeValue(message.getPayload(),
                        EnvironmentManagerMpfErrorPayloadV2.class).get().getData().getErrorArgs()))
                .assertValue(message -> CollectionUtils.isEmpty(Json.decodeValue(message.getPayload(),
                        EnvironmentManagerMpfErrorPayloadV2.class).get().getData().getContextVariables()))
                .assertValue(message -> Objects.isNull(Json.decodeValue(message.getPayload(),
                        EnvironmentManagerMpfErrorPayloadV2.class).get().getData().getProcessNetworkId()))
                .assertValue(message -> Objects.isNull(Json.decodeValue(message.getPayload(),
                        EnvironmentManagerMpfErrorPayloadV2.class).get().getData().getErrorLocalizationKey()))
                .assertValue(message -> message.getS3MessageKey().equals(failedMessage.getS3MessageKey()))
                .assertValue(message -> message.getS3MessageFile().equals(failedMessage.getS3MessageFile()))
                .assertValue(message -> message.getMessageProcessingId().equals(failedMessage.getMessageProcessingId()))
                .assertValue(message -> message.getMessageProcessingStartedTime() == failedMessage.getMessageProcessingStartedTime())
                .assertValue(message -> message.getMessagePublishedTime() > failedMessage.getMessagePublishedTime())
                .assertValue(message -> StringUtils.isEmpty(message.getPartitionGroupConfiguration().getPartitionGroupName()));
    }

    @Test
    public void testCreateErrorMessageForDLQLegacyFactLongErrorMessage() {
        PowerMockito.when(FeatureToggleClient.check(anyString(), anyBoolean(), any(DnpContextRx.class))).thenReturn(false);
        Message failedMessage = createMockNotificationMessage(context.log())
                .withOriginatingTLRegion(OTHER_REGION)
                .withPartitionGroupConfiguration(new PartitionGroupConfiguration()
                        .withPartitionGroupName(PARTITION_GROUP_NAME))
                .withMessagePublishedTime(0)
                .withMessageProcessingStartedTime(0);
        MPFErrorHandlingUtil.createMpfErrorMessageForDLQLegacy(context.log(), failedMessage,
                        new RetryableException("LongErrorMessage".repeat(1000)), mpfS3Helper, moduleContext)
                .test()
                .assertNoErrors()
                .assertValue(message -> message.getMessageType().equals(MPF_FACT_ERROR_MESSAGE_TYPE))
                .assertValue(message -> OTHER_REGION.equals(message.getOriginatingTLRegion()))
                .assertValue(message -> CURRENT_TL_REGION.equals(message.getDestinationTLRegion()))
                .assertValue(message -> message.getMessageClass() == MPFMessageClass.FACT)
                .assertValue(message -> message.getMessageError().isRetryableError())
                .assertValue(message -> message.getMessageError().getErrorMessage().startsWith("LongErrorMessage"))
                .assertValue(message -> message.getMessageError().getErrorMessage().endsWith("..."))
                .assertValue(message -> message.getMessageError().getErrorMessage().length()
                        == MAX_LEGACY_DLQ_ERROR_MESSAGE_LENGTH + 3)
                .assertValue(message -> Json.decodeValue(message.getPayload(),
                        EnvironmentManagerMpfErrorPayloadV2.class).get().getData().getErrorMessage().startsWith("LongErrorMessage"))
                .assertValue(message -> Json.decodeValue(message.getPayload(),
                        EnvironmentManagerMpfErrorPayloadV2.class).get().getData().getErrorMessage().endsWith("..."))
                .assertValue(message -> Json.decodeValue(message.getPayload(),
                        EnvironmentManagerMpfErrorPayloadV2.class).get().getData().getErrorMessage().length()
                        == MAX_LEGACY_DLQ_ERROR_MESSAGE_LENGTH + 3)
                .assertValue(message -> MapUtils.isEmpty(message.getMessageError().getErrorArgs()))
                .assertValue(message -> Objects.isNull(message.getMessageError().getErrorLocalizationKey()))
                .assertValue(message -> Objects.isNull(Json.decodeValue(message.getPayload(),
                        EnvironmentManagerMpfErrorPayloadV2.class).get().getData().getInitiatingPayload()))
                .assertValue(message -> CollectionUtils.isEmpty(Json.decodeValue(message.getPayload(),
                        EnvironmentManagerMpfErrorPayloadV2.class).get().getData().getErrorArgs()))
                .assertValue(message -> CollectionUtils.isEmpty(Json.decodeValue(message.getPayload(),
                        EnvironmentManagerMpfErrorPayloadV2.class).get().getData().getContextVariables()))
                .assertValue(message -> Objects.isNull(Json.decodeValue(message.getPayload(),
                        EnvironmentManagerMpfErrorPayloadV2.class).get().getData().getProcessNetworkId()))
                .assertValue(message -> Objects.isNull(Json.decodeValue(message.getPayload(),
                        EnvironmentManagerMpfErrorPayloadV2.class).get().getData().getErrorLocalizationKey()))
                .assertValue(message -> message.getS3MessageKey().equals(failedMessage.getS3MessageKey()))
                .assertValue(message -> message.getS3MessageFile().equals(failedMessage.getS3MessageFile()))
                .assertValue(message -> message.getMessageProcessingId().equals(failedMessage.getMessageProcessingId()))
                .assertValue(message -> message.getMessageProcessingStartedTime() == failedMessage.getMessageProcessingStartedTime())
                .assertValue(message -> message.getMessagePublishedTime() > failedMessage.getMessagePublishedTime())
                .assertValue(message -> StringUtils.isEmpty(message.getPartitionGroupConfiguration().getPartitionGroupName()));
    }

    @Test
    public void testCreateErrorMessageForDLQOutboundFact() {
        Message multiRegionFactMessage =  createMockNotificationMessage(context.log())
                .withDestinationTLRegion(OTHER_REGION)
                .withMessageProcessingStartedTime(0)
                .withMessagePublishedTime(0);
        Message failedMessage = MPFBaseUtil.createMockNotificationMultiRegionMessage(context.log(),
               multiRegionFactMessage, createMockOutboundAppS3MessagePayload(multiRegionFactMessage));
        MPFErrorHandlingUtil.createMpfErrorMessageForDLQ(context.log(), failedMessage,
                        new RetryableException(EXPECTED_ERROR_MESSAGE), mpfS3Helper, moduleContext, DEAD_LETTER_QUEUE)
                .doOnSuccess(message -> {
                    MpfDlqManagerIndexDlqMessageTypeDefV1 payload = Json.decodeValue(message.getPayload(),
                            MpfDlqManagerIndexDlqMessageTypeDefV1.class).get();
                    assertEquals(multiRegionFactMessage.getS3MessageKey(), payload.getData().getMessageFilePreSignedUrl());
                    assertEquals(APP_NAME, payload.getData().getDlqMessage().getMessageFailedAtApplication());
                    assertEquals(RetryableException.class.getCanonicalName(), payload.getData().getDlqMessage().getExceptionClass());
                    assertEquals(EXPECTED_ERROR_MESSAGE, payload.getData().getDlqMessage().getErrorMessage());
                    assertEquals(DEAD_LETTER_QUEUE, payload.getData().getDlqMessage().getDlqTopicName());
                    assertEquals(FACT_MESSAGE_TYPE, payload.getData().getDlqMessage().getMessageType());
                    assertEquals(FACT_MESSAGE_SERVICE, payload.getData().getDlqMessage().getMessageService());
                    assertEquals(MPFMessageClass.FACT.toString(), payload.getData().getDlqMessage().getMessageClass().toString());
                    assertEquals(multiRegionFactMessage.getMessageProcessingId(), payload.getData().getDlqMessage().getMessageProcessingIdentifier());
                    assertEquals(multiRegionFactMessage.getS3MessageKey(), payload.getData().getDlqMessage().getMpfS3MessageKey());
                    assertEquals(OWNER_ID, payload.getData().getDlqMessage().getOwnerIdentifier());
                    assertEquals(CONTEXTUAL_OWNER_ID, payload.getData().getDlqMessage().getContextualOwnerIdentifier());
                    assertEquals(APP_NAME, payload.getData().getDlqMessage().getPublishingApplication());
                })
                .test()
                .assertNoErrors()
                .assertValue(message -> OTHER_REGION.equals(message.getDestinationTLRegion()))
                .assertValue(message -> CURRENT_TL_REGION.equals(message.getOriginatingTLRegion()))
                .assertValue(message -> message.getMessageType().equals(INDEX_DLQ_MESSAGE_TYPE_V_1))
                .assertValue(message -> message.getMessageClass() == MPFMessageClass.FACT)
                .assertValue(message -> Objects.isNull(message.getMessageError()))
                .assertValue(message -> message.getMessagePublishedTime() > multiRegionFactMessage.getMessagePublishedTime())
                .assertValue(message -> message.getMessageProcessingStartedTime() == multiRegionFactMessage.getMessageProcessingStartedTime());
    }

    @Test
    public void testCreateErrorMessageForDLQLegacyOutboundFact() {
        PowerMockito.when(FeatureToggleClient.check(anyString(), anyBoolean(), any(DnpContextRx.class))).thenReturn(false);
        Message multiRegionFactMessage =  createMockNotificationMessage(context.log())
                .withDestinationTLRegion(OTHER_REGION)
                .withMessageProcessingStartedTime(0)
                .withMessagePublishedTime(0);
        Message failedMessage = MPFBaseUtil.createMockNotificationMultiRegionMessage(context.log(),
                multiRegionFactMessage, createMockOutboundAppS3MessagePayload(multiRegionFactMessage));
        MPFErrorHandlingUtil.createMpfErrorMessageForDLQLegacy(context.log(), failedMessage,
                        new RetryableException(EXPECTED_ERROR_MESSAGE), mpfS3Helper, moduleContext)
                .test()
                .assertNoErrors()
                .assertValue(message -> OTHER_REGION.equals(message.getDestinationTLRegion()))
                .assertValue(message -> CURRENT_TL_REGION.equals(message.getOriginatingTLRegion()))
                .assertValue(message -> message.getMessageType().equals(MPF_FACT_ERROR_MESSAGE_TYPE))
                .assertValue(message -> message.getMessageClass() == MPFMessageClass.FACT)
                .assertValue(message -> message.getMessageError().isRetryableError())
                .assertValue(message -> MapUtils.isEmpty(message.getMessageError().getErrorArgs()))
                .assertValue(message -> Objects.isNull(message.getMessageError().getErrorLocalizationKey()))
                .assertValue(message -> Objects.isNull(Json.decodeValue(message.getPayload(),
                        EnvironmentManagerMpfErrorPayloadV2.class).get().getData().getInitiatingPayload()))
                .assertValue(message -> CollectionUtils.isEmpty(Json.decodeValue(message.getPayload(),
                        EnvironmentManagerMpfErrorPayloadV2.class).get().getData().getErrorArgs()))
                .assertValue(message -> CollectionUtils.isEmpty(Json.decodeValue(message.getPayload(),
                        EnvironmentManagerMpfErrorPayloadV2.class).get().getData().getContextVariables()))
                .assertValue(message -> Objects.isNull(Json.decodeValue(message.getPayload(),
                        EnvironmentManagerMpfErrorPayloadV2.class).get().getData().getProcessNetworkId()))
                .assertValue(message -> Objects.isNull(Json.decodeValue(message.getPayload(),
                        EnvironmentManagerMpfErrorPayloadV2.class).get().getData().getErrorLocalizationKey()))
                .assertValue(message -> FACT_MESSAGE_TYPE.equals(Json.decodeValue(message.getPayload(),
                        EnvironmentManagerMpfErrorPayloadV2.class).get().getData().getInitiatingMessageType()))
                .assertValue(message -> message.getS3MessageKey().equals(multiRegionFactMessage.getS3MessageKey()))
                .assertValue(message -> message.getS3MessageFile().equals(multiRegionFactMessage.getS3MessageFile()))
                .assertValue(message -> message.getMessageProcessingId().equals(multiRegionFactMessage.getMessageProcessingId()))
                .assertValue(message -> message.getMessagePublishedTime() > multiRegionFactMessage.getMessagePublishedTime())
                .assertValue(message -> message.getMessageProcessingStartedTime() == multiRegionFactMessage.getMessageProcessingStartedTime());
    }

    @Test
    public void testCreateErrorMessageForDLQRequestWithNoCaller() {
        Message failedMessage = createMockDeciderMessage(context.log())
                .withOriginatingTLRegion(OTHER_REGION)
                .withDestinationTLRegion(CURRENT_TL_REGION)
                .withMessageProcessingStartedTime(0)
                .withMessagePublishedTime(0);
        MPFErrorHandlingUtil.createMpfErrorMessageForDLQ(context.log(), failedMessage,
                        new MPFException("Expected", Map.of()), mpfS3Helper, moduleContext, DEAD_LETTER_QUEUE)
                .doOnSuccess(message -> {
                    MpfDlqManagerIndexDlqMessageTypeDefV1 payload = Json.decodeValue(message.getPayload(),
                            MpfDlqManagerIndexDlqMessageTypeDefV1.class).get();
                    assertEquals(failedMessage.getS3MessageKey(), payload.getData().getMessageFilePreSignedUrl());
                    assertEquals(APP_NAME, payload.getData().getDlqMessage().getMessageFailedAtApplication());
                    assertEquals(MPFException.class.getCanonicalName(), payload.getData().getDlqMessage().getExceptionClass());
                    assertEquals("Expected", payload.getData().getDlqMessage().getErrorMessage());
                    assertEquals(DEAD_LETTER_QUEUE, payload.getData().getDlqMessage().getDlqTopicName());
                    assertEquals(DECIDER_MESSAGE_TYPE, payload.getData().getDlqMessage().getMessageType());
                    assertEquals(DECIDER_MESSAGE_SERVICE, payload.getData().getDlqMessage().getMessageService());
                    assertEquals(MPFMessageClass.DECIDER_REQUEST.toString(), payload.getData().getDlqMessage().getMessageClass().toString());
                    assertEquals(OWNER_ID, payload.getData().getDlqMessage().getOwnerIdentifier());
                    assertEquals(CONTEXTUAL_OWNER_ID, payload.getData().getDlqMessage().getContextualOwnerIdentifier());
                    assertEquals(APP_NAME, payload.getData().getDlqMessage().getPublishingApplication());
                })
                .test()
                .assertNoErrors()
                .assertValue(message -> OTHER_REGION.equals(message.getDestinationTLRegion()))
                .assertValue(message -> CURRENT_TL_REGION.equals(message.getOriginatingTLRegion()))
                .assertValue(message -> message.getMessageType().equals(INDEX_DLQ_MESSAGE_TYPE_V_1))
                .assertValue(message -> message.getMessageClass() == MPFMessageClass.FACT)
                .assertValue(message -> Objects.isNull(message.getMessageError()))
                .assertValue(message -> !message.getS3MessageKey().equals(failedMessage.getS3MessageKey()))
                .assertValue(message -> !message.getMessageProcessingId().equals(failedMessage.getMessageProcessingId()))
                .assertValue(message -> message.getMessagePublishedTime() > failedMessage.getMessagePublishedTime())
                .assertValue(message -> message.getMessageProcessingStartedTime() == failedMessage.getMessageProcessingStartedTime());
    }

    @Test
    public void testCreateErrorMessageForDLQLegacyRequestWithNoCaller() {
        PowerMockito.when(FeatureToggleClient.check(anyString(), anyBoolean(), any(DnpContextRx.class))).thenReturn(false);
        Message failedMessage = createMockDeciderMessage(context.log())
                .withOriginatingTLRegion(OTHER_REGION)
                .withDestinationTLRegion(CURRENT_TL_REGION)
                .withMessageProcessingStartedTime(0)
                .withMessagePublishedTime(0);
        MPFErrorHandlingUtil.createMpfErrorMessageForDLQLegacy(context.log(), failedMessage,
                        new MPFException("Expected", Map.of("argKey", "argVal")), mpfS3Helper, moduleContext)
                .test()
                .assertNoErrors()
                .assertValue(message -> OTHER_REGION.equals(message.getDestinationTLRegion()))
                .assertValue(message -> CURRENT_TL_REGION.equals(message.getOriginatingTLRegion()))
                .assertValue(message -> message.getMessageType().equals(MPF_DECIDER_ERROR_MESSAGE_TYPE))
                .assertValue(message -> message.getMessageClass() == MPFMessageClass.ERROR_RESPONSE)
                .assertValue(message -> message.getMessageError().isRetryableError())
                .assertValue(message -> MapUtils.isEmpty(message.getMessageError().getErrorArgs()))
                .assertValue(message -> Objects.isNull(message.getMessageError().getErrorLocalizationKey()))
                .assertValue(message -> Objects.isNull(Json.decodeValue(message.getPayload(),
                        EnvironmentManagerMpfErrorPayloadV2.class).get().getData().getInitiatingPayload()))
                .assertValue(message -> CollectionUtils.isEmpty(Json.decodeValue(message.getPayload(),
                        EnvironmentManagerMpfErrorPayloadV2.class).get().getData().getErrorArgs()))
                .assertValue(message -> CollectionUtils.isEmpty(Json.decodeValue(message.getPayload(),
                        EnvironmentManagerMpfErrorPayloadV2.class).get().getData().getContextVariables()))
                .assertValue(message -> Objects.isNull(Json.decodeValue(message.getPayload(),
                        EnvironmentManagerMpfErrorPayloadV2.class).get().getData().getProcessNetworkId()))
                .assertValue(message -> Objects.isNull(Json.decodeValue(message.getPayload(),
                        EnvironmentManagerMpfErrorPayloadV2.class).get().getData().getErrorLocalizationKey()))
                .assertValue(message -> message.getS3MessageKey().equals(failedMessage.getS3MessageKey()))
                .assertValue(message -> message.getMessageProcessingId().equals(failedMessage.getMessageProcessingId()))
                .assertValue(message -> message.getMessagePublishedTime() > failedMessage.getMessagePublishedTime())
                .assertValue(message -> message.getMessageProcessingStartedTime() == failedMessage.getMessageProcessingStartedTime());
    }

    public void testCreateErrorMessageForDLQLegacyRequestLongErrorMessage() {
        PowerMockito.when(FeatureToggleClient.check(anyString(), anyBoolean(), any(DnpContextRx.class))).thenReturn(false);
        Message failedMessage = createMockDeciderMessage(context.log())
                .withOriginatingTLRegion(OTHER_REGION)
                .withDestinationTLRegion(CURRENT_TL_REGION)
                .withMessageProcessingStartedTime(0)
                .withMessagePublishedTime(0);
        MPFErrorHandlingUtil.createMpfErrorMessageForDLQLegacy(context.log(), failedMessage,
                        new MPFException("LongErrorMessage".repeat(2000), Map.of("argKey", "argVal")), mpfS3Helper, moduleContext)
                .test()
                .assertNoErrors()
                .assertValue(message -> OTHER_REGION.equals(message.getDestinationTLRegion()))
                .assertValue(message -> CURRENT_TL_REGION.equals(message.getOriginatingTLRegion()))
                .assertValue(message -> message.getMessageType().equals(MPF_DECIDER_ERROR_MESSAGE_TYPE))
                .assertValue(message -> message.getMessageClass() == MPFMessageClass.ERROR_RESPONSE)
                .assertValue(message -> !message.getMessageError().isRetryableError())
                .assertValue(message -> MapUtils.isEmpty(message.getMessageError().getErrorArgs()))
                .assertValue(message -> Objects.isNull(message.getMessageError().getErrorLocalizationKey()))
                .assertValue(message -> message.getMessageError().getErrorMessage().startsWith("LongErrorMessage"))
                .assertValue(message -> message.getMessageError().getErrorMessage().endsWith("..."))
                .assertValue(message -> message.getMessageError().getErrorMessage().length()
                        == MAX_LEGACY_DLQ_ERROR_MESSAGE_LENGTH + 3)
                .assertValue(message -> Json.decodeValue(message.getPayload(),
                        EnvironmentManagerMpfErrorPayloadV2.class).get().getData().getErrorMessage().startsWith("LongErrorMessage"))
                .assertValue(message -> Json.decodeValue(message.getPayload(),
                        EnvironmentManagerMpfErrorPayloadV2.class).get().getData().getErrorMessage().endsWith("..."))
                .assertValue(message -> Json.decodeValue(message.getPayload(),
                        EnvironmentManagerMpfErrorPayloadV2.class).get().getData().getErrorMessage().length()
                        == MAX_LEGACY_DLQ_ERROR_MESSAGE_LENGTH + 3)
                .assertValue(message -> Objects.isNull(Json.decodeValue(message.getPayload(),
                        EnvironmentManagerMpfErrorPayloadV2.class).get().getData().getInitiatingPayload()))
                .assertValue(message -> CollectionUtils.isEmpty(Json.decodeValue(message.getPayload(),
                        EnvironmentManagerMpfErrorPayloadV2.class).get().getData().getErrorArgs()))
                .assertValue(message -> CollectionUtils.isEmpty(Json.decodeValue(message.getPayload(),
                        EnvironmentManagerMpfErrorPayloadV2.class).get().getData().getContextVariables()))
                .assertValue(message -> Objects.isNull(Json.decodeValue(message.getPayload(),
                        EnvironmentManagerMpfErrorPayloadV2.class).get().getData().getProcessNetworkId()))
                .assertValue(message -> Objects.isNull(Json.decodeValue(message.getPayload(),
                        EnvironmentManagerMpfErrorPayloadV2.class).get().getData().getErrorLocalizationKey()))
                .assertValue(message -> message.getS3MessageKey().equals(failedMessage.getS3MessageKey()))
                .assertValue(message -> message.getMessageProcessingId().equals(failedMessage.getMessageProcessingId()))
                .assertValue(message -> message.getMessagePublishedTime() > failedMessage.getMessagePublishedTime())
                .assertValue(message -> message.getMessageProcessingStartedTime() == failedMessage.getMessageProcessingStartedTime());
    }

    @Test
    public void testCreateErrorMessageForDLQOutboundRequestWithNoCaller() {
        Message multiRegionMessage = MPFBaseUtil.createMockActivityMultiRegionMessage(context.log())
                .withOriginatingTLRegion(CURRENT_TL_REGION)
                .withDestinationTLRegion(OTHER_REGION)
                .withMessageProcessingStartedTime(0)
                .withMessagePublishedTime(0);
        multiRegionMessage.getStack().clear();
        Message failedMessage = createMockActivityOutboundMessage(multiRegionMessage,
                createMockOutboundPresignedFilePayload(multiRegionMessage, mpfS3Helper), context.log());
        MPFErrorHandlingUtil.createMpfErrorMessageForDLQ(context.log(), failedMessage,
                        new MPFException(EXPECTED_ERROR_MESSAGE, Map.of()), mpfS3Helper, moduleContext, DEAD_LETTER_QUEUE)
                .doOnSuccess(message -> {
                    MpfDlqManagerIndexDlqMessageTypeDefV1 payload = Json.decodeValue(message.getPayload(),
                            MpfDlqManagerIndexDlqMessageTypeDefV1.class).get();
                    assertEquals(multiRegionMessage.getS3MessageKey(), payload.getData().getMessageFilePreSignedUrl());
                    assertEquals(APP_NAME, payload.getData().getDlqMessage().getMessageFailedAtApplication());
                    assertEquals(MPFException.class.getCanonicalName(), payload.getData().getDlqMessage().getExceptionClass());
                    assertEquals(EXPECTED_ERROR_MESSAGE, payload.getData().getDlqMessage().getErrorMessage());
                    assertEquals(DEAD_LETTER_QUEUE, payload.getData().getDlqMessage().getDlqTopicName());
                    assertEquals(ACTIVITY_MESSAGE_TYPE, payload.getData().getDlqMessage().getMessageType());
                    assertEquals(ACTIVITY_MESSAGE_SERVICE, payload.getData().getDlqMessage().getMessageService());
                    assertEquals(MPFMessageClass.ACTIVITY_REQUEST.toString(), payload.getData().getDlqMessage()
                            .getMessageClass().toString());
                    assertEquals(OWNER_ID_2, payload.getData().getDlqMessage().getOwnerIdentifier());
                    assertEquals(OWNER_ID_2, payload.getData().getDlqMessage().getContextualOwnerIdentifier());
                    assertEquals(APP_NAME, payload.getData().getDlqMessage().getPublishingApplication());
                })
                .test()
                .assertNoErrors()
                .assertValue(message -> message.getMessageType().equals(INDEX_DLQ_MESSAGE_TYPE_V_1))
                .assertValue(message -> message.getMessageClass() == MPFMessageClass.FACT)
                .assertValue(message -> CURRENT_TL_REGION.equals(message.getDestinationTLRegion()))
                .assertValue(message -> OTHER_REGION.equals(message.getOriginatingTLRegion()))
                .assertValue(message -> Objects.isNull(message.getMessageError()));
    }

    @Test
    public void testCreateErrorMessageForDLQLegacyOutboundRequestWithNoCaller() {
        PowerMockito.when(FeatureToggleClient.check(anyString(), anyBoolean(), any(DnpContextRx.class))).thenReturn(false);
        Message multiRegionMessage = MPFBaseUtil.createMockActivityMultiRegionMessage(context.log())
                .withOriginatingTLRegion(CURRENT_TL_REGION)
                .withDestinationTLRegion(OTHER_REGION)
                .withMessageProcessingStartedTime(0)
                .withMessagePublishedTime(0);
        multiRegionMessage.getStack().clear();
        Message failedMessage = createMockActivityOutboundMessage(multiRegionMessage,
                createMockOutboundPresignedFilePayload(multiRegionMessage, mpfS3Helper), context.log());
        MPFErrorHandlingUtil.createMpfErrorMessageForDLQLegacy(context.log(), failedMessage,
                        new MPFException(EXPECTED_ERROR_MESSAGE, Map.of("errKey", "errVal")), mpfS3Helper, moduleContext)
                .test()
                .assertValue(message -> message.getMessageType().equals(MPF_DECIDER_ERROR_MESSAGE_TYPE))
                .assertValue(message -> message.getMessageClass() == MPFMessageClass.ERROR_RESPONSE)
                .assertValue(message -> CURRENT_TL_REGION.equals(message.getDestinationTLRegion()))
                .assertValue(message -> OTHER_REGION.equals(message.getOriginatingTLRegion()))
                .assertValue(message -> message.getMessageError().isRetryableError())
                .assertValue(message -> Objects.isNull(Json.decodeValue(message.getPayload(),
                        EnvironmentManagerMpfErrorPayloadV2.class).get().getData().getInitiatingPayload()))
                .assertValue(message -> CollectionUtils.isEmpty(Json.decodeValue(message.getPayload(),
                        EnvironmentManagerMpfErrorPayloadV2.class).get().getData().getErrorArgs()))
                .assertValue(message -> CollectionUtils.isEmpty(Json.decodeValue(message.getPayload(),
                        EnvironmentManagerMpfErrorPayloadV2.class).get().getData().getContextVariables()))
                .assertValue(message -> Objects.isNull(Json.decodeValue(message.getPayload(),
                        EnvironmentManagerMpfErrorPayloadV2.class).get().getData().getProcessNetworkId()))
                .assertValue(message -> Objects.isNull(Json.decodeValue(message.getPayload(),
                        EnvironmentManagerMpfErrorPayloadV2.class).get().getData().getErrorLocalizationKey()))
                .assertValue(message -> ACTIVITY_MESSAGE_TYPE.equals(Json.decodeValue(message.getPayload(),
                        EnvironmentManagerMpfErrorPayloadV2.class).get().getData().getInitiatingMessageType()))
                .assertValue(message -> message.getS3MessageKey().equals(multiRegionMessage.getS3MessageKey()))
                .assertValue(message -> message.getMessageProcessingId().equals(multiRegionMessage.getMessageProcessingId()))
                .assertValue(message -> message.getMessagePublishedTime() > multiRegionMessage.getMessagePublishedTime())
                .assertValue(message -> message.getMessageProcessingStartedTime() == multiRegionMessage.getMessageProcessingStartedTime());
    }

    @Test
    public void testCreateErrorMessageForDLQErrorResponse() {
        Message failedMessage = MPFBaseUtil.createMockErrorMessage(context.log())
                .withMessageProcessingStartedTime(0)
                .withMessagePublishedTime(1);

        MPFErrorHandlingUtil.createMpfErrorMessageForDLQ(context.log(), failedMessage,
                        new RetryableException("Expected"), mpfS3Helper, moduleContext, DEAD_LETTER_QUEUE)
                .doOnSuccess(message -> {
                    MpfDlqManagerIndexDlqMessageTypeDefV1 payload = Json.decodeValue(message.getPayload(),
                            MpfDlqManagerIndexDlqMessageTypeDefV1.class).get();
                    assertEquals(failedMessage.getS3MessageKey(), payload.getData().getMessageFilePreSignedUrl());
                    assertEquals(failedMessage.getMessageProcessingId(), payload.getData().getDlqMessage().getMessageProcessingIdentifier());
                    assertEquals(APP_NAME, payload.getData().getDlqMessage().getMessageFailedAtApplication());
                    assertEquals(RetryableException.class.getCanonicalName(), payload.getData().getDlqMessage().getExceptionClass());
                    assertEquals("Expected", payload.getData().getDlqMessage().getErrorMessage());
                    assertEquals(DEAD_LETTER_QUEUE, payload.getData().getDlqMessage().getDlqTopicName());
                    assertEquals(MPF_DECIDER_ERROR_MESSAGE_TYPE, payload.getData().getDlqMessage().getMessageType());
                    assertEquals(DECIDER_MESSAGE_SERVICE, payload.getData().getDlqMessage().getMessageService());
                    assertEquals(MPFMessageClass.ERROR_RESPONSE.toString(),
                            payload.getData().getDlqMessage().getMessageClass().toString());
                    assertEquals(OWNER_ID, payload.getData().getDlqMessage().getOwnerIdentifier());
                    assertEquals(CONTEXTUAL_OWNER_ID, payload.getData().getDlqMessage().getContextualOwnerIdentifier());
                    assertEquals(APP_NAME, payload.getData().getDlqMessage().getPublishingApplication());
                })
                .test()
                .assertValue(message -> message.getMessageType().equals(INDEX_DLQ_MESSAGE_TYPE_V_1))
                .assertValue(message -> message.getMessageClass() == MPFMessageClass.FACT)
                .assertValue(message -> Objects.isNull(message.getMessageError()));
    }

    @Test
    public void testCreateErrorMessageForDLQLegacyErrorResponse() {
        PowerMockito.when(FeatureToggleClient.check(anyString(), anyBoolean(), any(DnpContextRx.class))).thenReturn(false);
        Message failedMessage = MPFBaseUtil.createMockErrorMessage(context.log())
                .withMessageProcessingStartedTime(0)
                .withMessagePublishedTime(1);

        MPFErrorHandlingUtil.createMpfErrorMessageForDLQLegacy(context.log(), failedMessage,
                        new RetryableException("Expected"), mpfS3Helper, moduleContext)
                .test()
                .assertValue(message -> message.getMessageType().equals(MPF_DECIDER_ERROR_MESSAGE_TYPE))
                .assertValue(message -> message.getMessageClass() == MPFMessageClass.ERROR_RESPONSE)
                .assertValue(message -> message.getMessageError().isRetryableError())
                .assertValue(message -> {
                    Data errorPayloadData = Json.decodeValue(message.getPayload(),
                            EnvironmentManagerMpfErrorPayloadV2.class).get().getData();
                    return errorPayloadData.getInitiatingMessageType().equals(MPF_DECIDER_ERROR_MESSAGE_TYPE)
                            && errorPayloadData.getExceptionClass().equals(RetryableException.class.getCanonicalName());
                })
                .assertValue(message -> Objects.isNull(Json.decodeValue(message.getPayload(),
                        EnvironmentManagerMpfErrorPayloadV2.class).get().getData().getInitiatingPayload()))
                .assertValue(message -> CollectionUtils.isEmpty(Json.decodeValue(message.getPayload(),
                        EnvironmentManagerMpfErrorPayloadV2.class).get().getData().getErrorArgs()))
                .assertValue(message -> CollectionUtils.isEmpty(Json.decodeValue(message.getPayload(),
                        EnvironmentManagerMpfErrorPayloadV2.class).get().getData().getContextVariables()))
                .assertValue(message -> Objects.isNull(Json.decodeValue(message.getPayload(),
                        EnvironmentManagerMpfErrorPayloadV2.class).get().getData().getProcessNetworkId()))
                .assertValue(message -> Objects.isNull(Json.decodeValue(message.getPayload(),
                        EnvironmentManagerMpfErrorPayloadV2.class).get().getData().getErrorLocalizationKey()))
                .assertValue(message -> message.getS3MessageKey().equals(failedMessage.getS3MessageKey()))
                .assertValue(message -> message.getMessageProcessingId().equals(failedMessage.getMessageProcessingId()))
                .assertValue(message -> message.getMessagePublishedTime() > failedMessage.getMessagePublishedTime())
                .assertValue(message -> message.getMessageProcessingStartedTime() == failedMessage.getMessageProcessingStartedTime());
    }

    @Test
    public void testCreateErrorMessageForDLQOutboundErrorResponse() {
        Message multiRegionMessage = MPFBaseUtil.createMockErrorMessage(context.log())
                .withDestinationTLRegion(OTHER_REGION)
                .withOriginatingTLRegion(CURRENT_TL_REGION)
                .withMessageProcessingStartedTime(0)
                .withMessagePublishedTime(1);
        Message failedMessage = createMockActivityOutboundMessage(multiRegionMessage,
                createMockOutboundAppS3MessagePayload(multiRegionMessage), context.log());
        MPFErrorHandlingUtil.createMpfErrorMessageForDLQ(context.log(), failedMessage,
                        new RetryableException("Expected"), mpfS3Helper, moduleContext, DEAD_LETTER_QUEUE)
                .doOnSuccess(message -> {
                    MpfDlqManagerIndexDlqMessageTypeDefV1 payload = Json.decodeValue(message.getPayload(),
                            MpfDlqManagerIndexDlqMessageTypeDefV1.class).get();
                    assertEquals(multiRegionMessage.getS3MessageKey(), payload.getData().getMessageFilePreSignedUrl());
                    assertEquals(multiRegionMessage.getMessageProcessingId(), payload.getData().getDlqMessage().getMessageProcessingIdentifier());
                    assertEquals(APP_NAME, payload.getData().getDlqMessage().getMessageFailedAtApplication());
                    assertEquals(RetryableException.class.getCanonicalName(), payload.getData().getDlqMessage().getExceptionClass());
                    assertEquals("Expected", payload.getData().getDlqMessage().getErrorMessage());
                    assertEquals(DEAD_LETTER_QUEUE, payload.getData().getDlqMessage().getDlqTopicName());
                    assertEquals(MPF_DECIDER_ERROR_MESSAGE_TYPE, payload.getData().getDlqMessage().getMessageType());
                    assertEquals(DECIDER_MESSAGE_SERVICE, payload.getData().getDlqMessage().getMessageService());
                    assertEquals(MPFMessageClass.ERROR_RESPONSE.toString(),
                            payload.getData().getDlqMessage().getMessageClass().toString());
                    assertEquals(OWNER_ID, payload.getData().getDlqMessage().getOwnerIdentifier());
                    assertEquals(CONTEXTUAL_OWNER_ID, payload.getData().getDlqMessage().getContextualOwnerIdentifier());
                    assertEquals(APP_NAME, payload.getData().getDlqMessage().getPublishingApplication());
                })
                .test()
                .assertNoErrors()
                .assertValue(message -> message.getMessageType().equals(INDEX_DLQ_MESSAGE_TYPE_V_1))
                .assertValue(message -> message.getMessageClass() == MPFMessageClass.FACT)
                .assertValue(message -> OTHER_REGION.equals(message.getDestinationTLRegion()))
                .assertValue(message -> CURRENT_TL_REGION.equals(message.getOriginatingTLRegion()))
                .assertValue(message -> Objects.isNull(message.getMessageError()));
    }

    @Test
    public void testCreateErrorMessageForDLQLegacyOutboundErrorResponse() {
        PowerMockito.when(FeatureToggleClient.check(anyString(), anyBoolean(), any(DnpContextRx.class))).thenReturn(false);
        Message multiRegionMessage = MPFBaseUtil.createMockErrorMessage(context.log())
                .withDestinationTLRegion(OTHER_REGION)
                .withOriginatingTLRegion(CURRENT_TL_REGION)
                .withMessageProcessingStartedTime(0)
                .withMessagePublishedTime(1);
        Message failedMessage = createMockActivityOutboundMessage(multiRegionMessage,
                createMockOutboundAppS3MessagePayload(multiRegionMessage), context.log());
        MPFErrorHandlingUtil.createMpfErrorMessageForDLQLegacy(context.log(), failedMessage,
                        new RetryableException("Expected"), mpfS3Helper, moduleContext)
                .test()
                .assertValue(message -> message.getMessageType().equals(MPF_DECIDER_ERROR_MESSAGE_TYPE))
                .assertValue(message -> message.getMessageClass() == MPFMessageClass.ERROR_RESPONSE)
                .assertValue(message -> OTHER_REGION.equals(message.getDestinationTLRegion()))
                .assertValue(message -> CURRENT_TL_REGION.equals(message.getOriginatingTLRegion()))
                .assertValue(message -> message.getMessageError().isRetryableError())
                .assertValue(message -> {
                    Data errorPayloadData = Json.decodeValue(message.getPayload(),
                            EnvironmentManagerMpfErrorPayloadV2.class).get().getData();
                    return errorPayloadData.getInitiatingMessageType().equals(MPF_DECIDER_ERROR_MESSAGE_TYPE)
                            && errorPayloadData.getExceptionClass().equals(RetryableException.class.getCanonicalName());
                })
                .assertValue(message -> Objects.isNull(Json.decodeValue(message.getPayload(),
                        EnvironmentManagerMpfErrorPayloadV2.class).get().getData().getInitiatingPayload()))
                .assertValue(message -> CollectionUtils.isEmpty(Json.decodeValue(message.getPayload(),
                        EnvironmentManagerMpfErrorPayloadV2.class).get().getData().getErrorArgs()))
                .assertValue(message -> CollectionUtils.isEmpty(Json.decodeValue(message.getPayload(),
                        EnvironmentManagerMpfErrorPayloadV2.class).get().getData().getContextVariables()))
                .assertValue(message -> Objects.isNull(Json.decodeValue(message.getPayload(),
                        EnvironmentManagerMpfErrorPayloadV2.class).get().getData().getProcessNetworkId()))
                .assertValue(message -> Objects.isNull(Json.decodeValue(message.getPayload(),
                        EnvironmentManagerMpfErrorPayloadV2.class).get().getData().getErrorLocalizationKey()))
                .assertValue(message -> MPF_DECIDER_ERROR_MESSAGE_TYPE.equals(Json.decodeValue(message.getPayload(),
                        EnvironmentManagerMpfErrorPayloadV2.class).get().getData().getInitiatingMessageType()))
                .assertValue(message -> message.getS3MessageKey().equals(multiRegionMessage.getS3MessageKey()))
                .assertValue(message -> message.getMessageProcessingId().equals(multiRegionMessage.getMessageProcessingId()))
                .assertValue(message -> message.getMessagePublishedTime() > multiRegionMessage.getMessagePublishedTime())
                .assertValue(message -> message.getMessageProcessingStartedTime() == multiRegionMessage.getMessageProcessingStartedTime());
    }

    @Test
    public void testCreateErrorMessageForDLQLegacyResponseNoCaller() {
        PowerMockito.when(FeatureToggleClient.check(anyString(), anyBoolean(), any(DnpContextRx.class))).thenReturn(false);
        Message responseKafkaMessage = responseMessage.clone();
        responseKafkaMessage.setPayload(null);
        responseKafkaMessage.setS3Details(null);
        responseKafkaMessage.getContext().getHeaders().setStack(trimStack(contextLogger,
                responseKafkaMessage.getContext().getHeaders().getStack()));
        responseKafkaMessage.getContext().getHeaders().getContext().setAuthzToken(null);
        MPFErrorHandlingUtil.createMpfErrorMessageForDLQLegacy(context.log(), responseKafkaMessage,
                        new MPFMessageTooLargeException("Too large"), mpfS3Helper, moduleContext)
                .test()
                .assertValue(message -> message.getMessageType().equals(MPF_DECIDER_ERROR_MESSAGE_TYPE))
                .assertValue(message -> message.getMessageClass() == MPFMessageClass.ERROR_RESPONSE)
                .assertValue(message -> !message.getMessageError().isRetryableError())
                .assertValue(message -> {
                    Data errorPayloadData = Json.decodeValue(message.getPayload(),
                            EnvironmentManagerMpfErrorPayloadV2.class).get().getData();
                    return errorPayloadData.getInitiatingMessageType().equals(responseKafkaMessage.getMessageType())
                            && errorPayloadData.getExceptionClass().equals(MPFMessageTooLargeException.class.getCanonicalName());
                })
                .assertValue(message -> Objects.isNull(Json.decodeValue(message.getPayload(),
                        EnvironmentManagerMpfErrorPayloadV2.class).get().getData().getInitiatingPayload()))
                .assertValue(message -> CollectionUtils.isEmpty(Json.decodeValue(message.getPayload(),
                        EnvironmentManagerMpfErrorPayloadV2.class).get().getData().getErrorArgs()))
                .assertValue(message -> CollectionUtils.isEmpty(Json.decodeValue(message.getPayload(),
                        EnvironmentManagerMpfErrorPayloadV2.class).get().getData().getContextVariables()))
                .assertValue(message -> Objects.isNull(Json.decodeValue(message.getPayload(),
                        EnvironmentManagerMpfErrorPayloadV2.class).get().getData().getProcessNetworkId()))
                .assertValue(message -> Objects.isNull(Json.decodeValue(message.getPayload(),
                        EnvironmentManagerMpfErrorPayloadV2.class).get().getData().getErrorLocalizationKey()))
                .assertValue(message -> message.getS3MessageKey().equals(responseKafkaMessage.getS3MessageKey()))
                .assertValue(message -> message.getMessageProcessingId().equals(responseKafkaMessage.getMessageProcessingId()))
                .assertValue(message -> message.getMessagePublishedTime() > responseKafkaMessage.getMessagePublishedTime())
                .assertValue(message -> message.getMessageProcessingStartedTime() == responseKafkaMessage.getMessageProcessingStartedTime());
    }

    @Test
    public void testNonRetryableErrors() {
        Map<String, Object> configMap = new HashMap<>();
        configMap.put(IS_RETRYABLE_BY_DEFAULT, true);

        ModuleContext moduleContext = ModuleContext.builder()
                .withConfigMap(configMap)
                .withApplicationId(uuid())
                .withManifestId(uuid())
                .withModuleName("MPFTestBaseHelper").build();

        MPFErrorHandlingUtil.handleMessageError(intermediateMessageV2, intermediateMessageV2.getMessage().getStack(),
                        intermediateMessageV2.getMessage().getContext().getHeaders().getStack(),
                        moduleContext, true,
                        new NonRetryableException("app.resource.err"), mpfS3Helper)
                .test()
                .assertValue(val -> !((Message) val.get(0)).getMessageError().isRetryableError())
                .assertValue(val -> ((Message) val.get(0)).getMessageError().getExceptionClass()
                        .equals("com.tracelink.dnp.api.exceptions.NonRetryableException"));
        verify(mpfS3Helper, times(1)).copyPresignedUrlsToMPFS3Location(anyList(), anyMap(),
                anyString(), any(Message.class), any(ContextLogger.class));
    }

    @Test
    public void testTokenValidationErrors() {
        Map<String, Object> configMap = new HashMap<>();
        configMap.put(IS_RETRYABLE_BY_DEFAULT, true);

        ModuleContext moduleContext = ModuleContext.builder()
                .withConfigMap(configMap)
                .withApplicationId(uuid())
                .withManifestId(uuid())
                .withModuleName("MPFTestBaseHelper").build();

        MPFErrorHandlingUtil.handleMessageError(intermediateMessageV2, intermediateMessageV2.getMessage().getStack(),
                        intermediateMessageV2.getMessage().getContext().getHeaders().getStack(),
                        moduleContext, true,
                        new DnpContextInitializationException(DnpContextBuilder.BuilderType.RX,
                                new TokenValidationException(TokenValidationException.Reason.INVALID_AUTHORIZATION_TOKEN_TYPE)),
                        mpfS3Helper)
                .test()
                .assertValue(val -> !((Message) val.get(0)).getMessageError().isRetryableError())
                .assertValue(val -> ((Message) val.get(0)).getMessageError().getExceptionClass()
                        .equals("com.tracelink.dnp.sdk.exceptions.DnpContextInitializationException"));
        verify(mpfS3Helper, times(1)).copyPresignedUrlsToMPFS3Location(anyList(), anyMap(),
                anyString(), any(Message.class), any(ContextLogger.class));
    }

    @Test
    public void testRetryableExceptionError() {
        Map<String, Object> configMap = new HashMap<>();
        configMap.put(IS_RETRYABLE_BY_DEFAULT, true);

        ModuleContext moduleContext = ModuleContext.builder()
                .withConfigMap(configMap)
                .withApplicationId(uuid())
                .withManifestId(uuid())
                .withModuleName("MPFTestBaseHelper").build();

        MPFErrorHandlingUtil.handleMessageError(intermediateMessageV2, intermediateMessageV2.getMessage().getStack(),
                        intermediateMessageV2.getMessage().getContext().getHeaders().getStack(),
                        moduleContext, true,
                        new RetryableException("Expected"), mpfS3Helper)
                .test()
                .assertValue(val -> ((Message) val.get(0)).getMessageError().isRetryableError())
                .assertValue(val -> ((Message) val.get(0)).getMessageError().getExceptionClass()
                        .equals("com.tracelink.dnp.api.exceptions.RetryableException"));
        verify(mpfS3Helper, times(1)).copyPresignedUrlsToMPFS3Location(anyList(), anyMap(),
                anyString(), any(Message.class), any(ContextLogger.class));
    }

    @Test
    public void testRetryableExceptionByDefault() {
        Map<String, Object> configMap = new HashMap<>();
        configMap.put(IS_RETRYABLE_BY_DEFAULT, true);

        ModuleContext moduleContext = ModuleContext.builder()
                .withConfigMap(configMap)
                .withApplicationId(uuid())
                .withManifestId(uuid())
                .withModuleName("MPFTestBaseHelper").build();

        MPFErrorHandlingUtil.handleMessageError(intermediateMessageV2, intermediateMessageV2.getMessage().getStack(),
                        intermediateMessageV2.getMessage().getContext().getHeaders().getStack(),
                        moduleContext, true,
                        new IllegalArgumentException("Expected"), mpfS3Helper)
                .test()
                .assertValue(val -> ((Message) val.get(0)).getMessageError().isRetryableError())
                .assertValue(val -> ((Message) val.get(0)).getMessageError().getExceptionClass()
                        .equals("java.lang.IllegalArgumentException"));
        verify(mpfS3Helper, times(1)).copyPresignedUrlsToMPFS3Location(anyList(), anyMap(),
                anyString(), any(Message.class), any(ContextLogger.class));
    }

    @Test
    public void testIsS3ThrottlingException() {
        assertTrue(isS3ThrottlingException(getMockS3ThrottlingException()));
        assertTrue(isS3ThrottlingException(S3Exception.builder()
                .awsErrorDetails(AwsErrorDetails.builder().errorCode("TooManyRequestsException").build()).build()));
        assertTrue(isS3ThrottlingException(S3Exception.builder().statusCode(429).build()));
        assertFalse(isS3ThrottlingException(S3Exception.builder().build()));
        assertFalse(isS3ThrottlingException(S3Exception.builder().statusCode(503).build()));
        assertFalse(isS3ThrottlingException(new MPFException("Not an S3Exception")));
    }

    @Test
    public void testIsMemoryThrottlingException() {
        assertTrue(isMemoryThrottlingException(new MPFMessageTooLargeException("Message over memory limit")));
        assertTrue(isMemoryThrottlingException(new MPFMaxWaitCyclesExceededException("Message exceeded wait cycles")));
        assertTrue(isMemoryThrottlingException(new MPFWaitCycleException("Message too large to process now")));
        assertFalse(isMemoryThrottlingException(getMockS3ThrottlingException()));
        assertFalse(isMemoryThrottlingException(new MPFException("Not a memory throttling exception")));
    }

    @Test
    public void testCalculateWaitInterval() {
        MessageRetrialConfiguration retrialConfiguration = new MessageRetrialConfiguration()
                .withMaxRetryCount(3)
                .withParkBackOffInSeconds(200);
        Map<String, Object> props = Maps.newHashMap();
        props.put("value", "key");
        GenericTLObject genericTLObject = new GenericTLObject(props);
        EnvironmentManagerMpfErrorPayloadV2 payloadV2 = new EnvironmentManagerMpfErrorPayloadV2().withData(new Data().withCurrentRetryCount(2)
                .withInitiatingMessageService("app:init-msg-srv:v1")
                .withInitiatingMessageType("app:init-msg-type:v1")
                .withErrorCode("404")
                .withInitiatingPayload(io.vertx.core.json.Json.encode(genericTLObject)));
        Message message = new Message().withRetrialConfiguration(retrialConfiguration)
                .withMessageError(new MessageError().withIsRetryableError(true));
        message.withPayload(io.vertx.core.json.Json.encode(payloadV2));
        SingleMessage<EnvironmentManagerMpfErrorPayloadV2> singleMessage = new SingleMessageImpl<>(intermediateMessageV2, payloadV2);
        // Exponential backoff
        long waitInterval = MPFErrorHandlingUtil.calculateWaitIntervalSecs(context,
                new TLDefaultMpfErrorHandler(CUSTOM_TIMER_NAME, CUSTOM_WAIT_INTERVAL),
                singleMessage.getPayload().getData().getCurrentRetryCount(),
                singleMessage.getPayloadWrapper().getRetryConfiguration().getParkBackOffInSeconds(), singleMessage);
        assertEquals(Math.round(Math.pow(2, payloadV2.getData().getCurrentRetryCount()-1) * CUSTOM_WAIT_INTERVAL), waitInterval);

        // Negative currentRetry
        payloadV2 = new EnvironmentManagerMpfErrorPayloadV2().withData(new Data().withCurrentRetryCount(-1)
                .withInitiatingMessageService("app:init-msg-srv:v1")
                .withInitiatingMessageType("app:init-msg-type:v1")
                .withErrorCode("404")
                .withInitiatingPayload(io.vertx.core.json.Json.encode(genericTLObject)));
        message = new Message().withRetrialConfiguration(retrialConfiguration)
                .withMessageError(new MessageError().withIsRetryableError(true));
        message.withPayload(io.vertx.core.json.Json.encode(payloadV2));
        singleMessage = new SingleMessageImpl<>(intermediateMessageV2, payloadV2);
        waitInterval = MPFErrorHandlingUtil.calculateWaitIntervalSecs(context,
                new TLDefaultMpfErrorHandler(CUSTOM_TIMER_NAME, CUSTOM_WAIT_INTERVAL), singleMessage.getPayload().getData().getCurrentRetryCount(),
                singleMessage.getPayloadWrapper().getRetryConfiguration().getParkBackOffInSeconds(), singleMessage);
        assertEquals(Math.round(Math.pow(2, 0) * CUSTOM_WAIT_INTERVAL), waitInterval);

        // Linear backoff
        when(configurationClient.getValue(anyString(), anyBoolean(), eq(Boolean.class))).thenReturn(true);
        waitInterval = MPFErrorHandlingUtil.calculateWaitIntervalSecs(context,
                new TLDefaultMpfErrorHandler(CUSTOM_TIMER_NAME, CUSTOM_WAIT_INTERVAL), singleMessage.getPayload().getData().getCurrentRetryCount(),
                singleMessage.getPayloadWrapper().getRetryConfiguration().getParkBackOffInSeconds(), singleMessage);
        assertEquals(2 * payloadV2.getData().getCurrentRetryCount() * CUSTOM_WAIT_INTERVAL, waitInterval);
    }

    @Test
    public void testMPFSubmitTimerException() {
        intermediateMessageV2.getMessage().setMessageType(MESSAGE_SERVICE_MANAGER_SUBMIT_MESSAGE_TIMER_TYPE_V6);

        RetryableException originalException = new RetryableException("retryable failure");

        MPFErrorHandlingUtil.handleMessageError(intermediateMessageV2, intermediateMessageV2.getMessage().getStack(),
                        intermediateMessageV2.getMessage().getContext().getHeaders().getStack(),
                        moduleContext, true, originalException, mpfS3Helper)
                .test()
                .assertError(throwable -> {
                    assertTrue(throwable instanceof MPFSubmitTimerException);
                    assertEquals("retryable failure", throwable.getMessage());
                    assertSame(originalException, throwable.getCause());
                    return true;
                });
    }

    @Test
    public void testMPFPoisonMessageException() {
        MPFPoisonMessageException mockPoisonException = new MPFPoisonMessageException("poison message detected");
        MPFErrorHandlingUtil.handleMessageError(intermediateMessageV2, intermediateMessageV2.getMessage().getStack(),
                        intermediateMessageV2.getMessage().getContext().getHeaders().getStack(),
                        moduleContext, true, mockPoisonException, mpfS3Helper)
                .test()
                .assertError(MPFPoisonMessageException.class)
                .assertErrorMessage(mockPoisonException.getMessage());
    }

    @Test
    public void testIsMPFPoisonMessageException() {
        MPFPoisonMessageException mockPoisonException = new MPFPoisonMessageException("poison message detected");
        assertTrue(isMPFPoisonMessageException(mockPoisonException));
        assertFalse(isMPFPoisonMessageException(new MPFException("Not an MPFPoisonMessageException")));
    }

    @Test
    public void testContextualOwnerRestorationOnResponseMessage() {
        Map<String, String> args = Maps.newHashMap();
        args.put("key1", "val1");
        args.put("key2", "val2");

        MPFIntermediateMessageV2 mockResponseIntermediateMessageV2 = new MPFIntermediateMessageV2(responseMessage, contextReqs)
                .withContextLogger(contextLogger)
                .withUpdatedHeader(responseMessage.getContext().getHeaders());

        String newContextualOwner = "newContextualOwner";
        mockResponseIntermediateMessageV2.getUpdatedHeader().setContextualOwner(newContextualOwner);
        assertFalse(mockResponseIntermediateMessageV2.getOriginalContextualOwner().isPresent());

        TestObserver<List<MPFPayloadBase>> msgList = MPFErrorHandlingUtil.handleMessageError(mockResponseIntermediateMessageV2, mockResponseIntermediateMessageV2.getMessage().getStack(),
                        intermediateMessageV2.getMessage().getContext().getHeaders().getStack(), moduleContext, true,
                        new RetryableException("app.resource.err", args), mpfS3Helper)
                .test()
                .awaitCount(1)
                .assertNoErrors();

        assertTrue(mockResponseIntermediateMessageV2.getOriginalContextualOwner().isPresent());
        assertEquals(CONTEXTUAL_OWNER_ID, mockResponseIntermediateMessageV2.getOriginalContextualOwner().get());
        assertEquals(CONTEXTUAL_OWNER_ID, mockResponseIntermediateMessageV2.getUpdatedHeader().getContextualOwner());
        assertFalse(msgList.values().isEmpty());
        List<MPFPayloadBase> values = msgList.values().get(0);
        assertFalse(values.isEmpty());
        Message outgoingMsg = (Message) values.get(0);
        assertEquals(CONTEXTUAL_OWNER_ID, outgoingMsg.getContext().getHeaders().getContextualOwner());
    }

    @Test
    public void testAuthzTokenRestorationOnResponseMessage() {
        Map<String, String> args = Maps.newHashMap();
        args.put("key1", "val1");
        args.put("key2", "val2");

        MPFIntermediateMessageV2 mockResponseIntermediateMessageV2 = new MPFIntermediateMessageV2(responseMessage, contextReqs)
                .withContextLogger(contextLogger)
                .withUpdatedHeader(responseMessage.getContext().getHeaders());

        String originalAuthzToken = responseMessage.getContext().getHeaders().getContext().getAuthzToken();
        String newAuthzToken = "newAuthzToken";
        mockResponseIntermediateMessageV2.getUpdatedHeader().getContext().setAuthzToken(newAuthzToken);
        assertFalse(mockResponseIntermediateMessageV2.getOriginalAuthzToken().isPresent());

        TestObserver<List<MPFPayloadBase>> msgList = MPFErrorHandlingUtil.handleMessageError(mockResponseIntermediateMessageV2, mockResponseIntermediateMessageV2.getMessage().getStack(),
                        intermediateMessageV2.getMessage().getContext().getHeaders().getStack(), moduleContext, true,
                        new RetryableException("app.resource.err", args), mpfS3Helper)
                .test()
                .awaitCount(1)
                .assertNoErrors();

        assertTrue(mockResponseIntermediateMessageV2.getOriginalAuthzToken().isPresent());
        assertEquals(originalAuthzToken, mockResponseIntermediateMessageV2.getOriginalAuthzToken().get());
        assertEquals(originalAuthzToken, mockResponseIntermediateMessageV2.getUpdatedHeader().getContext().getAuthzToken());
        assertFalse(msgList.values().isEmpty());
        List<MPFPayloadBase> values = msgList.values().get(0);
        assertFalse(values.isEmpty());
        Message outgoingMsg = (Message) values.get(0);
        assertEquals(originalAuthzToken, outgoingMsg.getContext().getHeaders().getContext().getAuthzToken());
    }

    @Test
    public void testContextualOwnerRestorationOnResponseMessage_updatedHeadersMissing() {
        Map<String, String> args = Maps.newHashMap();
        args.put("key1", "val1");
        args.put("key2", "val2");

        String newContextualOwner = "newContextualOwner";
        MPFIntermediateMessageV2 mockResponseIntermediateMessageV2 = new MPFIntermediateMessageV2(responseMessage, contextReqs)
                .withContextLogger(contextLogger);
        mockResponseIntermediateMessageV2.getMessage().getContext().getHeaders().setContextualOwner(newContextualOwner);

        assertFalse(mockResponseIntermediateMessageV2.getOriginalContextualOwner().isPresent());
        assertNull(mockResponseIntermediateMessageV2.getUpdatedHeader());

        TestObserver<List<MPFPayloadBase>> msgList = MPFErrorHandlingUtil.handleMessageError(mockResponseIntermediateMessageV2, mockResponseIntermediateMessageV2.getMessage().getStack(),
                        intermediateMessageV2.getMessage().getContext().getHeaders().getStack(), moduleContext, true,
                        new RetryableException("app.resource.err", args), mpfS3Helper)
                .test()
                .awaitCount(1)
                .assertNoErrors();

        assertTrue(mockResponseIntermediateMessageV2.getOriginalContextualOwner().isPresent());
        assertEquals(CONTEXTUAL_OWNER_ID, mockResponseIntermediateMessageV2.getOriginalContextualOwner().get());
        assertEquals(CONTEXTUAL_OWNER_ID, mockResponseIntermediateMessageV2.getUpdatedHeader().getContextualOwner());
        assertFalse(msgList.values().isEmpty());
        List<MPFPayloadBase> values = msgList.values().get(0);
        assertFalse(values.isEmpty());
        Message outgoingMsg = (Message) values.get(0);
        assertEquals(CONTEXTUAL_OWNER_ID, outgoingMsg.getContext().getHeaders().getContextualOwner());
    }

    @Test
    public void testAuthzTokenRestorationOnResponseMessage_updatedHeadersMissing() {
        Map<String, String> args = Maps.newHashMap();
        args.put("key1", "val1");
        args.put("key2", "val2");

        String originalAuthzToken = responseMessage.getContext().getHeaders().getContext().getAuthzToken();
        String newAuthzToken = "newAuthzToken";
        MPFIntermediateMessageV2 mockResponseIntermediateMessageV2 = new MPFIntermediateMessageV2(responseMessage, contextReqs)
                .withContextLogger(contextLogger);
        mockResponseIntermediateMessageV2.getMessage().getContext().getHeaders().getContext().setAuthzToken(newAuthzToken);

        assertFalse(mockResponseIntermediateMessageV2.getOriginalAuthzToken().isPresent());
        assertNull(mockResponseIntermediateMessageV2.getUpdatedHeader());

        TestObserver<List<MPFPayloadBase>> msgList = MPFErrorHandlingUtil.handleMessageError(mockResponseIntermediateMessageV2, mockResponseIntermediateMessageV2.getMessage().getStack(),
                        intermediateMessageV2.getMessage().getContext().getHeaders().getStack(), moduleContext, true,
                        new RetryableException("app.resource.err", args), mpfS3Helper)
                .test()
                .awaitCount(1)
                .assertNoErrors();

        assertTrue(mockResponseIntermediateMessageV2.getOriginalAuthzToken().isPresent());
        assertEquals(originalAuthzToken, mockResponseIntermediateMessageV2.getOriginalAuthzToken().get());
        assertEquals(originalAuthzToken, mockResponseIntermediateMessageV2.getUpdatedHeader().getContext().getAuthzToken());
        assertFalse(msgList.values().isEmpty());
        List<MPFPayloadBase> values = msgList.values().get(0);
        assertFalse(values.isEmpty());
        Message outgoingMsg = (Message) values.get(0);
        assertEquals(originalAuthzToken, outgoingMsg.getContext().getHeaders().getContext().getAuthzToken());
    }

    @Test
    public void testSanitizeMessage() {
        String mockPresignedUrl = "https://www.tracelink.com?key=usgeufoed&expires=10";
        String mockErrMsg = "Error fetching URL: ";
        String sanitizedErrMsg = MPFErrorHandlingUtil.sanitizeMessage(mockErrMsg + mockPresignedUrl, mockPresignedUrl);
        assertEquals(mockErrMsg + "[REDACTED]", sanitizedErrMsg);
    }

    @Test
    public void testSanitizeMessage_nullErrMsg() {
        String mockPresignedUrl = "https://www.tracelink.com?key=usgeufoed&expires=10";
        String sanitizedErrMsg = MPFErrorHandlingUtil.sanitizeMessage(null, mockPresignedUrl);
        assertNull(sanitizedErrMsg);
    }

    @Test
    public void testRecreateWithSanitizedMessage() {
        RuntimeException mockThrowable = new RuntimeException("mock err message");
        String mockSanitizedErrMsg = "mock sanitized err message";
        Throwable sanitizedThrowable = MPFErrorHandlingUtil.recreateWithSanitizedMessage(mockThrowable, mockSanitizedErrMsg);
        assertTrue(sanitizedThrowable instanceof RuntimeException);
        assertEquals(mockSanitizedErrMsg, sanitizedThrowable.getMessage());
        assertArrayEquals(sanitizedThrowable.getStackTrace(), mockThrowable.getStackTrace());
    }

    @Test
    public void testRecreateWithSanitizedMessage_whenNoStringCtor_thenFallback() {
        Throwable original = new java.util.concurrent.CompletionException(new RuntimeException("mock err message"));
        String sanitizedMessage = "sanitized message";
        Throwable sanitized = MPFErrorHandlingUtil.recreateWithSanitizedMessage(original, sanitizedMessage);

        assertTrue(sanitized instanceof RuntimeException);
        assertFalse(sanitized instanceof java.util.concurrent.CompletionException);
        assertEquals(sanitizedMessage, sanitized.getMessage());
        assertArrayEquals(original.getStackTrace(), sanitized.getStackTrace());
    }

    private void setupContextJs() {
        PolyglotInterop interop = PolyglotInterop.builder()
                .withLanguage(Language.JavaScript)
                .withLogger(contextLogger)
                .withContext(ContextPoolHelper.borrowContext().contents())
                .build();
        Map<String, Object> theConfig = new HashMap<>();
        theConfig.put(MAX_BACKOFF_IN_SECONDS, 100);
        theConfig.put(USE_LINEAR_BACKOFF, false);
        JsonObject configuration = JsonObject.mapFrom(theConfig).getOrElseGet(ex -> null);
        ConfigurationClientJs configClient = new ConfigurationClientJs(new ConfigurationClientImpl(configuration), interop);

        DnpContextJs spy = Mockito.spy(contextJs);
        PowerMockito.when(spy.configuration()).thenReturn(configClient);
        intermediateMessageV2.setContext(spy);
        responseIntermediateMessageV2.setContext(spy);
        when(spy.contextRx()).thenReturn(context);
        when(spy.log()).thenReturn(contextLogger);
    }
    private Map<String, Object> pushMessageToAndGetOriginalStack(MPFIntermediateMessageV2 intermediateMessage) {
        Map<String, Object> originalCallStack = new HashMap<>(intermediateMessage.getMessage().getContext().getHeaders().getStack());
        CallStackUtils.pushMessageToCallStack(moduleContext, contextLogger, intermediateMessage.getMessage());
        intermediateMessage.getUpdatedHeader().setStack(intermediateMessage.getMessage().getContext().getHeaders().getStack());
        return originalCallStack;
    }

    private static void verifyStackUnchanged(TimerJsonData timerJsonData, Map<String, Object> originalCallStack) {
        Map<String, Object> headerStack = Json.decodeValue(timerJsonData.getHeaderStack(), TypeReferences.MAP_STRING_OBJECT)
                .orElse(new HashMap<>());
        assertEquals(originalCallStack, headerStack);
    }

    private static JsonObject expectedDetails(String processValue) {
        return new JsonObject()
                .put(JsonAttributes.PROCESS_STATUS, processValue)
                .put(ERROR_MESSAGE, "app.resource.err")
                .put(JsonAttributes.TRANSACTION_PROCESSING_START_TIME, 100L)
                .put(JsonAttributes.TRANSACTION_PAUSED_START_TIME, 200L)
                .put(JsonAttributes.TRANSACTION_PROCESSING_DURATION, 100L)
                .put(JsonAttributes.TRANSACTION_PAUSED_DURATION, 200L);
    }

    private Single<WorkflowData> mockWorkflowBlob(
            boolean addMpfToTransition, boolean addCtpa) {
        WorkflowData workflowData = new WorkflowData();
        workflowData.setBaseStates(new ArrayList<>());
        workflowData.setObjectTypeId("mockObjectTypeId");
        workflowData.setApplicationId("mockApplicationId");
        workflowData.withPauseMessageFlowTypeFqn("PauseMessageFlowType");
        workflowData.withErrorMessageFlowTypeFqn("mockErrorMessageType");
        workflowData.withErrorMessageFlowService("mockErrorMessageService");
        ArrayList<WorkflowData.Transition> transitionList = new ArrayList<>();
        transitionList.add(new WorkflowData.Transition("whatever", "next", "lol", "PreciousBooty", "Unworthy", false));
        transitionList.add(new WorkflowData.Transition("Begin", "next", "eargddf", "why", "help", false));
        transitionList.add(new WorkflowData.Transition("Begin", "otherNext", "nosegddf", "what", "ayuda", true));
        if (addMpfToTransition) {
            transitionList.get(0).messageService = "IBetThisServiceDoesn'tEvenWork";
            transitionList.get(0).messageTypeFqn = "NotMYType";
        }
        workflowData.setTransitions(transitionList);
        workflowData.setDescription("mockTransition");
        return Single.just(workflowData);
    }

    public TLS3WriteResultImp mockWriteResult() {
        List<WriteResultEntry> mockEntries = new ArrayList<>();
        mockEntries.add(new TLS3WriteResultEntryImpl("some-id", "success", "1"));
        return new TLS3WriteResultImp(mockEntries);
    }
}
