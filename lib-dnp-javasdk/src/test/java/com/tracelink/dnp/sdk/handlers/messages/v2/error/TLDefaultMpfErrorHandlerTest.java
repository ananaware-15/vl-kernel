/*
 * Copyright (C) 2024. TraceLink Inc.
 * All rights reserved.
 * www.tracelink.com
 */

package com.tracelink.dnp.sdk.handlers.messages.v2.error;

import com.google.common.collect.Maps;
import com.tracelink.dnp.adminutils.WorkflowUtils;
import com.tracelink.dnp.adminutils.mpf.message.Message;
import com.tracelink.dnp.adminutils.workflow.TransactionProcessStatus;
import com.tracelink.dnp.adminutils.workflow.WorkflowData;
import com.tracelink.dnp.api.context.configuration.ConfigurationClient;
import com.tracelink.dnp.api.context.headers.EventHeaders;
import com.tracelink.dnp.api.context.headers.Headers;
import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.api.context.rx.DnpContextRx;
import com.tracelink.dnp.api.context.worldview.rx.S3ClientRx;
import com.tracelink.dnp.api.context.worldview.rx.WorldviewClientRx;
import com.tracelink.dnp.api.exceptions.BadRequestException;
import com.tracelink.dnp.api.exceptions.MPFException;
import com.tracelink.dnp.api.exceptions.NonRetryableException;
import com.tracelink.dnp.api.exceptions.RetryableException;
import com.tracelink.dnp.api.messages.v2.payload.MessageError;
import com.tracelink.dnp.api.messages.v2.payload.MessageRetrialConfiguration;
import com.tracelink.dnp.api.messages.v2.payload.PartitionGroupConfiguration;
import com.tracelink.dnp.api.models.TLJsonObject;
import com.tracelink.dnp.pojos.environmentmanager.mpferrorpayloadv2.Data;
import com.tracelink.dnp.pojos.environmentmanager.mpferrorpayloadv2.EnvironmentManagerMpfErrorPayloadV2;
import com.tracelink.dnp.pojos.environmentmanager.mpferrorpayloadv2.ErrorArguments;
import com.tracelink.dnp.sdk.context.MPFTestBaseHelper;
import com.tracelink.dnp.sdk.context.configuration.ConfigurationClientImpl;
import com.tracelink.dnp.sdk.context.rx.DnpContextRxImpl;
import com.tracelink.dnp.sdk.context.worldview.rx.WorldviewWorkflowHelper;
import com.tracelink.dnp.sdk.handlers.messages.v2.DnpBaseMessageProcessorV2;
import com.tracelink.dnp.sdk.models.GenericTLObject;
import com.tracelink.dnp.sdk.mpf.message.v2.MPFIntermediateMessageV2;
import com.tracelink.dnp.sdk.mpf.message.v2.messagewrapper.PayloadWrapperImpl;
import com.tracelink.dnp.sdk.mpf.message.v2.messagewrapper.SingleMessageImpl;
import com.tracelink.dnp.sdk.mpf.utils.MPFS3Helper;
import com.tracelink.dnp.sdk.mpf.utils.MessageUtils;
import com.tracelink.dnp.sdk.utils.ConfigUtilsForTest;
import com.tracelink.dnp.sdk.utils.JsonSchemaManager;
import com.tracelink.dnp.utils.parser.JsonObject;
import com.tracelink.wv.utils.common.util.json.JsonAttributes;
import io.reactivex.Maybe;
import io.reactivex.Single;
import io.vertx.core.json.Json;
import org.apache.commons.lang3.StringUtils;
import org.apache.commons.lang3.tuple.Triple;
import org.junit.AfterClass;
import org.junit.BeforeClass;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.powermock.api.mockito.PowerMockito;
import org.powermock.core.classloader.annotations.PrepareForTest;
import org.powermock.modules.junit4.PowerMockRunner;

import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.stream.Collectors;

import static com.tracelink.dnp.sdk.handlers.messages.v2.DnpBaseDeciderErrorMessageProcessorV2.USE_LINEAR_BACKOFF;
import static com.tracelink.dnp.sdk.handlers.messages.v2.messageflow.TransactionWorkflowRuntimeTransitionHandlerV1Test.TRANSACTION_ID;
import static com.tracelink.dnp.sdk.mpf.utils.MPFBaseUtil.DECIDER_MESSAGE_TYPE;
import static com.tracelink.dnp.sdk.mpf.utils.MPFBaseUtil.OTHER_REGION;
import static com.tracelink.dnp.sdk.mpf.utils.MPFBaseUtil.PARTITION_GROUP_NAME;
import static com.tracelink.dnp.sdk.mpf.utils.MPFBaseUtil.PARTITION_GROUP_NAME2;
import static com.tracelink.dnp.sdk.mpf.utils.MPFBaseUtil.PARTITION_KEY2;
import static com.tracelink.dnp.sdk.utils.GlobalConstants.WAS_TRANSACTION_IN_ERROR_STATE;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyBoolean;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.spy;
import static org.mockito.Mockito.when;

@PrepareForTest({
        JsonSchemaManager.class, MPFS3Helper.class, DnpBaseMessageProcessorV2.class, MessageUtils.class, WorldviewWorkflowHelper.class
})
@RunWith(PowerMockRunner.class)
public class TLDefaultMpfErrorHandlerTest extends MPFTestBaseHelper {
    private TLDefaultMpfErrorHandler defaultMpfErrorHandler;
    private MPFIntermediateMessageV2 mpfIntermediateMessage;
    private final DnpContextRxImpl contextImp = mock(DnpContextRxImpl.class);
    private DnpContextRx context = mock(DnpContextRx.class);
    private final Headers headers = mock(Headers.class);
    private final EventHeaders eventHeaders = mock(EventHeaders.class);
    private final S3ClientRx s3ClientRx = mock(S3ClientRx.class);
    private final String CUSTOM_TIMER_NAME = "CUSTOM_TIMER_NAME";
    private final long CUSTOM_WAIT_INTERVAL = 7;


    @BeforeClass
    public static void before() {
        System.out.println("*************************************************************");
        System.out.println("**** Begin Test " + TLDefaultMpfErrorHandlerTest.class);
        System.out.println("**** Any warning and errors after this point are expected");
        System.out.println("*************************************************************");
        moduleContext = ConfigUtilsForTest.getGeneralModuleContext();
    }

    @AfterClass
    public static void after() {
        System.out.println("*************************************************************");
        System.out.println("**** End Test " + TLDefaultMpfErrorHandlerTest.class);
        System.out.println("*************************************************************");
    }

    public void init() {
        super.init();
        context = mock(DnpContextRx.class);
        defaultMpfErrorHandler = new TLDefaultMpfErrorHandler();
        ContextLogger logger = mock(ContextLogger.class);
        when(context.log()).thenReturn(logger);
        when(context.headers()).thenReturn(headers);
        when(context.headers().event()).thenReturn(eventHeaders);
        when(context.worldview()).thenReturn(mock(WorldviewClientRx.class));
        when(context.worldview().s3()).thenReturn(s3ClientRx);
        ConfigurationClient cfg = new ConfigurationClientImpl(new JsonObject());
        when(context.configuration()).thenReturn(cfg);
        when(s3ClientRx.getModeledObject(any(), anyString(), any())).thenReturn(Maybe.just(
                existingData(false, "false")));
        when(contextImp.log()).thenReturn(logger);
        when(contextImp.headers()).thenReturn(headers);
        when(contextImp.headers().event()).thenReturn(eventHeaders);
        when(contextImp.getRedisClient()).thenReturn(redisClient);
        when(contextImp.worldview()).thenReturn(mock(WorldviewClientRx.class));
        when(contextImp.worldview().s3()).thenReturn(s3ClientRx);
        when(contextImp.configuration()).thenReturn(cfg);
        PowerMockito.mockStatic(WorldviewWorkflowHelper.class);
        when(WorldviewWorkflowHelper.getSubWorkflowAndVersionAndOwner(any(), any(), any(), anyBoolean()))
                .thenReturn(Single.just(Triple.of("", "wfVersion", "ownerId")));
        when(WorldviewWorkflowHelper.getWorkflowData(any(), any(), any(), any()))
                .thenReturn(mockWorkflowBlob(false, true));
    }

    @Test
    public void defaultHandlerDeciderRequest() {
        MessageRetrialConfiguration retrialConfiguration = new MessageRetrialConfiguration()
                .withMaxRetryCount(3)
                .withParkBackOffInSeconds(150);
        Map<String, Object> props = Maps.newHashMap();
        props.put(WAS_TRANSACTION_IN_ERROR_STATE, false);
        Map<String, Object> transactionDetails = Maps.newHashMap();
        transactionDetails.put(JsonAttributes.PROCESS_STATUS, TransactionProcessStatus.ERROR);
        props.put(JsonAttributes.TRANSACTION_DETAILS, transactionDetails);
        GenericTLObject genericTLObject = new GenericTLObject(props);
        String initMsgSrv = "app:init-msg-srv:v1";
        String initMsgType = DECIDER_MESSAGE_TYPE;
        EnvironmentManagerMpfErrorPayloadV2 payloadV2 = new EnvironmentManagerMpfErrorPayloadV2().withData(new Data()
                .withCurrentRetryCount(3)
                .withInitiatingMessageService(initMsgSrv)
                .withInitiatingMessageType(initMsgType)
                .withInitiatingPartitionGroup(PARTITION_GROUP_NAME)
                .withInitiatingPayload(Json.encode(genericTLObject)));
        payloadV2.withAdditionalProperty(WAS_TRANSACTION_IN_ERROR_STATE, false);
        payloadV2.withAdditionalProperty(JsonAttributes.PROCESS_STATUS, TransactionProcessStatus.ERROR);
        Message message = new Message().withRetrialConfiguration(retrialConfiguration)
                .withMessageError(new MessageError().withIsRetryableError(false));
        message.withPayload(Json.encode(payloadV2)).withMessageProcessingId("id9393").withMessagePublishedTime(10)
                .withMessageService("test_expose_field").withMessageProcessingStartedTime(11)
                .withOriginatingTLRegion("origin").withDestinationTLRegion(OTHER_REGION)
                .withPaused(false);

        mpfIntermediateMessage = new MPFIntermediateMessageV2(message, contextReqs);


        SingleMessageImpl<EnvironmentManagerMpfErrorPayloadV2> spyPayload = spy(new SingleMessageImpl<>(mpfIntermediateMessage, payloadV2));
        ((PayloadWrapperImpl) spyPayload.getPayloadWrapper()).setTransactionObjectId("non null");

        defaultMpfErrorHandler.processMessage(contextImp, spyPayload)
                .test()
                .assertValue(val -> val.getRequestList().get(0).getMessageType().equals("workflow-manager:twr-error-routing:v1"))
                .assertValue(val -> val.getRequestList().get(0).getMessageService().equals("app:init-msg-srv:v1"));
    }

    @Test
    public void testErrorRoutingDeciderRequestSkippedWhenWasTransactionErrorIsTrue() {
        MessageRetrialConfiguration retrialConfiguration = new MessageRetrialConfiguration()
                .withMaxRetryCount(3)
                .withParkBackOffInSeconds(150);
        Map<String, Object> props = Maps.newHashMap();
        props.put(WAS_TRANSACTION_IN_ERROR_STATE, true);
        Map<String, Object> transactionDetails = Maps.newHashMap();
        transactionDetails.put(JsonAttributes.PROCESS_STATUS, TransactionProcessStatus.ERROR);
        props.put(JsonAttributes.TRANSACTION_DETAILS, transactionDetails);
        GenericTLObject genericTLObject = new GenericTLObject(props);
        String initMsgSrv = "app:init-msg-srv:v1";
        String initMsgType = DECIDER_MESSAGE_TYPE;
        EnvironmentManagerMpfErrorPayloadV2 payloadV2 = new EnvironmentManagerMpfErrorPayloadV2().withData(new Data()
                .withCurrentRetryCount(3)
                .withInitiatingMessageService(initMsgSrv)
                .withInitiatingMessageType(initMsgType)
                .withInitiatingPartitionGroup(PARTITION_GROUP_NAME)
                .withInitiatingPayload(Json.encode(genericTLObject)));
        Message message = new Message().withRetrialConfiguration(retrialConfiguration)
                .withMessageError(new MessageError().withIsRetryableError(false));
        message.withPayload(Json.encode(payloadV2)).withMessageProcessingId("id9393").withMessagePublishedTime(10)
                .withMessageService("test_expose_field").withMessageProcessingStartedTime(11)
                .withOriginatingTLRegion("origin").withDestinationTLRegion(OTHER_REGION)
                .withPaused(false);

        mpfIntermediateMessage = new MPFIntermediateMessageV2(message, contextReqs);


        SingleMessageImpl<EnvironmentManagerMpfErrorPayloadV2> spyPayload = spy(new SingleMessageImpl<>(mpfIntermediateMessage, payloadV2));
        ((PayloadWrapperImpl) spyPayload.getPayloadWrapper()).setTransactionObjectId("non null");

        defaultMpfErrorHandler.processMessage(contextImp, spyPayload)
                .test()
                .assertError(MPFException.class);
    }

    @Test
    public void defaultHandlerDeciderRequestAfterRetryExhaust() {
        MessageRetrialConfiguration retrialConfiguration = new MessageRetrialConfiguration()
                .withMaxRetryCount(3)
                .withParkBackOffInSeconds(150);
        Map<String, Object> props = Maps.newHashMap();
        props.put(WAS_TRANSACTION_IN_ERROR_STATE, false);
        Map<String, Object> transactionDetails = Maps.newHashMap();
        transactionDetails.put(JsonAttributes.PROCESS_STATUS, TransactionProcessStatus.ERROR);
        props.put(JsonAttributes.TRANSACTION_DETAILS, transactionDetails);

        GenericTLObject genericTLObject = new GenericTLObject(props);
        String initMsgSrv = "app:init-msg-srv:v1";
        String initMsgType = DECIDER_MESSAGE_TYPE;
        EnvironmentManagerMpfErrorPayloadV2 payloadV2 = new EnvironmentManagerMpfErrorPayloadV2().withData(new Data()
                .withCurrentRetryCount(4)
                .withInitiatingMessageService(initMsgSrv)
                .withInitiatingMessageType(initMsgType)
                .withInitiatingPartitionGroup(PARTITION_GROUP_NAME)
                .withInitiatingPayload(Json.encode(genericTLObject)));
        payloadV2.withAdditionalProperty(WAS_TRANSACTION_IN_ERROR_STATE, false);
        payloadV2.withAdditionalProperty(JsonAttributes.PROCESS_STATUS, TransactionProcessStatus.ERROR);
        Message message = new Message().withRetrialConfiguration(retrialConfiguration)
                .withMessageError(new MessageError().withIsRetryableError(true));
        message.withPayload(Json.encode(payloadV2)).withMessageProcessingId("id9393").withMessagePublishedTime(10)
                .withMessageService("test_expose_field").withMessageProcessingStartedTime(11)
                .withOriginatingTLRegion("origin").withDestinationTLRegion(OTHER_REGION)
                .withPaused(false);

        mpfIntermediateMessage = new MPFIntermediateMessageV2(message, contextReqs);


        SingleMessageImpl<EnvironmentManagerMpfErrorPayloadV2> spyPayload = spy(new SingleMessageImpl<>(mpfIntermediateMessage, payloadV2));
        ((PayloadWrapperImpl) spyPayload.getPayloadWrapper()).setTransactionObjectId("non null");

        defaultMpfErrorHandler.processMessage(contextImp, spyPayload)
                .test()
                .assertValue(val -> val.getRequestList().get(0).getMessageType().equals("workflow-manager:twr-error-routing:v1"))
                .assertValue(val -> val.getRequestList().get(0).getMessageService().equals("app:init-msg-srv:v1"));
    }

    @Test
    public void defaultErrorMessageTypeNotDefinedInWorkflow() {
        MessageRetrialConfiguration retrialConfiguration = new MessageRetrialConfiguration()
                .withMaxRetryCount(3)
                .withParkBackOffInSeconds(150);
        Map<String, Object> props = Maps.newHashMap();
        props.put("key", "value");
        GenericTLObject genericTLObject = new GenericTLObject(props);
        String initMsgSrv = "app:init-msg-srv:v1";
        String initMsgType = DECIDER_MESSAGE_TYPE;
        EnvironmentManagerMpfErrorPayloadV2 payloadV2 = new EnvironmentManagerMpfErrorPayloadV2().withData(new Data()
                .withCurrentRetryCount(3)
                .withInitiatingMessageService(initMsgSrv)
                .withInitiatingMessageType(initMsgType)
                .withInitiatingPartitionGroup(PARTITION_GROUP_NAME)
                .withInitiatingPayload(Json.encode(genericTLObject)));
        Message message = new Message().withRetrialConfiguration(retrialConfiguration)
                .withMessageError(new MessageError().withIsRetryableError(false));
        message.withPayload(Json.encode(payloadV2)).withMessageProcessingId("id9393").withMessagePublishedTime(10)
                .withMessageService("test_expose_field").withMessageProcessingStartedTime(11)
                .withOriginatingTLRegion("origin").withDestinationTLRegion(OTHER_REGION)
                .withPaused(false);
        when(WorldviewWorkflowHelper.getWorkflowData(any(), any(), any(), any()))
                .thenReturn(mockWorkflowBlob(false, false));

        mpfIntermediateMessage = new MPFIntermediateMessageV2(message, contextReqs);


        SingleMessageImpl<EnvironmentManagerMpfErrorPayloadV2> spyPayload = spy(new SingleMessageImpl<>(mpfIntermediateMessage, payloadV2));
        ((PayloadWrapperImpl) spyPayload.getPayloadWrapper()).setTransactionObjectId("non null");

        defaultMpfErrorHandler.processMessage(contextImp, spyPayload)
                .test()
                .assertError(MPFException.class);
    }

    @Test
    public void defaultErrorMessageTypeNotDefinedInWorkflowAfterRetryExhaust() {
        MessageRetrialConfiguration retrialConfiguration = new MessageRetrialConfiguration()
                .withMaxRetryCount(3)
                .withParkBackOffInSeconds(150);
        Map<String, Object> props = Maps.newHashMap();
        props.put("key", "value");
        GenericTLObject genericTLObject = new GenericTLObject(props);
        String initMsgSrv = "app:init-msg-srv:v1";
        String initMsgType = DECIDER_MESSAGE_TYPE;
        EnvironmentManagerMpfErrorPayloadV2 payloadV2 = new EnvironmentManagerMpfErrorPayloadV2().withData(new Data()
                .withCurrentRetryCount(4)
                .withInitiatingMessageService(initMsgSrv)
                .withInitiatingMessageType(initMsgType)
                .withInitiatingPartitionGroup(PARTITION_GROUP_NAME)
                .withInitiatingPayload(Json.encode(genericTLObject)));
        Message message = new Message().withRetrialConfiguration(retrialConfiguration)
                .withMessageError(new MessageError().withIsRetryableError(true));
        message.withPayload(Json.encode(payloadV2)).withMessageProcessingId("id9393").withMessagePublishedTime(10)
                .withMessageService("test_expose_field").withMessageProcessingStartedTime(11)
                .withOriginatingTLRegion("origin").withDestinationTLRegion(OTHER_REGION)
                .withPaused(false);
        when(WorldviewWorkflowHelper.getWorkflowData(any(), any(), any(), any()))
                .thenReturn(mockWorkflowBlob(false, false));

        mpfIntermediateMessage = new MPFIntermediateMessageV2(message, contextReqs);


        SingleMessageImpl<EnvironmentManagerMpfErrorPayloadV2> spyPayload = spy(new SingleMessageImpl<>(mpfIntermediateMessage, payloadV2));
        ((PayloadWrapperImpl) spyPayload.getPayloadWrapper()).setTransactionObjectId("non null");

        defaultMpfErrorHandler.processMessage(contextImp, spyPayload)
                .test()
                .assertError(MPFException.class);
    }

    @Test
    public void defaultWasTransactionInErrorTrue() {
        MessageRetrialConfiguration retrialConfiguration = new MessageRetrialConfiguration()
                .withMaxRetryCount(3)
                .withParkBackOffInSeconds(150);
        Map<String, Object> props = Maps.newHashMap();
        props.put("key", "value");
        GenericTLObject genericTLObject = new GenericTLObject(props);
        String initMsgSrv = "app:init-msg-srv:v1";
        String initMsgType = DECIDER_MESSAGE_TYPE;
        EnvironmentManagerMpfErrorPayloadV2 payloadV2 = new EnvironmentManagerMpfErrorPayloadV2().withData(new Data()
                .withCurrentRetryCount(3)
                .withInitiatingMessageService(initMsgSrv)
                .withInitiatingMessageType(initMsgType)
                .withInitiatingPartitionGroup(PARTITION_GROUP_NAME)
                .withInitiatingPayload(Json.encode(genericTLObject)));
        Message message = new Message().withRetrialConfiguration(retrialConfiguration)
                .withMessageError(new MessageError().withIsRetryableError(false));
        message.withPayload(Json.encode(payloadV2)).withMessageProcessingId("id9393").withMessagePublishedTime(10)
                .withMessageService("test_expose_field").withMessageProcessingStartedTime(11)
                .withOriginatingTLRegion("origin").withDestinationTLRegion(OTHER_REGION)
                .withPaused(false);
        when(WorldviewWorkflowHelper.getWorkflowData(any(), any(), any(), any()))
                .thenReturn(mockWorkflowBlob(false, true));
        when(s3ClientRx.getModeledObject(any(), anyString(), any())).thenReturn(Maybe.just(
                existingData(false, "true")));

        mpfIntermediateMessage = new MPFIntermediateMessageV2(message, contextReqs);


        SingleMessageImpl<EnvironmentManagerMpfErrorPayloadV2> spyPayload = spy(new SingleMessageImpl<>(mpfIntermediateMessage, payloadV2));
        ((PayloadWrapperImpl) spyPayload.getPayloadWrapper()).setTransactionObjectId("non null");

        defaultMpfErrorHandler.processMessage(contextImp, spyPayload)
                .test()
                .assertError(MPFException.class);
    }

    @Test
    public void defaultWasTransactionInErrorTrueAfterRetryExhaust() {
        MessageRetrialConfiguration retrialConfiguration = new MessageRetrialConfiguration()
                .withMaxRetryCount(3)
                .withParkBackOffInSeconds(150);
        Map<String, Object> props = Maps.newHashMap();
        props.put("key", "value");
        GenericTLObject genericTLObject = new GenericTLObject(props);
        String initMsgSrv = "app:init-msg-srv:v1";
        String initMsgType = DECIDER_MESSAGE_TYPE;
        EnvironmentManagerMpfErrorPayloadV2 payloadV2 = new EnvironmentManagerMpfErrorPayloadV2().withData(new Data()
                .withCurrentRetryCount(4)
                .withInitiatingMessageService(initMsgSrv)
                .withInitiatingMessageType(initMsgType)
                .withInitiatingPartitionGroup(PARTITION_GROUP_NAME)
                .withInitiatingPayload(Json.encode(genericTLObject)));
        Message message = new Message().withRetrialConfiguration(retrialConfiguration)
                .withMessageError(new MessageError().withIsRetryableError(true));
        message.withPayload(Json.encode(payloadV2)).withMessageProcessingId("id9393").withMessagePublishedTime(10)
                .withMessageService("test_expose_field").withMessageProcessingStartedTime(11)
                .withOriginatingTLRegion("origin").withDestinationTLRegion(OTHER_REGION)
                .withPaused(false);
        when(WorldviewWorkflowHelper.getWorkflowData(any(), any(), any(), any()))
                .thenReturn(mockWorkflowBlob(false, true));
        when(s3ClientRx.getModeledObject(any(), anyString(), any())).thenReturn(Maybe.just(
                existingData(false, "true")));

        mpfIntermediateMessage = new MPFIntermediateMessageV2(message, contextReqs);


        SingleMessageImpl<EnvironmentManagerMpfErrorPayloadV2> spyPayload = spy(new SingleMessageImpl<>(mpfIntermediateMessage, payloadV2));
        ((PayloadWrapperImpl) spyPayload.getPayloadWrapper()).setTransactionObjectId("non null");

        defaultMpfErrorHandler.processMessage(contextImp, spyPayload)
                .test()
                .assertError(MPFException.class);
    }


    @Test
    public void testTransactionObjectNull() {
        MessageRetrialConfiguration retrialConfiguration = new MessageRetrialConfiguration()
                .withMaxRetryCount(3)
                .withParkBackOffInSeconds(150);
        Map<String, Object> props = Maps.newHashMap();
        props.put("key", "value");
        GenericTLObject genericTLObject = new GenericTLObject(props);
        String initMsgSrv = "app:init-msg-srv:v1";
        String initMsgType = DECIDER_MESSAGE_TYPE;
        EnvironmentManagerMpfErrorPayloadV2 payloadV2 = new EnvironmentManagerMpfErrorPayloadV2().withData(new Data()
                .withCurrentRetryCount(4)
                .withInitiatingMessageService(initMsgSrv)
                .withInitiatingMessageType(initMsgType)
                .withInitiatingPartitionGroup(PARTITION_GROUP_NAME)
                .withInitiatingPayload(Json.encode(genericTLObject)));
        Message message = new Message().withRetrialConfiguration(retrialConfiguration)
                .withMessageError(new MessageError().withIsRetryableError(false));
        message.withPayload(Json.encode(payloadV2)).withMessageProcessingId("id9393").withMessagePublishedTime(10)
                .withMessageService("test_expose_field").withMessageProcessingStartedTime(11)
                .withOriginatingTLRegion("origin").withDestinationTLRegion(OTHER_REGION)
                .withPaused(false);
        when(WorldviewWorkflowHelper.getWorkflowData(any(), any(), any(), any()))
                .thenReturn(mockWorkflowBlob(false, true));
        when(s3ClientRx.getModeledObject(any(), anyString(), any())).thenReturn(Maybe.empty());

        mpfIntermediateMessage = new MPFIntermediateMessageV2(message, contextReqs);


        SingleMessageImpl<EnvironmentManagerMpfErrorPayloadV2> spyPayload = spy(new SingleMessageImpl<>(mpfIntermediateMessage, payloadV2));
        ((PayloadWrapperImpl) spyPayload.getPayloadWrapper()).setTransactionObjectId("non null");

        defaultMpfErrorHandler.processMessage(contextImp, spyPayload)
                .test()
                .assertError(MPFException.class);
    }


    @Test
    public void defaultHandlerSuccess() {
        MessageRetrialConfiguration retrialConfiguration = new MessageRetrialConfiguration()
                .withMaxRetryCount(3)
                .withParkBackOffInSeconds(150);
        Map<String, Object> props = Maps.newHashMap();
        props.put("key", "value");
        GenericTLObject genericTLObject = new GenericTLObject(props);
        String initMsgSrv = "app:init-msg-srv:v1";
        String initMsgType = DECIDER_MESSAGE_TYPE;
        EnvironmentManagerMpfErrorPayloadV2 payloadV2 = new EnvironmentManagerMpfErrorPayloadV2().withData(new Data()
                .withCurrentRetryCount(3)
                .withInitiatingMessageService(initMsgSrv)
                .withInitiatingMessageType(initMsgType)
                .withInitiatingPartitionGroup(PARTITION_GROUP_NAME)
                .withInitiatingPayload(Json.encode(genericTLObject)));
        Message message = new Message().withRetrialConfiguration(retrialConfiguration)
                .withMessageError(new MessageError().withIsRetryableError(true));
        message.withPayload(Json.encode(payloadV2)).withMessageProcessingId("id9393").withMessagePublishedTime(10)
                .withMessageService("test_expose_field").withMessageProcessingStartedTime(11)
                .withOriginatingTLRegion("origin").withDestinationTLRegion(OTHER_REGION)
                .withPaused(false);

        mpfIntermediateMessage = new MPFIntermediateMessageV2(message, contextReqs);

        SingleMessageImpl<EnvironmentManagerMpfErrorPayloadV2> spyPayload = spy(new SingleMessageImpl<>(mpfIntermediateMessage, payloadV2));

        defaultMpfErrorHandler.processMessage(context, spyPayload)
                .test()
                .assertValue(val -> val.getTimerList().get(0).getMessageService().equals(initMsgSrv))
                .assertValue(val -> val.getTimerList().get(0).getMessageType().equals(initMsgType))
                .assertValue(val -> val.getTimerList().get(0).getMessageOptions().useOriginalMessageProcessingId())
                .assertValue(val -> spyPayload.getPayloadWrapper().getPublishedTime() == 10)
                .assertValue(val -> spyPayload.getPayloadWrapper().getMessageProcessingStartedTime() == 11)
                .assertValue(val -> spyPayload.getPayloadWrapper().getMessageService().equals("test_expose_field"))
                .assertValue(val -> spyPayload.getPayloadWrapper().getOriginatingTLRegion().equals("origin"))
                .assertValue(val -> spyPayload.getPayloadWrapper().getDestinationTLRegion().equals(OTHER_REGION))
                .assertValue(val -> !spyPayload.getPayloadWrapper().isPaused())
                .assertValue(val -> val.getTimerList().get(0).getMsUntilExecute() == calculateWaitInterval(payloadV2
                        .getData().getCurrentRetryCount(), retrialConfiguration.getParkBackOffInSeconds()) * 1000)
                .assertValue(val -> ((GenericTLObject) val.getTimerList()
                        .get(0).getPayload()).get("key").equals("value"))
                .assertValue(val -> (val.getTimerList()
                        .get(0).getMessageOptions().getPartitionGroupConfiguration().getPartitionGroupName().equals(PARTITION_GROUP_NAME)))
                .assertValue(val -> null == (val.getTimerList().get(0).getMessageOptions().getPartitionGroupConfiguration()
                        .getResponsePartitionGroupName()))
                .assertValue(val -> null == (val.getTimerList().get(0).getMessageOptions().getPartitionGroupConfiguration()
                        .getResponsePartitionGroupName()))
                .assertValue(val -> val.getTimerList().get(0).getTimerName().contains("pauseDurationTimer-"));
    }

    @Test
    public void defaultHandlerResponsePartitionGroupSuccess() {
        MessageRetrialConfiguration retrialConfiguration = new MessageRetrialConfiguration()
                .withMaxRetryCount(3)
                .withParkBackOffInSeconds(150);
        Map<String, Object> props = Maps.newHashMap();
        props.put("key", "value");
        GenericTLObject genericTLObject = new GenericTLObject(props);
        String initMsgSrv = "app:init-msg-srv:v1";
        String initMsgType = DECIDER_MESSAGE_TYPE;
        EnvironmentManagerMpfErrorPayloadV2 payloadV2 = new EnvironmentManagerMpfErrorPayloadV2().withData(new Data()
                .withCurrentRetryCount(3)
                .withInitiatingMessageService(initMsgSrv)
                .withInitiatingMessageType(initMsgType)
                .withInitiatingPartitionGroup(PARTITION_GROUP_NAME)
                .withInitiatingPayload(Json.encode(genericTLObject)));
        Message message = new Message().withRetrialConfiguration(retrialConfiguration)
                .withMessageError(new MessageError().withIsRetryableError(true))
                .withPartitionGroupConfiguration(new PartitionGroupConfiguration()
                        .withPartitionGroupName(PARTITION_GROUP_NAME2)
                        .withPartitionKey(PARTITION_KEY2));
        message.withPayload(Json.encode(payloadV2)).withMessageProcessingId("id9393").withMessagePublishedTime(10)
                .withMessageService("test_expose_field").withMessageProcessingStartedTime(11)
                .withOriginatingTLRegion("origin").withDestinationTLRegion(OTHER_REGION)
                .withPaused(false);

        mpfIntermediateMessage = new MPFIntermediateMessageV2(message, contextReqs);

        SingleMessageImpl<EnvironmentManagerMpfErrorPayloadV2> spyPayload = spy(new SingleMessageImpl<>(mpfIntermediateMessage, payloadV2));

        defaultMpfErrorHandler.processMessage(context, spyPayload)
                .test()
                .assertValue(val -> val.getTimerList().get(0).getMessageService().equals(initMsgSrv))
                .assertValue(val -> val.getTimerList().get(0).getMessageType().equals(initMsgType))
                .assertValue(val -> val.getTimerList().get(0).getMessageOptions().useOriginalMessageProcessingId())
                .assertValue(val -> spyPayload.getPayloadWrapper().getPublishedTime() == 10)
                .assertValue(val -> spyPayload.getPayloadWrapper().getMessageProcessingStartedTime() == 11)
                .assertValue(val -> spyPayload.getPayloadWrapper().getMessageService().equals("test_expose_field"))
                .assertValue(val -> spyPayload.getPayloadWrapper().getOriginatingTLRegion().equals("origin"))
                .assertValue(val -> spyPayload.getPayloadWrapper().getDestinationTLRegion().equals(OTHER_REGION))
                .assertValue(val -> !spyPayload.getPayloadWrapper().isPaused())
                .assertValue(val -> val.getTimerList().get(0).getMsUntilExecute() == calculateWaitInterval(payloadV2
                        .getData().getCurrentRetryCount(), retrialConfiguration.getParkBackOffInSeconds()) * 1000)
                .assertValue(val -> ((GenericTLObject) val.getTimerList()
                        .get(0).getPayload()).get("key").equals("value"))
                .assertValue(val -> (val.getTimerList()
                        .get(0).getMessageOptions().getPartitionGroupConfiguration().getPartitionGroupName().equals(PARTITION_GROUP_NAME)))
                .assertValue(val -> (val.getTimerList().get(0).getMessageOptions().getPartitionGroupConfiguration()
                        .getResponsePartitionGroupName().equals(PARTITION_GROUP_NAME2)))
                .assertValue(val -> (val.getTimerList().get(0).getMessageOptions().getPartitionGroupConfiguration()
                        .getResponsePartitionKey().equals(PARTITION_KEY2)))
                .assertValue(val -> val.getTimerList().get(0).getTimerName().contains("pauseDurationTimer-"));
    }

    @Test
    public void defaultHandlerLinearBackoff() {
        when(context.configuration()).thenReturn(new ConfigurationClientImpl(JsonObject.of(Map.of(USE_LINEAR_BACKOFF, true))));
        MessageRetrialConfiguration retrialConfiguration = new MessageRetrialConfiguration()
                .withMaxRetryCount(3)
                .withParkBackOffInSeconds(200);
        Map<String, Object> props = Maps.newHashMap();
        props.put("key", "value");
        GenericTLObject genericTLObject = new GenericTLObject(props);
        String initMsgSrv = "app:init-msg-srv:v1";
        String initMsgType = DECIDER_MESSAGE_TYPE;
        EnvironmentManagerMpfErrorPayloadV2 payloadV2 = new EnvironmentManagerMpfErrorPayloadV2().withData(new Data()
                .withCurrentRetryCount(3)
                .withInitiatingMessageService(initMsgSrv)
                .withInitiatingMessageType(initMsgType)
                .withInitiatingPartitionGroup(PARTITION_GROUP_NAME)
                .withInitiatingPayload(Json.encode(genericTLObject)));
        Message message = new Message().withRetrialConfiguration(retrialConfiguration)
                .withMessageError(new MessageError().withIsRetryableError(true));
        message.withPayload(Json.encode(payloadV2)).withMessageProcessingId("id9393").withMessagePublishedTime(10)
                .withMessageService("test_expose_field").withMessageProcessingStartedTime(11)
                .withOriginatingTLRegion("origin").withDestinationTLRegion(OTHER_REGION)
                .withPaused(false);

        mpfIntermediateMessage = new MPFIntermediateMessageV2(message, contextReqs);

        SingleMessageImpl<EnvironmentManagerMpfErrorPayloadV2> spyPayload = spy(new SingleMessageImpl<>(mpfIntermediateMessage, payloadV2));

        defaultMpfErrorHandler.processMessage(context, spyPayload)
                .test()
                .assertValue(val -> val.getTimerList().get(0).getMessageService().equals(initMsgSrv))
                .assertValue(val -> val.getTimerList().get(0).getMessageType().equals(initMsgType))
                .assertValue(val -> val.getTimerList().get(0).getMessageOptions().useOriginalMessageProcessingId())
                .assertValue(val -> spyPayload.getPayloadWrapper().getPublishedTime() == 10)
                .assertValue(val -> spyPayload.getPayloadWrapper().getMessageProcessingStartedTime() == 11)
                .assertValue(val -> spyPayload.getPayloadWrapper().getMessageService().equals("test_expose_field"))
                .assertValue(val -> spyPayload.getPayloadWrapper().getOriginatingTLRegion().equals("origin"))
                .assertValue(val -> spyPayload.getPayloadWrapper().getDestinationTLRegion().equals(OTHER_REGION))
                .assertValue(val -> !spyPayload.getPayloadWrapper().isPaused())
                .assertValue(val -> val.getTimerList().get(0).getMsUntilExecute() == retrialConfiguration.getParkBackOffInSeconds() * 2 *
                        payloadV2.getData().getCurrentRetryCount() * 1000)
                .assertValue(val -> ((GenericTLObject) val.getTimerList()
                        .get(0).getPayload()).get("key").equals("value"))
                .assertValue(val -> (val.getTimerList()
                        .get(0).getMessageOptions().getPartitionGroupConfiguration().getPartitionGroupName().equals(PARTITION_GROUP_NAME)))
                .assertValue(val -> val.getTimerList().get(0).getTimerName().contains("pauseDurationTimer-"));
    }

    @Test
    public void defaultHandlerRetriesExceeded() {
        MessageRetrialConfiguration retrialConfiguration = new MessageRetrialConfiguration()
                .withMaxRetryCount(3)
                .withParkBackOffInSeconds(200);
        Map<String, Object> props = Maps.newHashMap();
        props.put("value", "key");
        GenericTLObject genericTLObject = new GenericTLObject(props);
        String errorMessage = "Transient error detected";
        String exceptionClass = RetryableException.class.getCanonicalName();
        EnvironmentManagerMpfErrorPayloadV2 payloadV2 = new EnvironmentManagerMpfErrorPayloadV2().withData(new Data().withCurrentRetryCount(4)
                .withExceptionClass(exceptionClass)
                .withErrorMessage(errorMessage)
                .withInitiatingMessageService("app:init-msg-srv:v1")
                .withInitiatingMessageType("app:init-msg-type:v1")
                        .withErrorCode("404")
                .withInitiatingPayload(Json.encode(genericTLObject)));
        Message message = new Message().withRetrialConfiguration(retrialConfiguration)
                .withMessageError(new MessageError().withIsRetryableError(true));
        message.withPayload(Json.encode(payloadV2));

        mpfIntermediateMessage = new MPFIntermediateMessageV2(message, contextReqs);

        defaultMpfErrorHandler.processMessage(context, new SingleMessageImpl<>(mpfIntermediateMessage, payloadV2))
                .test()
                .assertFailureAndMessage(NonRetryableException.class, errorMessage)
                .assertError(err -> 400 == ((NonRetryableException) err).getErrorCode());
    }

    @Test
    public void errorParsingErrorCode() {
        MessageRetrialConfiguration retrialConfiguration = new MessageRetrialConfiguration()
                .withMaxRetryCount(3)
                .withParkBackOffInSeconds(200);
        Map<String, Object> props = Maps.newHashMap();
        props.put("value", "key");
        GenericTLObject genericTLObject = new GenericTLObject(props);
        EnvironmentManagerMpfErrorPayloadV2 payloadV2 = new EnvironmentManagerMpfErrorPayloadV2().withData(new Data().withCurrentRetryCount(1)
                .withInitiatingMessageService("app:init-msg-srv:v1")
                .withInitiatingMessageType("app:init-msg-type:v1")
                .withInitiatingPayload(Json.encode(genericTLObject)).withErrorCode("NotANumber"));
        Message message = new Message().withRetrialConfiguration(retrialConfiguration)
                .withMessageError(new MessageError().withIsRetryableError(false));
        message.withPayload(Json.encode(payloadV2));

        mpfIntermediateMessage = new MPFIntermediateMessageV2(message, contextReqs);

        defaultMpfErrorHandler.processMessage(context, new SingleMessageImpl<>(mpfIntermediateMessage, payloadV2))
                .test()
                .assertError(err -> err instanceof NonRetryableException)
                .assertError(err -> 400 == ((NonRetryableException) err).getErrorCode());
    }

    @Test
    public void defaultHandlerNonRetryableError() {
        when(context.configuration()).thenReturn(new ConfigurationClientImpl(JsonObject.of((Map.of("isRetryableByDefault", true)))));
        MessageRetrialConfiguration retrialConfiguration = new MessageRetrialConfiguration()
                .withMaxRetryCount(3)
                .withParkBackOffInSeconds(200);
        Map<String, Object> props = Maps.newHashMap();
        props.put("value", "key");
        GenericTLObject genericTLObject = new GenericTLObject(props);
        String errorMessage = "Bad request detected";
        String exceptionClass = BadRequestException.class.getCanonicalName();
        EnvironmentManagerMpfErrorPayloadV2 payloadV2 = new EnvironmentManagerMpfErrorPayloadV2().withData(new Data()
                .withExceptionClass(exceptionClass)
                .withErrorMessage(errorMessage)
                .withCurrentRetryCount(1)
                .withInitiatingMessageService("app:init-msg-srv:v1")
                .withInitiatingMessageType("app:init-msg-type:v1")
                .withInitiatingPayload(Json.encode(genericTLObject)));
        Message message = new Message().withRetrialConfiguration(retrialConfiguration)
                .withMessageError(new MessageError().withIsRetryableError(false));
        message.withPayload(Json.encode(payloadV2));

        mpfIntermediateMessage = new MPFIntermediateMessageV2(message, contextReqs);

        defaultMpfErrorHandler.processMessage(context, new SingleMessageImpl<>(mpfIntermediateMessage, payloadV2))
                .test()
                .assertFailureAndMessage(NonRetryableException.class, errorMessage)
                .assertError(err -> 400 == ((NonRetryableException) err).getErrorCode());
    }

    @Test
    public void defaultHandlerNonRetryableLegacyHandling() {
        when(context.configuration()).thenReturn(new ConfigurationClientImpl(JsonObject.of((Map.of("isRetryableByDefault", false)))));
        MessageRetrialConfiguration retrialConfiguration = new MessageRetrialConfiguration()
                .withMaxRetryCount(3)
                .withParkBackOffInSeconds(200);
        Map<String, Object> props = Maps.newHashMap();
        props.put("value", "key");
        GenericTLObject genericTLObject = new GenericTLObject(props);
        String errorMessage = "Bad request detected";
        String exceptionClass = BadRequestException.class.getCanonicalName();
        EnvironmentManagerMpfErrorPayloadV2 payloadV2 = new EnvironmentManagerMpfErrorPayloadV2().withData(new Data()
                .withExceptionClass(exceptionClass)
                .withErrorMessage(errorMessage)
                .withCurrentRetryCount(1)
                .withInitiatingMessageService("app:init-msg-srv:v1")
                .withInitiatingMessageType("app:init-msg-type:v1")
                .withInitiatingPayload(Json.encode(genericTLObject)));
        Message message = new Message().withRetrialConfiguration(retrialConfiguration)
                .withMessageError(new MessageError().withIsRetryableError(false));
        message.withPayload(Json.encode(payloadV2));

        mpfIntermediateMessage = new MPFIntermediateMessageV2(message, contextReqs);

        defaultMpfErrorHandler.processMessage(context, new SingleMessageImpl<>(mpfIntermediateMessage, payloadV2))
                .test()
                .assertFailureAndMessage(MPFException.class, errorMessage)
                .assertError(err -> 500 == ((MPFException) err).getErrorCode());
    }

    @Test
    public void defaultHandlerErrorArgsPresent() {
        when(context.configuration()).thenReturn(new ConfigurationClientImpl(JsonObject.of((Map.of("isRetryableByDefault", true)))));
        MessageRetrialConfiguration retrialConfiguration = new MessageRetrialConfiguration()
                .withMaxRetryCount(3)
                .withParkBackOffInSeconds(200);
        Map<String, Object> props = Maps.newHashMap();
        props.put("value", "key");
        GenericTLObject genericTLObject = new GenericTLObject(props);
        List<ErrorArguments> errorArguments = List.of(new ErrorArguments().withKey("key1").withValue("val1"),
                new ErrorArguments().withKey("key2").withValue("val2"));
        EnvironmentManagerMpfErrorPayloadV2 payloadV2 = new EnvironmentManagerMpfErrorPayloadV2().withData(new Data()
                .withErrorArgs(errorArguments)
                .withCurrentRetryCount(1)
                .withInitiatingMessageService("app:init-msg-srv:v1")
                .withInitiatingMessageType("app:init-msg-type:v1")
                .withInitiatingPayload(Json.encode(genericTLObject)));
        Message message = new Message().withRetrialConfiguration(retrialConfiguration)
                .withMessageError(new MessageError().withIsRetryableError(false));
        message.withPayload(Json.encode(payloadV2));

        mpfIntermediateMessage = new MPFIntermediateMessageV2(message, contextReqs);

        List<String> formattedErrorArgs = errorArguments.stream()
                .map(arg -> arg.getKey() + ":" + arg.getValue()).collect(Collectors.toList());
        defaultMpfErrorHandler.processMessage(context, new SingleMessageImpl<>(mpfIntermediateMessage, payloadV2))
                .test()
                .assertFailureAndMessage(NonRetryableException.class,
                        com.tracelink.dnp.utils.parser.Json.encode(formattedErrorArgs).orElse(formattedErrorArgs.toString()))
                .assertError(err -> 400 == ((NonRetryableException) err).getErrorCode());
    }

    @Test
    public void defaultHandlerWithOverridesSuccess() {
        TLDefaultMpfErrorHandler overriddenDefaultHandler = spy(new TLDefaultMpfErrorHandler(CUSTOM_TIMER_NAME,
                CUSTOM_WAIT_INTERVAL));

        MessageRetrialConfiguration retrialConfiguration = new MessageRetrialConfiguration()
                .withMaxRetryCount(3)
                .withParkBackOffInSeconds(200);
        Map<String, Object> props = Maps.newHashMap();
        props.put("key", "value");
        GenericTLObject genericTLObject = new GenericTLObject(props);
        String initMsgSrv = "app:init-msg-srv:v1";
        String initMsgType = DECIDER_MESSAGE_TYPE;
        EnvironmentManagerMpfErrorPayloadV2 payloadV2 = new EnvironmentManagerMpfErrorPayloadV2().withData(new Data()
                .withCurrentRetryCount(3)
                .withInitiatingMessageService(initMsgSrv)
                .withInitiatingMessageType(initMsgType)
                .withInitiatingPartitionGroup(PARTITION_GROUP_NAME)
                .withInitiatingPayload(Json.encode(genericTLObject)));
        Message message = new Message().withRetrialConfiguration(retrialConfiguration)
                .withMessageError(new MessageError().withIsRetryableError(true));
        message.withPayload(Json.encode(payloadV2)).withMessageProcessingId("id9393").withMessagePublishedTime(10)
                .withMessageService("test_expose_field").withMessageProcessingStartedTime(11)
                .withOriginatingTLRegion("origin").withDestinationTLRegion(OTHER_REGION)
                .withPaused(false);

        mpfIntermediateMessage = new MPFIntermediateMessageV2(message, contextReqs);

        SingleMessageImpl<EnvironmentManagerMpfErrorPayloadV2> spyPayload = spy(new SingleMessageImpl<>(mpfIntermediateMessage, payloadV2));

        overriddenDefaultHandler.processMessage(context, spyPayload)
                .test()
                .assertValue(val -> val.getTimerList().get(0).getMessageService().equals(initMsgSrv))
                .assertValue(val -> val.getTimerList().get(0).getMessageType().equals(initMsgType))
                .assertValue(val -> val.getTimerList().get(0).getMessageOptions().useOriginalMessageProcessingId())
                .assertValue(val -> spyPayload.getPayloadWrapper().getPublishedTime() == 10)
                .assertValue(val -> spyPayload.getPayloadWrapper().getMessageProcessingStartedTime() == 11)
                .assertValue(val -> spyPayload.getPayloadWrapper().getMessageService().equals("test_expose_field"))
                .assertValue(val -> spyPayload.getPayloadWrapper().getOriginatingTLRegion().equals("origin"))
                .assertValue(val -> spyPayload.getPayloadWrapper().getDestinationTLRegion().equals(OTHER_REGION))
                .assertValue(val -> !spyPayload.getPayloadWrapper().isPaused())
                .assertValue(val -> val.getTimerList().get(0).getMsUntilExecute() == CUSTOM_WAIT_INTERVAL * 1000)
                .assertValue(val -> CUSTOM_TIMER_NAME.equals(val.getTimerList().get(0).getTimerName()))
                .assertValue(val -> ((GenericTLObject) val.getTimerList()
                        .get(0).getPayload()).get("key").equals("value"))
                .assertValue(val -> (val.getTimerList()
                        .get(0).getMessageOptions().getPartitionGroupConfiguration().getPartitionGroupName().equals(PARTITION_GROUP_NAME)));
    }

    private long calculateWaitInterval(int currentRetryCount, long parkBackOffInSeconds){
        return Math.round(Math.pow(2, currentRetryCount-1) * parkBackOffInSeconds);
    }

    private JsonObject existingData(boolean transactionProcessing, String wasTransactionInError) {
        JsonObject data = new JsonObject();
        data.put("ExistingAttribute", "AnotherAttribute");
        JsonObject existing = new JsonObject();
        existing.put(JsonAttributes.ID, "STATIC#tracelink_twf/00/objectType=appName:objectType/id=00000000-0000-0000-0000-000000000000");
        existing.put(JsonAttributes.DATA, data);
        existing.put(JsonAttributes.WORKFLOW_BASE_STATE, "whatever");
        existing.put(JsonAttributes.SCHEMA_ID, "appname:objectType");
        existing.put(JsonAttributes.SCHEMA_VERSION, 1);
        existing.put(JsonAttributes.DATA_VERSION, 5);
        existing.put(JsonAttributes.TRANSACTION_DETAILS, new JsonObject());
        existing.getJsonObject(JsonAttributes.TRANSACTION_DETAILS).put(JsonAttributes.PROCESS_STATUS,
                TransactionProcessStatus.ERROR.value());
        existing.put(WAS_TRANSACTION_IN_ERROR_STATE, wasTransactionInError);
        if (transactionProcessing) {
            existing.getJsonObject(JsonAttributes.TRANSACTION_DETAILS)
                    .put(JsonAttributes.TRANSACTION_PROCESSING_START_TIME, Instant.now().toEpochMilli()-200)
                    .put(JsonAttributes.TRANSACTION_PAUSED_START_TIME, Instant.now().toEpochMilli())
                    .put(JsonAttributes.TRANSACTION_PROCESSING_DURATION, 100L);;
        }
        return existing;
    }

    private Single<WorkflowData> mockWorkflowBlob(boolean addMpfToTransition,  boolean includeErrorWorkflowMessageType) {
        WorkflowData workflowData = new WorkflowData();
        workflowData.setBaseStates(new ArrayList<>());
        workflowData.setObjectTypeId("mockObjectTypeId");
        workflowData.setApplicationId("mockApplicationId");
        workflowData.setBaseWorkflowId("baseWorkflowId");
        ArrayList<WorkflowData.Transition> transitionList = new ArrayList<>();
        transitionList.add(new WorkflowData.Transition("whatever", "next", "lol", "PreciousBooty", "Unworthy", false));
        transitionList.add(new WorkflowData.Transition("Begin", "next", "eargddf", "why", "help", false));
        transitionList.add(new WorkflowData.Transition("Begin", "otherNext", "nosegddf", "what", "ayuda", true));
        if (addMpfToTransition) {
            transitionList.get(0).messageService = "IBetThisServiceDoesn'tEvenWork";
            transitionList.get(0).messageTypeFqn = "NotMYType";
        }

        if(includeErrorWorkflowMessageType){
            workflowData.withErrorMessageFlowTypeFqn("messageTypeForErrorWorkflow");
            workflowData.withErrorMessageFlowService("serviceForErrorWorkflow");
        }

        workflowData.setTransitions(transitionList);
        workflowData.setDescription("mockTransition");
        return Single.just(workflowData);
    }
}
