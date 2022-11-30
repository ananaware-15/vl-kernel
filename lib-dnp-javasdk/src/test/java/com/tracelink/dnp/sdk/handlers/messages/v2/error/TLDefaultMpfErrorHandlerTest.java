/*
 * Copyright (C) 2022. TraceLink Inc.
 * All rights reserved.
 * www.tracelink.com
 */

package com.tracelink.dnp.sdk.handlers.messages.v2.error;

import com.google.common.collect.Maps;
import com.tracelink.dnp.api.context.headers.EventHeaders;
import com.tracelink.dnp.api.context.headers.Headers;
import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.api.context.rx.DnpContextRx;
import com.tracelink.dnp.api.context.worldview.rx.S3ClientRx;
import com.tracelink.dnp.api.context.worldview.rx.WorldviewClientRx;
import com.tracelink.dnp.api.context.worldview.s3.presignedUrl.S3PresignedToGetRequest;
import com.tracelink.dnp.api.context.worldview.tldb.S3TypeEnum;
import com.tracelink.dnp.api.exceptions.MPFException;
import com.tracelink.dnp.api.messages.v2.payload.MessageError;
import com.tracelink.dnp.api.messages.v2.payload.MessageRetrialConfiguration;
import com.tracelink.dnp.pojos.environmentmanager.mpferrorpayloadv1.Data;
import com.tracelink.dnp.pojos.environmentmanager.mpferrorpayloadv1.EnvironmentManagerMpfErrorPayloadV1;
import com.tracelink.dnp.sdk.context.MPFTestBaseHelper;
import com.tracelink.dnp.sdk.handlers.messages.v2.DnpBaseMessageProcessorV2;
import com.tracelink.dnp.sdk.models.GenericTLObject;
import com.tracelink.dnp.sdk.mpf.message.v2.MPFIntermediateMessageV2;
import com.tracelink.dnp.sdk.mpf.message.v2.Message;
import com.tracelink.dnp.sdk.mpf.message.v2.messagewrapper.SingleMessageImpl;
import com.tracelink.dnp.sdk.mpf.utils.MPFBaseUtil;
import com.tracelink.dnp.sdk.mpf.utils.MPFS3Helper;
import com.tracelink.dnp.sdk.mpf.utils.MessageUtils;
import com.tracelink.dnp.sdk.mpf.utils.pojos.PresignedUrlTestClass;
import com.tracelink.dnp.sdk.utils.ConfigUtilsForTest;
import com.tracelink.dnp.sdk.utils.JsonSchemaManager;
import io.reactivex.Single;
import io.vertx.core.json.Json;
import org.junit.After;
import org.junit.AfterClass;
import org.junit.Before;
import org.junit.BeforeClass;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.powermock.core.classloader.annotations.PrepareForTest;
import org.powermock.modules.junit4.PowerMockRunner;
import software.amazon.awssdk.services.s3.model.PutObjectResponse;

import java.util.Map;

import static com.tracelink.dnp.sdk.mpf.utils.MPFBaseUtil.DECIDER_MESSAGE_TYPE;
import static com.tracelink.dnp.sdk.mpf.utils.MPFBaseUtil.DECIDER_MESSAGE_TYPE_PRESIGNED_URL;
import static com.tracelink.dnp.sdk.mpf.utils.MPFBaseUtil.PRESIGNED_URL_PAYLOAD_SCHEMA_NAME;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.atLeastOnce;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

@PrepareForTest({
        JsonSchemaManager.class, MPFS3Helper.class, DnpBaseMessageProcessorV2.class, MessageUtils.class
})
@RunWith(PowerMockRunner.class)
public class TLDefaultMpfErrorHandlerTest extends MPFTestBaseHelper {
    private TLDefaultMpfErrorHandler defaultMpfErrorHandler;
    private MPFIntermediateMessageV2 mpfIntermediateMessage;
    private DnpContextRx context = mock(DnpContextRx.class);
    private final Headers headers = mock(Headers.class);
    private final EventHeaders eventHeaders = mock(EventHeaders.class);
    private final S3ClientRx s3ClientRx = mock(S3ClientRx.class);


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

    @Before
    public void beforeEach() throws Exception {
        init();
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
    }

    @After
    public void clean() {

    }

    @Test
    public void defaultHandlerSuccess() {
        MessageRetrialConfiguration retrialConfiguration = new MessageRetrialConfiguration()
                .withMaxRetryCount(3)
                .withParkBackOffInSeconds(200);
        Map<String, Object> props = Maps.newHashMap();
        props.put("key", "value");
        GenericTLObject genericTLObject = new GenericTLObject(props);
        String initMsgSrv = "app:init-msg-srv:v1";
        String initMsgType = DECIDER_MESSAGE_TYPE;
        EnvironmentManagerMpfErrorPayloadV1 payloadV2 = new EnvironmentManagerMpfErrorPayloadV1().withData(new Data()
                .withCurrentRetryCount(3)
                .withInitiatingMessageService(initMsgSrv)
                .withInitiatingMessageType(initMsgType)
                .withInitiatingPayload(Json.encode(genericTLObject)));
        Message message = new Message().withRetrialConfiguration(retrialConfiguration)
                .withMessageError(new MessageError().withIsRetryableError(true));
        message.withPayload(Json.encode(payloadV2)).withMessageProcessingId("id9393");

        mpfIntermediateMessage = new MPFIntermediateMessageV2(message, contextReqs);

        defaultMpfErrorHandler.processMessage(context, new SingleMessageImpl<>(mpfIntermediateMessage, payloadV2))
                .test()
                .assertValue(val -> val.getTimerList().get(0).getMessageService().equals(initMsgSrv))
                .assertValue(val -> val.getTimerList().get(0).getMessageType().equals(initMsgType))
                .assertValue(val -> val.getTimerList().get(0).getMsUntilExecute() == retrialConfiguration.getParkBackOffInSeconds() * 2 *
                        payloadV2.getData().getCurrentRetryCount() * 1000)
                .assertValue(val -> ((GenericTLObject) val.getTimerList()
                        .get(0).getPayload()).get("key").equals("value"));
    }

    @Test
    public void defaultHandlerPresignedUrlSuccess() {
        MessageRetrialConfiguration retrialConfiguration = new MessageRetrialConfiguration()
                .withMaxRetryCount(3)
                .withParkBackOffInSeconds(200);
        String initialPresignedUrl = "generated url";
        String updatedPresignedUrl = "refreshed pre-signed url";
        PresignedUrlTestClass testPayload = MPFBaseUtil.createMockTlObjectWithPresignedUrls(initialPresignedUrl);
        String initMsgSrv = "app:init-msg-srv:v1";
        String initMsgType = DECIDER_MESSAGE_TYPE_PRESIGNED_URL;
        EnvironmentManagerMpfErrorPayloadV1 payloadV2 = new EnvironmentManagerMpfErrorPayloadV1().withData(new Data()
                .withCurrentRetryCount(3)
                .withInitiatingMessageService(initMsgSrv)
                .withInitiatingMessageType(initMsgType)
                .withInitiatingPayload(Json.encode(testPayload)));
        Message message = new Message().withRetrialConfiguration(retrialConfiguration)
                .withMessageError(new MessageError().withIsRetryableError(true));
        message.withPayload(Json.encode(payloadV2)).withMessageProcessingId("id9393");

        mpfIntermediateMessage = new MPFIntermediateMessageV2(message, contextReqs);
        when(s3ClientRx.copyPresignedURLObject(anyString(), any(S3TypeEnum.class), anyString()))
                .thenReturn(Single.just(PutObjectResponse.builder().eTag("123").build()));
        when(s3ClientRx.generatePresignedUrlV2(any(S3PresignedToGetRequest.class)))
                .thenReturn(Single.just(updatedPresignedUrl));

        defaultMpfErrorHandler.processMessage(context, new SingleMessageImpl<>(mpfIntermediateMessage, payloadV2))
                .test()
                .assertValue(val -> val.getTimerList().get(0).getMessageService().equals(initMsgSrv))
                .assertValue(val -> val.getTimerList().get(0).getMessageType().equals(initMsgType))
                .assertValue(val -> val.getTimerList().get(0).getMsUntilExecute()
                        == retrialConfiguration.getParkBackOffInSeconds() * 2 *
                        payloadV2.getData().getCurrentRetryCount() * 1000)
                .assertValue(val -> Json.decodeValue(Json.encode(val.getTimerList().get(0).getPayload()),
                        PresignedUrlTestClass.class)
                        .equals(MPFBaseUtil.createMockTlObjectWithPresignedUrls(updatedPresignedUrl)));
        int expectedNumUrlFields =
                MPFBaseUtil.getPresignedUrlTestClassFieldNames(PRESIGNED_URL_PAYLOAD_SCHEMA_NAME).size();
        verify(s3ClientRx, times(expectedNumUrlFields))
                .copyPresignedURLObject(eq(initialPresignedUrl), eq(S3TypeEnum.STATIC), anyString());
        verify(s3ClientRx, times(expectedNumUrlFields)).generatePresignedUrlV2(any(S3PresignedToGetRequest.class));
    }


    @Test
    public void defaultHandlerPresignedUrlRegenerateFailure() {
        MessageRetrialConfiguration retrialConfiguration = new MessageRetrialConfiguration()
                .withMaxRetryCount(3)
                .withParkBackOffInSeconds(200);
        String initialPresignedUrl = "generated url";
        PresignedUrlTestClass testPayload = MPFBaseUtil.createMockTlObjectWithPresignedUrls(initialPresignedUrl);
        String initMsgSrv = "app:init-msg-srv:v1";
        String initMsgType = DECIDER_MESSAGE_TYPE_PRESIGNED_URL;
        EnvironmentManagerMpfErrorPayloadV1 payloadV2 = new EnvironmentManagerMpfErrorPayloadV1().withData(new Data()
                .withCurrentRetryCount(3)
                .withInitiatingMessageService(initMsgSrv)
                .withInitiatingMessageType(initMsgType)
                .withInitiatingPayload(Json.encode(testPayload)));
        Message message = new Message().withRetrialConfiguration(retrialConfiguration)
                .withMessageError(new MessageError().withIsRetryableError(true));
        message.withPayload(Json.encode(payloadV2)).withMessageProcessingId("id9393");

        mpfIntermediateMessage = new MPFIntermediateMessageV2(message, contextReqs);
        when(s3ClientRx.copyPresignedURLObject(anyString(), any(S3TypeEnum.class), anyString()))
                .thenReturn(Single.just(PutObjectResponse.builder().eTag("123").build()));
        when(s3ClientRx.generatePresignedUrlV2(any(S3PresignedToGetRequest.class)))
                .thenReturn(Single.error(new RuntimeException("Failed to generate pre-signed url")));

        defaultMpfErrorHandler.processMessage(context, new SingleMessageImpl<>(mpfIntermediateMessage, payloadV2))
                .test()
                .assertValue(val -> val.getTimerList().get(0).getMessageService().equals(initMsgSrv))
                .assertValue(val -> val.getTimerList().get(0).getMessageType().equals(initMsgType))
                .assertValue(val -> val.getTimerList().get(0).getMsUntilExecute()
                        == retrialConfiguration.getParkBackOffInSeconds() * 2 *
                        payloadV2.getData().getCurrentRetryCount() * 1000)
                .assertValue(val -> Json.decodeValue(Json.encode(val.getTimerList().get(0).getPayload()),
                                PresignedUrlTestClass.class).equals(testPayload));
        int expectedNumUrlFields =
                MPFBaseUtil.getPresignedUrlTestClassFieldNames(PRESIGNED_URL_PAYLOAD_SCHEMA_NAME).size();
        verify(s3ClientRx, times(expectedNumUrlFields))
                .copyPresignedURLObject(eq(initialPresignedUrl), eq(S3TypeEnum.STATIC), anyString());
        verify(s3ClientRx, times(expectedNumUrlFields)).generatePresignedUrlV2(any(S3PresignedToGetRequest.class));
    }

    @Test
    public void defaultHandlerRetriesExceeded() {
        MessageRetrialConfiguration retrialConfiguration = new MessageRetrialConfiguration()
                .withMaxRetryCount(3)
                .withParkBackOffInSeconds(200);
        Map<String, Object> props = Maps.newHashMap();
        props.put("value", "key");
        GenericTLObject genericTLObject = new GenericTLObject(props);
        EnvironmentManagerMpfErrorPayloadV1 payloadV2 = new EnvironmentManagerMpfErrorPayloadV1().withData(new Data().withCurrentRetryCount(4)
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
                .assertError(err -> err instanceof MPFException)
                .assertError(err -> 404 == ((MPFException) err).getErrorCode());
    }

    @Test
    public void errorParsingErrorCode() {
        MessageRetrialConfiguration retrialConfiguration = new MessageRetrialConfiguration()
                .withMaxRetryCount(3)
                .withParkBackOffInSeconds(200);
        Map<String, Object> props = Maps.newHashMap();
        props.put("value", "key");
        GenericTLObject genericTLObject = new GenericTLObject(props);
        EnvironmentManagerMpfErrorPayloadV1 payloadV2 = new EnvironmentManagerMpfErrorPayloadV1().withData(new Data().withCurrentRetryCount(1)
                .withInitiatingMessageService("app:init-msg-srv:v1")
                .withInitiatingMessageType("app:init-msg-type:v1")
                .withInitiatingPayload(Json.encode(genericTLObject)).withErrorCode("NotANumber"));
        Message message = new Message().withRetrialConfiguration(retrialConfiguration)
                .withMessageError(new MessageError().withIsRetryableError(false));
        message.withPayload(Json.encode(payloadV2));

        mpfIntermediateMessage = new MPFIntermediateMessageV2(message, contextReqs);

        defaultMpfErrorHandler.processMessage(context, new SingleMessageImpl<>(mpfIntermediateMessage, payloadV2))
                .test()
                .assertError(err -> err instanceof MPFException)
                .assertError(err -> 500 == ((MPFException) err).getErrorCode());
    }
}
