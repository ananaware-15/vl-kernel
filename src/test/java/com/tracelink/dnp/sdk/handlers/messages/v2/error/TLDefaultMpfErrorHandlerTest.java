/*
 * Copyright (C) 2022. TraceLink Inc.
 * All rights reserved.
 * www.tracelink.com
 */

package com.tracelink.dnp.sdk.handlers.messages.v2.error;

import com.google.common.collect.Maps;
import com.tracelink.dnp.api.TLObject;
import com.tracelink.dnp.api.context.headers.EventHeaders;
import com.tracelink.dnp.api.context.headers.Headers;
import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.api.context.rx.DnpContextRx;
import com.tracelink.dnp.api.exceptions.MPFException;
import com.tracelink.dnp.api.messages.v2.payload.MessageError;
import com.tracelink.dnp.api.messages.v2.payload.MessageRetrialConfiguration;
import com.tracelink.dnp.pojos.applicationmanager.fetchmessagetypesresponsev2.MessageType;
import com.tracelink.dnp.pojos.environmentmanager.mpferrorpayloadv1.Data;
import com.tracelink.dnp.pojos.environmentmanager.mpferrorpayloadv1.EnvironmentManagerMpfErrorPayloadV1;
import com.tracelink.dnp.pojos.headers.internalrequestheaderv2.HeadersInternalRequestHeaderV2;
import com.tracelink.dnp.sdk.context.MPFTestBaseHelper;
import com.tracelink.dnp.sdk.context.ModuleContext;
import com.tracelink.dnp.sdk.handlers.messages.v2.DnpBaseMessageProcessorV2;
import com.tracelink.dnp.sdk.models.GenericTLObject;
import com.tracelink.dnp.sdk.mpf.message.v2.MPFIntermediateMessageV2;
import com.tracelink.dnp.sdk.mpf.message.v2.Message;
import com.tracelink.dnp.sdk.mpf.message.v2.s3details.MessageRequestDetail;
import com.tracelink.dnp.sdk.mpf.message.v2.messagewrapper.SingleMessageImpl;
import com.tracelink.dnp.sdk.mpf.utils.MPFS3Helper;
import com.tracelink.dnp.sdk.mpf.utils.MessageUtils;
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
import org.mockito.Mockito;
import org.powermock.api.mockito.PowerMockito;
import org.powermock.core.classloader.annotations.PrepareForTest;
import org.powermock.modules.junit4.PowerMockRunner;

import java.util.Map;
import java.util.Optional;

import static com.tracelink.dnp.sdk.mpf.utils.MPFBaseUtil.getMockDefaultConfigMap;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyList;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

@PrepareForTest({
        JsonSchemaManager.class, MPFS3Helper.class, DnpBaseMessageProcessorV2.class, MessageUtils.class
})
@RunWith(PowerMockRunner.class)
public class TLDefaultMpfErrorHandlerTest extends MPFTestBaseHelper {
    private TLDefaultMpfErrorHandler defaultMpfErrorHandler;
    private MPFIntermediateMessageV2 mpfIntermediateMessage;
    private DnpContextRx context = mock(DnpContextRx.class);
    private Headers headers = mock(Headers.class);
    private EventHeaders eventHeaders = mock(EventHeaders.class);
    private static ClassLoader classLoader;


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
        io.vertx.core.json.JsonObject config = new io.vertx.core.json.JsonObject(getMockDefaultConfigMap());
        moduleContext = ModuleContext.builder(config).withModuleClassLoader(classLoader).build();
        init();
    }


    public void init() {
        super.init();
        context = mock(DnpContextRx.class);
        PowerMockito.mockStatic(MessageUtils.class);
        MessageType messageType = new MessageType()
                .withMessageClass(MessageType.MessageClass.ERROR_RESPONSE)
                .withPayloadSchemaName("environment-manager:mpfErrorPayload:v1");
        when(MessageUtils.getMessageType(anyString())).thenReturn(Single.just(messageType));
        defaultMpfErrorHandler = new TLDefaultMpfErrorHandler();
        ContextLogger logger = mock(ContextLogger.class);
        Mockito.when(context.log()).thenReturn(logger);
        Mockito.when(context.headers()).thenReturn(headers);
        Mockito.when(context.headers().event()).thenReturn(eventHeaders);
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
        var initMsgSrv = "app:init-msg-srv:v1";
        var initMsgType = "app:init-msg-type:v1";
        EnvironmentManagerMpfErrorPayloadV1 payloadV2 = new EnvironmentManagerMpfErrorPayloadV1().withData(new Data()
                .withCurrentRetryCount(3)
                .withInitiatingMessageService(initMsgSrv)
                .withInitiatingMessageType(initMsgType)
                .withInitiatingPayload(Json.encode(genericTLObject)));
        Message message = new Message().withRetrialConfiguration(retrialConfiguration)
                .withMessageError(new MessageError().withIsRetryableError(true));
        message.withPayload(Json.encode(payloadV2)).withMessageProcessingId("id9393");
        when(MessageUtils.createResponseMessage(any(ContextLogger.class), anyString(), anyString(), any(TLObject.class),
                any(HeadersInternalRequestHeaderV2.class), any(MessageType.class), anyString(), anyLong(),
                anyString(), any(Optional.class), anyList(), any(MessageRequestDetail.class))).thenReturn(message);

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
        when(MessageUtils.createResponseMessage(any(ContextLogger.class), anyString(), anyString(), any(TLObject.class),
                any(HeadersInternalRequestHeaderV2.class), any(MessageType.class), anyString(), anyLong(),
                anyString(), any(Optional.class), anyList(), any(MessageRequestDetail.class))).thenReturn(message);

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
        when(MessageUtils.createResponseMessage(any(ContextLogger.class), anyString(), anyString(), any(TLObject.class),
                any(HeadersInternalRequestHeaderV2.class), any(MessageType.class), anyString(), anyLong(),
                anyString(), any(Optional.class), anyList(), any(MessageRequestDetail.class))).thenReturn(message);

        mpfIntermediateMessage = new MPFIntermediateMessageV2(message, contextReqs);

        defaultMpfErrorHandler.processMessage(context, new SingleMessageImpl<>(mpfIntermediateMessage, payloadV2))
                .test()
                .assertError(err -> err instanceof MPFException)
                .assertError(err -> 500 == ((MPFException) err).getErrorCode());
    }
}
