/*
 * Copyright (C) 2022. TraceLink Inc.
 * All rights reserved.
 * www.tracelink.com
 */

package com.tracelink.dnp.sdk.mpf.utils;

import com.google.common.collect.Maps;
import com.tracelink.dnp.api.TLObject;
import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.api.context.messages.MPFMessageClass;
import com.tracelink.dnp.api.context.rx.DnpContextRx;
import com.tracelink.dnp.api.exceptions.MPFRetryableException;
import com.tracelink.dnp.pojos.applicationmanager.fetchmessagetypesresponsev2.MessageType;
import com.tracelink.dnp.pojos.environmentmanager.mpferrorpayloadv1.EnvironmentManagerMpfErrorPayloadV1;
import com.tracelink.dnp.pojos.headers.internalrequestheaderv2.HeadersInternalRequestHeaderV2;
import com.tracelink.dnp.sdk.context.MPFTestBaseHelper;
import com.tracelink.dnp.sdk.context.ModuleContext;
import com.tracelink.dnp.sdk.mpf.message.v2.MPFIntermediateMessageV2;
import com.tracelink.dnp.sdk.mpf.message.v2.Message;
import com.tracelink.dnp.sdk.utils.Utils;
import io.reactivex.Single;
import io.vertx.core.json.Json;
import org.junit.AfterClass;
import org.junit.Before;
import org.junit.BeforeClass;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.junit.runners.BlockJUnit4ClassRunner;
import org.mockito.Mockito;
import org.powermock.api.mockito.PowerMockito;
import org.powermock.core.classloader.annotations.PowerMockIgnore;
import org.powermock.core.classloader.annotations.PrepareForTest;
import org.powermock.modules.junit4.PowerMockRunner;
import org.powermock.modules.junit4.PowerMockRunnerDelegate;

import java.time.Instant;
import java.util.Collections;
import java.util.Map;
import java.util.Optional;

import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyList;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.ArgumentMatchers.anyString;
import static org.powermock.api.mockito.PowerMockito.mock;
import static org.powermock.api.mockito.PowerMockito.when;

/**
 * Test class for message utils.
 * Created on 31MAR2022
 *
 * @author Alex Stucki
 */
@RunWith(PowerMockRunner.class)
@PowerMockRunnerDelegate(BlockJUnit4ClassRunner.class)
@PowerMockIgnore({"javax.management.*", "javax.net.ssl.*", "com.sun.org.apache.xerces.*", "javax.xml.*", "org.xml.*"})
@PrepareForTest({Utils.class, MessageUtils.class})
public class MPFErrorHandlingUtilTest extends MPFTestBaseHelper{

    private ModuleContext moduleContext;
    private ContextLogger contextLogger;
    private DnpContextRx context = Mockito.mock(DnpContextRx.class);
    private Message message;
    private MPFIntermediateMessageV2 intermediateMessageV2;
    private MPFS3Helper mpfs3Helper;
    private MPFS3Client mpfs3Client;

    @BeforeClass
    public static void beforeClass() {
        System.out.println("*************************************************************");
        System.out.printf("**** Begin Test %s%n", MPFErrorHandlingUtilTest.class);
        System.out.println("**** Any warning and errors after this point are expected");
        System.out.println("*************************************************************");
    }

    @AfterClass
    public static void after() {
        System.out.println("*************************************************************");
        System.out.printf("**** End Test %s%n", MPFErrorHandlingUtilTest.class);
        System.out.println("*************************************************************");
    }

    @Before
    public void before() throws Exception {
        init();
        PowerMockito.mockStatic(MessageUtils.class);
        PowerMockito.when(MessageUtils.getMessageType(anyString()))
                .thenReturn(Single.just(new MessageType().withMessageClass(MessageType.MessageClass.DECIDER_REQUEST)
                        .withPayloadSchemaName("environment-manager:MPFErrorPayload:v1")));
        PowerMockito.when(MessageUtils.createResponseMessage(any(ContextLogger.class), anyString(), anyString(),
                any(TLObject.class), any(HeadersInternalRequestHeaderV2.class), any(MessageType.class), anyString(),
                anyLong(), any(Optional.class), anyList())).thenCallRealMethod();
        PowerMockito.when(MessageUtils.createNewMessage(anyList(), any(HeadersInternalRequestHeaderV2.class)))
                .thenCallRealMethod();
        PowerMockito.when(MessageUtils.createMessage(any(ContextLogger.class), anyString(), anyString(),
                any(TLObject.class), any(HeadersInternalRequestHeaderV2.class), any(MessageType.class), anyString(),
                any(Optional.class), anyList()))
                .thenCallRealMethod();
        contextLogger = mock(ContextLogger.class);
        Mockito.when(context.log()).thenReturn(contextLogger);
        PowerMockito.mockStatic(Utils.class);
        when(Utils.createStartUpLogger(anyString(), anyString(), any(ModuleContext.class)))
                .thenReturn(contextLogger);
        when(Utils.createLogger(any(HeadersInternalRequestHeaderV2.class), anyString(), any(ModuleContext.class)))
                .thenReturn(contextLogger);

        moduleContext = mock(ModuleContext.class);
        message = MPFBaseUtil.createMockDeciderMessage(contextLogger);
        intermediateMessageV2 = new MPFIntermediateMessageV2(message, contextReqs);
        initTLBuilderMock(context, intermediateMessageV2);

        mpfs3Helper = mock(MPFS3Helper.class);
        mpfs3Client = mock(MPFS3Client.class);
    }

    @Test
    public void testHandleRequestError() {
        long timeBefore = Instant.now().getEpochSecond();
        Map<String, String> args = Maps.newHashMap();
        args.put("key1", "val1");
        args.put("key2", "val2");
        MPFErrorHandlingUtil.handleRequestError(intermediateMessageV2, true,
                new MPFRetryableException(args, 500), mpfs3Helper, mpfs3Client)
                .test()
                .assertValue(val -> val.size() == 1)
                .assertValue(val -> ((Message) val.get(0)).getMessageType()
                        .equals("environment-manager:mpf-decider-error-message:v1"))
                .assertValue(val -> ((Message) val.get(0)).getMessageService()
                        .equals(intermediateMessageV2.getMessage().getStack().get(0).getMessageService()))
                .assertValue(val -> ((Message) val.get(0)).getCurrentRetryCount() == 1)
                .assertValue(val -> ((Message) val.get(0)).getMessageError().getErrorArgs().get("key1").equals("val1"))
                .assertValue(val -> ((Message) val.get(0)).getMessageError().getErrorArgs().get("key2").equals("val2"))
                .assertValue(val -> ((Message) val.get(0)).getMessageError().getTime() > timeBefore)
                .assertValue(val -> ((Message) val.get(0)).getMessageError().getErrorCode().equals("500"))
                .assertValue(val -> ((Message) val.get(0)).getMessageError().isRetryableError())
                .assertValue(val -> ((Message) val.get(0)).getMessageError().getExceptionClass()
                        .equals("com.tracelink.dnp.api.exceptions.MPFRetryableException"));
    }

    @Test
    public void testHandleRequestNoStackError() {
        intermediateMessageV2.getMessage().setStack(Collections.emptyList());
        MPFErrorHandlingUtil.handleRequestError(intermediateMessageV2, true,
                        new MPFRetryableException(Maps.newHashMap(), 500), mpfs3Helper, mpfs3Client)
                .test()
                .assertFailure(MPFRetryableException.class);
    }

    @Test
    public void testHandleRequestNotARequestError() {
        Message message = new Message();
        message.setMessageClass(MPFMessageClass.DECIDER_RESPONSE);
        intermediateMessageV2.setMessage(message);
        MPFErrorHandlingUtil.handleRequestError(intermediateMessageV2, true,
                        new MPFRetryableException(Maps.newHashMap(), 500), mpfs3Helper, mpfs3Client)
                .test()
                .assertFailure(MPFRetryableException.class);
    }
}
