/*
 * Copyright (C) 2023. TraceLink Inc.
 * All rights reserved.
 * www.tracelink.com
 */

package com.tracelink.dnp.sdk.mpf.message.v2.messagewrapper;

import com.tracelink.dnp.adminutils.mpf.message.Message;
import com.tracelink.dnp.api.TLObject;
import com.tracelink.dnp.api.messages.TLMessageFlowState;
import com.tracelink.dnp.api.messages.v2.payload.MessageError;
import com.tracelink.dnp.api.messages.v2.payload.MessageRetrialConfiguration;
import com.tracelink.dnp.api.messages.v2.payload.PayloadWrapper;
import com.tracelink.dnp.sdk.context.MPFTestBaseHelper;
import com.tracelink.dnp.sdk.models.GenericTLObject;
import com.tracelink.dnp.sdk.models.HelloRequest;
import com.tracelink.dnp.sdk.mpf.utils.MPFBaseUtil;
import io.vertx.core.json.Json;
import org.apache.commons.lang3.NotImplementedException;
import org.junit.AfterClass;
import org.junit.Before;
import org.junit.BeforeClass;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.junit.runners.BlockJUnit4ClassRunner;
import org.powermock.core.classloader.annotations.PowerMockIgnore;
import org.powermock.modules.junit4.PowerMockRunner;
import org.powermock.modules.junit4.PowerMockRunnerDelegate;

import java.time.Instant;
import java.util.Collections;
import java.util.HashMap;
import java.util.Map;

import static com.tracelink.dnp.sdk.mpf.utils.MPFBaseUtil.APP_NAME;
import static com.tracelink.dnp.sdk.mpf.utils.MPFBaseUtil.DECIDER_MESSAGE_SERVICE;
import static com.tracelink.dnp.sdk.mpf.utils.MPFBaseUtil.DECIDER_MESSAGE_TYPE;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertNotNull;
import static org.junit.Assert.assertNull;
import static org.junit.Assert.assertTrue;
import static org.junit.Assert.fail;

/**
 * Test class for the messagewrapper package
 *
 * Create 13APR2023
 *
 * @author Alex STucki
 */
@RunWith(PowerMockRunner.class)
@PowerMockRunnerDelegate(BlockJUnit4ClassRunner.class)
@PowerMockIgnore({"javax.management.*", "javax.net.ssl.*", "javax.xml.*", "com.sun.org.apache.xerces.*", "org.xml.*"})
public class MessageWrapperTest extends MPFTestBaseHelper {


    @BeforeClass
    public static void before() {
        System.out.println("*************************************************************");
        System.out.println("**** Begin Test " + MessageWrapperTest.class);
        System.out.println("**** Any warning and errors after this point are expected");
        System.out.println("*************************************************************");
    }

    @AfterClass
    public static void after() {
        System.out.println("*************************************************************");
        System.out.println("**** End Test " + MessageWrapperTest.class);
        System.out.println("*************************************************************");
    }

    @Before
    public void beforeEach() throws Exception {
        super.init();
    }

    @Test
    public void messageErrorJsTest() {
        String errorCode = "500";
        String errorLocKey = "en";
        String errorMessage = "Error occurred";
        String exceptionClass = "java.io.IOException";
        String argKey = "argKey";
        String arg2Key = "arg2Key";
        String argValue = "argValue";
        String arg2Value = "arg2Value";
        long time = Instant.now().toEpochMilli();

        MessageErrorJs messageErrorJs = new MessageErrorJs();
        assertNotNull(messageErrorJs.getErrorArgs());
        messageErrorJs.setErrorCode(errorCode);
        messageErrorJs.setErrorLocalizationKey(errorLocKey);
        messageErrorJs.setErrorMessage(errorMessage);
        messageErrorJs.setExceptionClass(exceptionClass);
        messageErrorJs.setErrorArgs(Collections.singletonMap(argKey, argValue));
        messageErrorJs.setTime(time);
        messageErrorJs.setRetryableError(false);

        assertEquals(errorCode, messageErrorJs.getErrorCode());
        assertEquals(errorLocKey, messageErrorJs.getErrorLocalizationKey());
        assertEquals(errorMessage, messageErrorJs.getErrorMessage());
        assertEquals(exceptionClass, messageErrorJs.getExceptionClass());
        assertEquals(argValue, messageErrorJs.getErrorArgs().get(argKey));
        assertEquals(time, messageErrorJs.getTime());
        assertFalse(messageErrorJs.isRetryableError());

        Map<String, String> argMap = new HashMap<>();
        argMap.put(argKey, argValue);
        messageErrorJs = new MessageErrorJs()
                .withErrorCode(errorCode)
                .withErrorMessage(errorMessage)
                .withErrorLocalizationKey(errorLocKey)
                .withErrorArgs(argMap)
                .withErrorArg(arg2Key, arg2Value)
                .withExceptionClass(exceptionClass)
                .withIsRetryableError(true);

        assertEquals(errorCode, messageErrorJs.getErrorCode());
        assertEquals(errorLocKey, messageErrorJs.getErrorLocalizationKey());
        assertEquals(errorMessage, messageErrorJs.getErrorMessage());
        assertEquals(exceptionClass, messageErrorJs.getExceptionClass());
        assertEquals(argValue, messageErrorJs.getErrorArgs().get(argKey));
        assertEquals(arg2Value, messageErrorJs.getErrorArgs().get(arg2Key));
        assertTrue(messageErrorJs.isRetryableError());

        MessageError messageError = new MessageError()
                .withErrorCode(errorCode)
                .withErrorMessage(errorMessage)
                .withErrorLocalizationKey(errorLocKey)
                .withExceptionClass(exceptionClass)
                .withErrorArg(argKey, argValue)
                .withIsRetryableError(true);

        messageErrorJs = new MessageErrorJs(messageError);
        assertEquals(errorCode, messageErrorJs.getErrorCode());
        assertEquals(errorLocKey, messageErrorJs.getErrorLocalizationKey());
        assertEquals(errorMessage, messageErrorJs.getErrorMessage());
        assertEquals(exceptionClass, messageErrorJs.getExceptionClass());
        assertEquals(argValue, messageErrorJs.getErrorArgs().get(argKey));
        assertTrue(messageErrorJs.isRetryableError());
    }

    @Test
    public void messageRetrialConfigurationJsTest() {
        int maxRetryCount = 3;
        long parkBackOffInSeconds = 5L;

        MessageRetrialConfigurationJs messageRetrialConfigurationJs = new MessageRetrialConfigurationJs();
        messageRetrialConfigurationJs.setMaxRetryCount(maxRetryCount);
        messageRetrialConfigurationJs.setParkBackOffInSeconds(parkBackOffInSeconds);

        assertEquals(maxRetryCount, messageRetrialConfigurationJs.getMaxRetryCount());
        assertEquals(parkBackOffInSeconds, messageRetrialConfigurationJs.getParkBackOffInSeconds());

        MessageRetrialConfiguration retryConfig = new MessageRetrialConfiguration()
                .withMaxRetryCount(maxRetryCount)
                .withParkBackOffInSeconds(parkBackOffInSeconds);

        messageRetrialConfigurationJs = new MessageRetrialConfigurationJs(retryConfig);

        assertEquals(maxRetryCount, messageRetrialConfigurationJs.getMaxRetryCount());
        assertEquals(parkBackOffInSeconds, messageRetrialConfigurationJs.getParkBackOffInSeconds());

        messageRetrialConfigurationJs = new MessageRetrialConfigurationJs()
                .withMaxRetryCount(maxRetryCount)
                .withParkBackOffInSeconds(parkBackOffInSeconds);

        assertEquals(maxRetryCount, messageRetrialConfigurationJs.getMaxRetryCount());
        assertEquals(parkBackOffInSeconds, messageRetrialConfigurationJs.getParkBackOffInSeconds());
    }

    @Test
    public void payloadWrapperTest() {
        String messageProcessingId = "messageService-9c137ed7-3d08-11ee-ae54-4157a75603b7";
        Message message = MPFBaseUtil.createMockV2Message(null)
                .withMessageProcessingId(messageProcessingId);
        HelloRequest payload = new HelloRequest();
        message.setPayload(Json.encode(payload));
        long mockPresignedUrlFileSize = 1029033;
        long totalMessageSize = Json.encode(message).length() + mockPresignedUrlFileSize;
        // Adjust for length of totalMessageSize field
        totalMessageSize += String.valueOf(totalMessageSize).length() - 1;
        message.setTotalMessageSize(totalMessageSize);
        message.setTotalMessageSize(totalMessageSize);
        long expectedTotalMessagePayloadSize = message.getPayload().length() + mockPresignedUrlFileSize;

        PayloadWrapperImpl<HelloRequest> payloadWrapper = new PayloadWrapperImpl<>(message, payload);

        assertEquals(message.getTotalMessageSize(), payloadWrapper.getTotalMessageSize());
        assertEquals(expectedTotalMessagePayloadSize, payloadWrapper.getTotalMessagePayloadSize());

        assertNotNull(payloadWrapper.getPayload());
        assertEquals(DECIDER_MESSAGE_TYPE, payloadWrapper.getMessageType());
        assertNull(payloadWrapper.getStepName());
        assertEquals(APP_NAME, payloadWrapper.getPublishingAppName());
        assertEquals(0, payloadWrapper.getPublishedTime());
        assertEquals(0, payloadWrapper.getMessageProcessingStartedTime());
        assertEquals(PayloadWrapper.ResponseType.SUCCESS, payloadWrapper.getResponseType());
        assertNull(payloadWrapper.getMessageError());
        assertNull(payloadWrapper.getRetryConfiguration());
        assertEquals("app-name:payload:v1", payloadWrapper.getPayloadSchemaName());
        assertEquals(DECIDER_MESSAGE_SERVICE, payloadWrapper.getMessageService());
        assertNull(payloadWrapper.getOriginatingTLRegion());
        assertNull(payloadWrapper.getDestinationTLRegion());
        assertNotNull(payloadWrapper.getCurrentMessageFlowState());
        assertNull(payloadWrapper.getMessageFlowState());
        assertEquals("mpf-system/9c/dataspace=dataspace/ownerid=ownerId/"+messageProcessingId, payloadWrapper.getMessageS3Key());
        assertFalse(payloadWrapper.isPaused());

        payloadWrapper.updateMessageFlowState(new TLMessageFlowState().withCurrentBaseState("base")
                .withCurrentSubState("sub"));
        assertEquals("base", payloadWrapper.getCurrentMessageFlowState().getLeft());
        assertEquals("sub", payloadWrapper.getCurrentMessageFlowState().getRight());

        String errorCode = "500";
        String errorMessage = "Error occurred";
        MessageError messageError = new MessageError().withErrorMessage(errorMessage).withErrorCode(errorCode);
        payloadWrapper = new PayloadWrapperImpl<>(message, new HelloRequest(),
                PayloadWrapper.ResponseType.ERROR, messageError);
        assertEquals(PayloadWrapper.ResponseType.ERROR, payloadWrapper.getResponseType());
        assertEquals(errorMessage, payloadWrapper.getMessageError().getErrorMessage());
        assertEquals(errorCode, payloadWrapper.getMessageError().getErrorCode());

        try {
            payloadWrapper.getRequestId();
            fail();
        } catch (NotImplementedException e) {
            // no op
        }

        try {
            payloadWrapper.getRequestMessageType();
            fail();
        } catch (NotImplementedException e) {
            // no op
        }
    }

    @Test
    public void payloadWrapperJsTest() {
        Message message = MPFBaseUtil.createMockV2Message(null);
        GenericTLObject payload = new GenericTLObject();
        message.setPayload(Json.encode(payload));
        long mockPresignedUrlFileSize = 4020340;
        long totalMessageSize = Json.encode(message).length() + mockPresignedUrlFileSize;
        // Adjust for length of totalMessageSize field
        totalMessageSize += String.valueOf(totalMessageSize).length() - 1;
        message.setTotalMessageSize(totalMessageSize);

        PayloadWrapperImplJs payloadWrapper = new PayloadWrapperImplJs(message, new GenericTLObject());

        long expectedTotalMessagePayloadSize = message.getPayload().length() + mockPresignedUrlFileSize;
        assertEquals(message.getTotalMessageSize(), payloadWrapper.getTotalMessageSize());
        assertEquals(expectedTotalMessagePayloadSize, payloadWrapper.getTotalMessagePayloadSize());

        assertNotNull(payloadWrapper.getPayload());
        assertEquals(DECIDER_MESSAGE_TYPE, payloadWrapper.getMessageType());
        assertNull(payloadWrapper.getStepName());
        assertEquals(APP_NAME, payloadWrapper.getPublishingAppName());
        assertEquals(0, payloadWrapper.getPublishedTime());
        assertEquals(0, payloadWrapper.getMessageProcessingStartedTime());
        assertEquals(PayloadWrapper.ResponseType.SUCCESS.toString(), payloadWrapper.getResponseType());
        assertNotNull(payloadWrapper.getMessageError());
        assertEquals("app-name:payload:v1", payloadWrapper.getPayloadSchemaName());
        assertEquals(DECIDER_MESSAGE_SERVICE, payloadWrapper.getMessageService());
        assertNull(payloadWrapper.getOriginatingTLRegion());
        assertNull(payloadWrapper.getDestinationTLRegion());
        assertNotNull(payloadWrapper.getCurrentMessageFlowState());
        assertFalse(payloadWrapper.isPaused());
        assertNotNull(payloadWrapper.getRetryConfiguration());

        try {
            payloadWrapper.getRequestId();
            fail();
        } catch (NotImplementedException e) {
            // no op
        }

        try {
            payloadWrapper.getRequestMessageType();
            fail();
        } catch (NotImplementedException e) {
            // no op
        }
    }
}

