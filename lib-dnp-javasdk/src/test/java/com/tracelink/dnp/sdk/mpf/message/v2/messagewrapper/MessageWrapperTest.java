/*
 * Copyright (C) 2024. TraceLink Inc.
 * All rights reserved.
 * www.tracelink.com
 */

package com.tracelink.dnp.sdk.mpf.message.v2.messagewrapper;

import com.tracelink.dnp.adminutils.mpf.message.Message;
import com.tracelink.dnp.adminutils.mpf.message.MessageStackEntry;
import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.api.messages.v2.payload.MessageError;
import com.tracelink.dnp.api.messages.v2.payload.PartitionGroupConfiguration;
import com.tracelink.dnp.api.messages.v2.payload.PayloadWrapper;
import com.tracelink.dnp.polyglot.Language;
import com.tracelink.dnp.polyglot.PolyglotInterop;
import com.tracelink.dnp.sdk.context.MPFTestBaseHelper;
import com.tracelink.dnp.sdk.models.GenericTLObject;
import com.tracelink.dnp.sdk.models.HelloRequest;
import com.tracelink.dnp.sdk.mpf.utils.MPFBaseUtil;
import com.tracelink.dnp.testutils.UnitTestUtils;
import com.tracelink.dnp.utils.parser.Json;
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
import java.util.List;
import java.util.Map;

import static com.tracelink.dnp.sdk.mpf.utils.MPFBaseUtil.APP_NAME;
import static com.tracelink.dnp.sdk.mpf.utils.MPFBaseUtil.DECIDER_MESSAGE_SERVICE;
import static com.tracelink.dnp.sdk.mpf.utils.MPFBaseUtil.DECIDER_MESSAGE_TYPE;
import static com.tracelink.dnp.sdk.mpf.utils.MPFBaseUtil.PARENT_PARTITION_GROUP_NAME;
import static com.tracelink.dnp.sdk.mpf.utils.MPFBaseUtil.PARENT_PARTITION_KEY;
import static com.tracelink.dnp.sdk.mpf.utils.MPFBaseUtil.PARTITION_GROUP_NAME;
import static com.tracelink.dnp.sdk.mpf.utils.MPFBaseUtil.TOPIC;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertNotNull;
import static org.junit.Assert.assertNull;
import static org.junit.Assert.assertTrue;
import static org.junit.Assert.fail;
import static org.mockito.Mockito.spy;

/**
 * Test class for the messagewrapper package
 * Create 13APR2023
 *
 * @author Alex STucki
 */
@RunWith(PowerMockRunner.class)
@PowerMockRunnerDelegate(BlockJUnit4ClassRunner.class)
@PowerMockIgnore({"javax.management.*", "javax.net.ssl.*", "javax.xml.*", "com.sun.org.apache.xerces.*", "org.xml.*"})
public class MessageWrapperTest extends MPFTestBaseHelper {

    ContextLogger logger;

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
        logger = spy(UnitTestUtils.createUnitTestLogger(getClass()));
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
    public void partitionGroupConfigurationJsTest() {
        String pgName = PARTITION_GROUP_NAME;
        String pgKey = "key";
        boolean failOnInvalid = true;
        PartitionGroupConfigurationJs pgConfigJs = new PartitionGroupConfigurationJs()
                .withPartitionGroupName(pgName)
                .withPartitionKey(pgKey)
                .withFailOnInvalidPartitionGroup(failOnInvalid)
                .withResponsePartitionGroupName(PARENT_PARTITION_GROUP_NAME)
                .withResponsePartitionKey(PARENT_PARTITION_KEY);

        assertEquals(pgName, pgConfigJs.getPartitionGroupName());
        assertEquals(pgKey, pgConfigJs.getPartitionKey());
        assertEquals(failOnInvalid, pgConfigJs.isFailOnInvalidPartitionGroup());
        assertEquals(PARENT_PARTITION_GROUP_NAME, pgConfigJs.getResponsePartitionGroupName());
        assertEquals(PARENT_PARTITION_KEY, pgConfigJs.getResponsePartitionKey());

        pgConfigJs = new PartitionGroupConfigurationJs();
        pgConfigJs.setPartitionGroupName(pgName);
        pgConfigJs.setPartitionKey(pgKey);
        pgConfigJs.setFailOnInvalidPartitionGroup(failOnInvalid);
        pgConfigJs.setResponsePartitionGroupName(PARENT_PARTITION_GROUP_NAME);
        pgConfigJs.setResponsePartitionKey(PARENT_PARTITION_KEY);

        assertEquals(pgName, pgConfigJs.getPartitionGroupName());
        assertEquals(pgKey, pgConfigJs.getPartitionKey());
        assertEquals(failOnInvalid, pgConfigJs.isFailOnInvalidPartitionGroup());
        assertEquals(PARENT_PARTITION_GROUP_NAME, pgConfigJs.getResponsePartitionGroupName());
        assertEquals(PARENT_PARTITION_KEY, pgConfigJs.getResponsePartitionKey());

        PartitionGroupConfiguration pgConfig = new PartitionGroupConfiguration()
                .withPartitionGroupName(pgName)
                .withPartitionKey(pgKey)
                .withFailOnInvalidPartitionGroup(failOnInvalid)
                .withResponsePartitionGroupName(PARENT_PARTITION_GROUP_NAME)
                .withResponsePartitionKey(PARENT_PARTITION_KEY);
        pgConfigJs = new PartitionGroupConfigurationJs(pgConfig);

        assertEquals(pgName, pgConfigJs.getPartitionGroupName());
        assertEquals(pgKey, pgConfigJs.getPartitionKey());
        assertEquals(failOnInvalid, pgConfigJs.isFailOnInvalidPartitionGroup());
        assertEquals(PARENT_PARTITION_GROUP_NAME, pgConfigJs.getResponsePartitionGroupName());
        assertEquals(PARENT_PARTITION_KEY, pgConfigJs.getResponsePartitionKey());
    }

    @Test
    public void payloadWrapperTest() {
        String messageProcessingId = "messageService-9c137ed7-3d08-11ee-ae54-4157a75603b7";
        Message message = MPFBaseUtil.createMockV2Message(logger)
                .withMessageProcessingId(messageProcessingId);
        HelloRequest payload = new HelloRequest();
        message.setPayload(Json.encode(payload).orElse(""));
        PartitionGroupConfiguration pgConfig = new PartitionGroupConfiguration()
                .withPartitionGroupName(PARTITION_GROUP_NAME)
                .withPartitionKey("pgKey")
                .withFailOnInvalidPartitionGroup(true)
                .withResponsePartitionGroupName(PARENT_PARTITION_GROUP_NAME)
                .withResponsePartitionKey(PARENT_PARTITION_KEY);
        message.setPartitionGroupConfiguration(pgConfig);
        message.setStack(Collections.emptyList());
        long mockPresignedUrlFileSize = 1029033;
        long totalMessageSize = Json.encode(message).orElse("").length() + mockPresignedUrlFileSize;
        // Adjust for length of totalMessageSize field
        totalMessageSize += String.valueOf(totalMessageSize).length() - 1;
        message.setTotalMessageSize(totalMessageSize);
        message.setTotalMessageSize(totalMessageSize);
        long expectedTotalMessagePayloadSize = message.getPayload().length() + mockPresignedUrlFileSize;

        PayloadWrapperImpl<HelloRequest> payloadWrapper = new PayloadWrapperImpl<>(message, payload);

        payloadWrapper.getPartitionGroupConfiguration().setResponsePartitionGroupName("otherGroup");
        payloadWrapper.getPartitionGroupConfiguration().setPartitionGroupName("otherGroup");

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
        assertNull(payloadWrapper.getTransactionObjectId());
        assertFalse(payloadWrapper.isPaused());
        assertEquals(2, payloadWrapper.getConsumedFromPartition());
        assertEquals(TOPIC, payloadWrapper.getConsumedFromTopic());
        assertEquals(PARTITION_GROUP_NAME, payloadWrapper.getPublishedToPartitionGroup());
        assertEquals(PARTITION_GROUP_NAME, payloadWrapper.getPartitionGroupConfiguration().getPartitionGroupName());
        assertEquals("pgKey", payloadWrapper.getPartitionGroupConfiguration().getPartitionKey());
        assertEquals(PARENT_PARTITION_GROUP_NAME, payloadWrapper.getPartitionGroupConfiguration().getResponsePartitionGroupName());
        assertEquals(PARENT_PARTITION_KEY, payloadWrapper.getPartitionGroupConfiguration().getResponsePartitionKey());
        assertTrue(payloadWrapper.getPartitionGroupConfiguration().getFailOnInvalidPartitionGroup());

        assertFalse(payloadWrapper.hasCaller());
        assertEquals(APP_NAME, payloadWrapper.getCallingApplicationName());

        payloadWrapper.setTransactionObjectId("some ID");
        assertEquals("some ID", payloadWrapper.getTransactionObjectId());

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
    public void payloadWrapperRequestWithCallerTest() {
        Message message = MPFBaseUtil.createMockV2Message(logger);
        HelloRequest payload = new HelloRequest();
        message.setPayload(Json.encode(payload).orElse(""));
        message.setStack(List.of(new MessageStackEntry()));
        PayloadWrapper<HelloRequest> payloadWrapper = new PayloadWrapperImpl<>(message, payload);
        assertTrue(payloadWrapper.hasCaller());
    }

    @Test
    public void payloadWrapperResponseWithCallerTest() {
        Message message = MPFBaseUtil.createMockDeciderResponseMessage(logger);
        HelloRequest payload = new HelloRequest();
        message.setPayload(Json.encode(payload).orElse(""));
        message.setStack(List.of(new MessageStackEntry(), new MessageStackEntry()));
        PayloadWrapper<HelloRequest> payloadWrapper = new PayloadWrapperImpl<>(message, payload);
        assertTrue(payloadWrapper.hasCaller());
    }

    @Test
    public void payloadWrapperResponseNoCallerTest() {
        Message message = MPFBaseUtil.createMockDeciderResponseMessage(logger);
        HelloRequest payload = new HelloRequest();
        message.setPayload(Json.encode(payload).orElse(""));
        message.setStack(List.of(new MessageStackEntry()));
        PayloadWrapper<HelloRequest> payloadWrapper = new PayloadWrapperImpl<>(message, payload);
        assertFalse(payloadWrapper.hasCaller());
    }

    @Test
    public void payloadWrapperFallsBackWhenPayloadCannotBeSerializedTest() {
        Message message = MPFBaseUtil.createMockV2Message(logger);
        GenericTLObject payload = new GenericTLObject().with("safeKey", "safeValue");
        message.setPayload(Json.encode(payload).orElse(""));
        message.setStack(Collections.emptyList());
        long mockPresignedUrlFileSize = 12345L;
        long totalMessageSize = Json.encode(message).orElse("").length() + mockPresignedUrlFileSize;
        totalMessageSize += String.valueOf(totalMessageSize).length() - 1;
        message.setTotalMessageSize(totalMessageSize);

        payload.with("badKey", new NonSerializableValue());

        ContextLogger mockLogger = org.mockito.Mockito.mock(ContextLogger.class);
        PayloadWrapperImpl<GenericTLObject> payloadWrapper = new PayloadWrapperImpl<>(message, payload, mockLogger);

        long expectedTotalMessagePayloadSize = message.getPayload().length() + mockPresignedUrlFileSize;
        assertEquals(totalMessageSize, payloadWrapper.getTotalMessageSize());
        assertEquals(expectedTotalMessagePayloadSize, payloadWrapper.getTotalMessagePayloadSize());
        org.mockito.Mockito.verify(mockLogger).warn(
                org.mockito.Mockito.anyString(), org.mockito.Mockito.any(Throwable.class));
    }

    @Test
    public void payloadWrapperJsFallsBackWhenPayloadCannotBeSerializedTest() {
        PolyglotInterop interop = PolyglotInterop.builder()
                .withLanguage(Language.JavaScript)
                .withLogger(UnitTestUtils.createUnitTestLogger(getClass()))
                .build();
        Message message = MPFBaseUtil.createMockV2Message(logger);
        GenericTLObject payload = new GenericTLObject().with("safeKey", "safeValue");
        message.setPayload(Json.encode(payload).orElse(""));
        message.setStack(Collections.emptyList());
        long mockPresignedUrlFileSize = 45678L;
        long totalMessageSize = Json.encode(message).orElse("").length() + mockPresignedUrlFileSize;
        totalMessageSize += String.valueOf(totalMessageSize).length() - 1;
        message.setTotalMessageSize(totalMessageSize);

        payload.with("badKey", new NonSerializableValue());

        ContextLogger mockLogger = org.mockito.Mockito.mock(ContextLogger.class);
        PayloadWrapperImplJs payloadWrapper = new PayloadWrapperImplJs(message, payload, interop, mockLogger);

        long expectedTotalMessagePayloadSize = message.getPayload().length() + mockPresignedUrlFileSize;
        assertEquals(totalMessageSize, payloadWrapper.getTotalMessageSize());
        assertEquals(expectedTotalMessagePayloadSize, payloadWrapper.getTotalMessagePayloadSize());
        org.mockito.Mockito.verify(mockLogger).warn(
                org.mockito.Mockito.anyString(), org.mockito.Mockito.any(Throwable.class));
    }

    @Test
    public void payloadWrapperJsTest() {
        PolyglotInterop interop = PolyglotInterop.builder()
                .withLanguage(Language.JavaScript)
                .withLogger(UnitTestUtils.createUnitTestLogger(getClass()))
                .build();
        Message message = MPFBaseUtil.createMockV2Message(logger);
        GenericTLObject payload = new GenericTLObject();
        message.setPayload(Json.encode(payload).orElse(""));
        PartitionGroupConfiguration pgConfig = new PartitionGroupConfiguration()
                .withPartitionGroupName(PARTITION_GROUP_NAME)
                .withPartitionKey("pgKey")
                .withFailOnInvalidPartitionGroup(true)
                .withResponsePartitionGroupName(PARENT_PARTITION_GROUP_NAME)
                .withResponsePartitionKey(PARENT_PARTITION_KEY);
        message.setPartitionGroupConfiguration(pgConfig);
        message.setStack(List.of());
        long mockPresignedUrlFileSize = 4020344;
        long totalMessageSize = Json.encode(message).orElse("").length() + mockPresignedUrlFileSize;
        // Adjust for length of totalMessageSize field
        totalMessageSize += String.valueOf(totalMessageSize).length() - 1;
        message.setTotalMessageSize(totalMessageSize);

        PayloadWrapperImplJs payloadWrapper = new PayloadWrapperImplJs(message, new GenericTLObject(), interop);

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
        assertNull(payloadWrapper.getTransactionObjectId());
        assertFalse(payloadWrapper.isPaused());
        assertNotNull(payloadWrapper.getRetryConfiguration());
        assertFalse(payloadWrapper.hasCaller());
        assertEquals(APP_NAME, payloadWrapper.getCallingApplicationName());
        assertEquals(2, payloadWrapper.getConsumedFromPartition());
        assertEquals(TOPIC, payloadWrapper.getConsumedFromTopic());
        assertEquals(PARTITION_GROUP_NAME, payloadWrapper.getPublishedToPartitionGroup());
        assertNotNull(payloadWrapper.getPartitionGroupConfiguration());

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

    private static class NonSerializableValue {
    }
}
