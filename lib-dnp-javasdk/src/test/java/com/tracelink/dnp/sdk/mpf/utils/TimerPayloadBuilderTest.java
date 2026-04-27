/*
 * Copyright (C) 2025. TraceLink Inc.
 * All rights reserved.
 * www.tracelink.com
 */

package com.tracelink.dnp.sdk.mpf.utils;

import com.tracelink.dnp.adminutils.mpf.TimerJsonData;
import com.tracelink.dnp.api.messages.v2.payload.MessageError;
import com.tracelink.dnp.api.messages.v2.response.TLTimerMessageV2;
import com.tracelink.dnp.pojos.messageservicemanager.timermessagepayloadv4.MessageServiceManagerTimerMessagePayloadV4;
import com.tracelink.dnp.pojos.messageservicemanager.timermessagepayloadv5.MessageServiceManagerTimerMessagePayloadV5;
import com.tracelink.dnp.sdk.config.MPFConfigRetriever;
import com.tracelink.dnp.utils.parser.Json;
import org.junit.Before;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.junit.runners.BlockJUnit4ClassRunner;
import org.powermock.core.classloader.annotations.PowerMockIgnore;
import org.powermock.core.classloader.annotations.PrepareForTest;
import org.powermock.modules.junit4.PowerMockRunner;
import org.powermock.modules.junit4.PowerMockRunnerDelegate;

import static com.tracelink.dnp.sdk.mpf.utils.MPFBaseUtil.EXPECTED_ERROR_MESSAGE;
import static com.tracelink.dnp.sdk.mpf.utils.MPFBaseUtil.PARENT_PARTITION_GROUP_NAME;
import static com.tracelink.dnp.sdk.mpf.utils.MPFBaseUtil.PARENT_PARTITION_KEY;
import static com.tracelink.dnp.sdk.mpf.utils.MPFBaseUtil.PARTITION_GROUP_NAME;
import static com.tracelink.dnp.sdk.mpf.utils.MPFBaseUtil.PARTITION_KEY;
import static com.tracelink.dnp.sdk.mpf.utils.MPFBaseUtil.createMockPartitionGroupConfiguration;
import static junit.framework.TestCase.assertEquals;
import static junit.framework.TestCase.assertFalse;
import static junit.framework.TestCase.assertNull;
import static junit.framework.TestCase.assertTrue;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;
import static org.powermock.api.mockito.PowerMockito.mockStatic;

/**
 * Test class for TimerPayloadBuilder
 */
@RunWith(PowerMockRunner.class)
@PowerMockRunnerDelegate(BlockJUnit4ClassRunner.class)
@PrepareForTest({MPFConfigRetriever.class})
@PowerMockIgnore({"javax.management.*", "javax.net.ssl.*", "com.sun.org.apache.xerces.*", "javax.xml.*", "org.xml.*"})
public class TimerPayloadBuilderTest {

    public static final String MOCK_AUTH_TOKEN = "exampleAuthToken";
    public static final String MOCK_LP = "ABC123";
    public static final String MOCK_LOC_CODE = "en_US";
    public static final String MOCK_PNW_ID = "process123";
    public static final String MOCK_BUSINESS_OBJECT = "businessObject123";
    public static final String MOCK_C_O = "ownerContext";
    public static final String MOCK_OWNER_ID = "owner123";
    public static final String MOCK_STACK = "mainStack";
    public static final String MOCK_HEADER_STACK = "headerStack";
    public static final String MOCK_REGION = "us-west";
    public static final Integer MOCK_MAX_RETRY = 3;
    public static final Integer MOCK_CURRENT_RETRY = 0;
    public static final Long MOCK_PARK_AND_BACK_OFF = 60L;
    public static final String MOCK_MSG_KEY = "msg123";
    public static final String MOCK_TRANSACTION_ID = "transaction123";
    public static final String MOCK_PARENT_PROCESSING_ID = "parent123";
    public static final String MOCK_SERVICE_ID = "service123";
    public static final String MOCK_TIMER_NAME = "testTimerName";
    public static final String MOCK_MESSAGE_TYPE = "messageType";
    public static final int MS_UNTIL_EXECUTE = 60000;
    public static final String MOCK_MESSAGE_SERVICE = "messageService";
    private static final Long MOCK_PROCESSING_STARTED_TIME = 1764786873041L;

    MPFConfigRetriever mpfConfigRetriever;
    @Before
    public void before() {
        mpfConfigRetriever = mock(MPFConfigRetriever.class);
        mockStatic(MPFConfigRetriever.class);
        when(MPFConfigRetriever.getInstance()).thenReturn(mpfConfigRetriever);
    }

    @Test
    public void testBuildPayload() {
        when(mpfConfigRetriever.useServiceIdInTimers()).thenReturn(true);
        long timeNow = System.currentTimeMillis();
        buildTimerPayloadBuilder().buildTimerPayload()
                .flatMap(val -> {
                    MessageServiceManagerTimerMessagePayloadV5 timerPayload = (MessageServiceManagerTimerMessagePayloadV5) val;
                    assertEquals(MOCK_MESSAGE_TYPE, timerPayload.getData().getMessageType());
                    assertTrue(timeNow + MS_UNTIL_EXECUTE <= timerPayload.getData().getRunAtTime());
                    assertFalse(timerPayload.getData().getIsRecurring());
                    assertEquals(MOCK_STACK, timerPayload.getData().getStack());
                    return Json.decodeValue(timerPayload.getData().getJsonBlob(), TimerJsonData.class).toSingle();
                })
                .doOnSuccess(jsonBlob -> {
                    assertEquals(MOCK_AUTH_TOKEN, jsonBlob.getAuthZToken());
                    assertEquals(MOCK_LP, jsonBlob.getLicensePlate());
                    assertEquals(MOCK_LOC_CODE, jsonBlob.getLocalizationCode());
                    assertEquals(MOCK_PNW_ID, jsonBlob.getProcessNetworkIdentifier());
                    assertEquals(MOCK_BUSINESS_OBJECT, jsonBlob.getBusinessObject());
                    assertEquals(MOCK_C_O, jsonBlob.getContextualOwner());
                    assertEquals(MOCK_OWNER_ID, jsonBlob.getOwnerIdentifier());
                    assertEquals(MOCK_HEADER_STACK, jsonBlob.getHeaderStack());
                    assertEquals(MOCK_REGION, jsonBlob.getDestinationRegion());
                    assertEquals(MOCK_MAX_RETRY, jsonBlob.getMaxRetryCount());
                    assertEquals(MOCK_CURRENT_RETRY, jsonBlob.getCurrentRetryCount());
                    assertEquals(MOCK_PARK_AND_BACK_OFF, jsonBlob.getParkBackOffInSeconds());
                    assertEquals(PARTITION_GROUP_NAME, jsonBlob.getPartitionGroupConfiguration().getPartitionGroupName());
                    assertEquals(PARTITION_KEY, jsonBlob.getPartitionGroupConfiguration().getPartitionKey());
                    assertEquals(PARENT_PARTITION_GROUP_NAME, jsonBlob.getPartitionGroupConfiguration().getResponsePartitionGroupName());
                    assertEquals(PARENT_PARTITION_KEY, jsonBlob.getPartitionGroupConfiguration().getResponsePartitionKey());
                    assertEquals(MOCK_MSG_KEY, jsonBlob.getMessageKey());
                    assertEquals(MOCK_TRANSACTION_ID, jsonBlob.getTransactionObjectId());
                    assertEquals(MOCK_PARENT_PROCESSING_ID, jsonBlob.getParentProcessingID());
                    assertEquals(MOCK_SERVICE_ID, jsonBlob.getServiceId());
                    assertEquals(MOCK_MESSAGE_SERVICE, jsonBlob.getMessageService());
                    assertEquals(EXPECTED_ERROR_MESSAGE, jsonBlob.getMessageError().getErrorMessage());
                    assertTrue(jsonBlob.getMessageError().isRetryableError());
                    assertEquals(MOCK_PROCESSING_STARTED_TIME, jsonBlob.getMessageProcessingStartedTime());
                })
                .test().assertNoErrors();
    }

    @Test
    public void testBuildPayloadLegacy() {
        when(mpfConfigRetriever.useServiceIdInTimers()).thenReturn(false);
        long timeNow = System.currentTimeMillis();
        buildTimerPayloadBuilder().buildTimerPayload()
                .doOnSuccess(val -> {
                    MessageServiceManagerTimerMessagePayloadV4 timerPayload = (MessageServiceManagerTimerMessagePayloadV4) val;
                    assertEquals(MOCK_MESSAGE_TYPE, timerPayload.getData().getMessageType());
                    assertTrue(timeNow + MS_UNTIL_EXECUTE <= timerPayload.getData().getRunAtTime());
                    assertFalse(timerPayload.getData().getIsRecurring());
                    assertEquals(MOCK_STACK, timerPayload.getData().getStack());
                    assertEquals(MOCK_AUTH_TOKEN, timerPayload.getData().getAuthZToken());
                    assertEquals(MOCK_LP, timerPayload.getData().getLicensePlate());
                    assertEquals(MOCK_LOC_CODE, timerPayload.getData().getLocalizationCode());
                    assertEquals(MOCK_PNW_ID, timerPayload.getData().getProcessNetworkIdentifier());
                    assertEquals(MOCK_C_O, timerPayload.getData().getContextualOwner());
                    assertEquals(MOCK_OWNER_ID, timerPayload.getData().getOwnerIdentifier());
                    assertEquals(MOCK_HEADER_STACK, timerPayload.getData().getHeaderStack());
                    assertEquals(MOCK_REGION, timerPayload.getData().getRegion());
                    assertEquals(MOCK_MAX_RETRY, timerPayload.getData().getMaxRetryCount());
                    assertEquals(MOCK_CURRENT_RETRY, timerPayload.getData().getCurrentRetryCount());
                    assertEquals(MOCK_PARK_AND_BACK_OFF, timerPayload.getData().getParkBackOffInSeconds());
                    assertEquals(PARTITION_GROUP_NAME, timerPayload.getData().getPartitionGroupName());
                    assertEquals(MOCK_MSG_KEY, timerPayload.getData().getMessageKey());
                    assertEquals(MOCK_TRANSACTION_ID, timerPayload.getData().getTransactionObjectS3FilePath());
                    assertEquals(MOCK_PARENT_PROCESSING_ID, timerPayload.getData().getAdditionalProperties().get("parentProcessingId"));
                    assertEquals(MOCK_MESSAGE_SERVICE, timerPayload.getData().getMessageService());
                    assertEquals(MOCK_PROCESSING_STARTED_TIME, timerPayload.getData().getMessageProcessingStartedTime());
                    assertNull(timerPayload.getData().getAdditionalProperties().get("serviceId"));
                    assertNull(timerPayload.getData().getAdditionalProperties().get("messageError"));
                })
                .test().assertNoErrors();
    }

    private TimerPayloadBuilder buildTimerPayloadBuilder() {
        return new TimerPayloadBuilder()
                .withAuthZToken(MOCK_AUTH_TOKEN)
                .withLicensePlate(MOCK_LP)
                .withLocalizationCode(MOCK_LOC_CODE)
                .withProcessNetworkIdentifier(MOCK_PNW_ID)
                .withBusinessObject(MOCK_BUSINESS_OBJECT)
                .withContextualOwner(MOCK_C_O)
                .withOwnerIdentifier(MOCK_OWNER_ID)
                .withStack(MOCK_STACK)
                .withHeaderStack(MOCK_HEADER_STACK)
                .withDestinationRegion(MOCK_REGION)
                .withMaxRetryCount(MOCK_MAX_RETRY)
                .withCurrentRetryCount(MOCK_CURRENT_RETRY)
                .withParkBackOffInSeconds(MOCK_PARK_AND_BACK_OFF)
                .withPartitionGroupConfiguration(createMockPartitionGroupConfiguration())
                .withMessageKey(MOCK_MSG_KEY)
                .withTransactionObjectId(MOCK_TRANSACTION_ID)
                .withParentProcessingID(MOCK_PARENT_PROCESSING_ID)
                .withServiceId(MOCK_SERVICE_ID)
                .withMessageError(new MessageError()
                        .withErrorMessage(EXPECTED_ERROR_MESSAGE)
                        .withIsRetryableError(true))
                .withMessageProcessingStartedTime(MOCK_PROCESSING_STARTED_TIME)
                .withTimerMessage(new TLTimerMessageV2().withTimerName(MOCK_TIMER_NAME)
                        .withMessageType(MOCK_MESSAGE_TYPE)
                        .withMessageService(MOCK_MESSAGE_SERVICE)
                        .withMsUntilExecute(MS_UNTIL_EXECUTE)
                        .withPayload(new MPFBaseUtil.MessagePayload()));
    }
}
