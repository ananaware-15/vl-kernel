/*
 * Copyright (C) 2025. TraceLink Inc.
 * All rights reserved.
 * www.tracelink.com
 */

package com.tracelink.dnp.sdk.mpf.utils;

import com.tracelink.dnp.adminutils.mpf.TimerJsonData;
import com.tracelink.dnp.adminutils.mpf.message.MPFMessageState;
import com.tracelink.dnp.adminutils.mpf.message.Message;
import com.tracelink.dnp.adminutils.mpf.message.MessageStackEntry;
import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.api.context.messages.MPFMessageClass;
import com.tracelink.dnp.api.context.transport.rx.EventClientRx;
import com.tracelink.dnp.api.context.translate.TranslateClient;
import com.tracelink.dnp.api.exceptions.MPFBadRequestException;
import com.tracelink.dnp.api.messages.TLMessageFlowState;
import com.tracelink.dnp.api.messages.v2.payload.MessageError;
import com.tracelink.dnp.api.messages.v2.payload.MessageOptions;
import com.tracelink.dnp.api.messages.v2.payload.MessageRetrialConfiguration;
import com.tracelink.dnp.api.messages.v2.payload.PartitionGroupConfiguration;
import com.tracelink.dnp.api.messages.v2.response.TLTimerMessageV2;
import com.tracelink.dnp.pojos.headers.HeaderContextV2;
import com.tracelink.dnp.pojos.headers.internalrequestheaderv2.HeadersInternalRequestHeaderV2;
import com.tracelink.dnp.pojos.messageservicemanager.timermessagepayloadv4.MessageServiceManagerTimerMessagePayloadV4;
import com.tracelink.dnp.pojos.messageservicemanager.timermessagepayloadv5.MessageServiceManagerTimerMessagePayloadV5;
import com.tracelink.dnp.sdk.context.MPFTestBaseHelper;
import com.tracelink.dnp.sdk.context.ModuleContext;
import com.tracelink.dnp.sdk.models.HelloRequest;
import com.tracelink.dnp.sdk.mpf.message.v2.MPFIntermediateMessageV2;
import com.tracelink.dnp.sdk.utils.EnvironmentUtils;
import com.tracelink.dnp.sdk.utils.Utils;
import com.tracelink.dnp.testutils.UnitTestUtils;
import com.tracelink.dnp.utils.parser.Json;
import com.tracelink.dnp.utils.parser.JsonObject;
import io.reactivex.Single;
import io.reactivex.observers.TestObserver;
import org.apache.commons.lang3.StringUtils;
import org.junit.AfterClass;
import org.junit.Before;
import org.junit.BeforeClass;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.junit.runners.BlockJUnit4ClassRunner;
import org.powermock.api.mockito.PowerMockito;
import org.powermock.core.classloader.annotations.PowerMockIgnore;
import org.powermock.core.classloader.annotations.PrepareForTest;
import org.powermock.modules.junit4.PowerMockRunner;
import org.powermock.modules.junit4.PowerMockRunnerDelegate;

import java.util.Collections;
import java.util.HashSet;
import java.util.List;
import java.util.Set;
import java.util.concurrent.TimeUnit;

import static com.tracelink.dnp.adminutils.mpf.MPFConstants.MPF_DECIDER_ERROR_MESSAGE_TYPE;
import static com.tracelink.dnp.sdk.mpf.utils.MPFBaseUtil.DECIDER_MESSAGE_SERVICE;
import static com.tracelink.dnp.sdk.mpf.utils.MPFBaseUtil.DECIDER_MESSAGE_TYPE;
import static com.tracelink.dnp.sdk.mpf.utils.MPFBaseUtil.EVENT_ID;
import static com.tracelink.dnp.sdk.mpf.utils.MPFBaseUtil.EXPECTED_ERROR_MESSAGE;
import static com.tracelink.dnp.sdk.mpf.utils.MPFBaseUtil.FACT_MESSAGE_TYPE;
import static com.tracelink.dnp.sdk.mpf.utils.MPFBaseUtil.PARENT_PROCESSING_ID;
import static com.tracelink.dnp.sdk.mpf.utils.MPFBaseUtil.PARTITION_GROUP_NAME;
import static com.tracelink.dnp.sdk.mpf.utils.MPFBaseUtil.SERVICE_ID;
import static com.tracelink.dnp.sdk.mpf.utils.MPFBaseUtil.createMockPartitionGroupConfiguration;
import static com.tracelink.dnp.sdk.mpf.utils.MPFBaseUtil.getTransactionObjectId;
import static com.tracelink.dnp.sdk.mpf.utils.MPFBaseUtil.updateIntermediateMessageHeadersForDecoupled;
import static com.tracelink.dnp.sdk.utils.GlobalConstants.ERROR_RETRY_PARTITION_GROUP;
import static com.tracelink.dnp.sdk.utils.GlobalConstants.TIMER_MESSAGE_TYPE_V5;
import static com.tracelink.dnp.sdk.utils.GlobalConstants.TIMER_MESSAGE_TYPE_V6;
import static junit.framework.TestCase.assertTrue;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertNotEquals;
import static org.junit.Assert.assertNotNull;
import static org.junit.Assert.assertNull;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyString;
import static org.powermock.api.mockito.PowerMockito.mock;
import static org.powermock.api.mockito.PowerMockito.when;

/**
 * Test class for message timer utils.
 * Created on 13APR2023
 *
 * @author Alex Stucki
 */
@RunWith(PowerMockRunner.class)
@PowerMockRunnerDelegate(BlockJUnit4ClassRunner.class)
@PowerMockIgnore({"javax.management.*", "javax.net.ssl.*", "com.sun.org.apache.xerces.*", "javax.xml.*", "org.xml.*"})
@PrepareForTest({Utils.class})
public class MessageTimerUtilsTest extends MPFTestBaseHelper{

    private ContextLogger contextLogger;
    private MPFIntermediateMessageV2 mpfIntermediateMessage;

    @BeforeClass
    public static void beforeClass() {
        System.out.println("*************************************************************");
        System.out.printf("**** Begin Test %s%n", MessageTimerUtilsTest.class);
        System.out.println("**** Any warning and errors after this point are expected");
        System.out.println("*************************************************************");
    }

    @AfterClass
    public static void after() {
        System.out.println("*************************************************************");
        System.out.printf("**** End Test %s%n", MessageTimerUtilsTest.class);
        System.out.println("*************************************************************");
    }

    @Before
    public void before() throws Exception {
        init();
        contextLogger = UnitTestUtils.createUnitTestLogger(getClass());
        PowerMockito.mockStatic(Utils.class);
        when(Utils.createStartUpLogger(anyString(), anyString(), any(ModuleContext.class)))
                .thenReturn(contextLogger);
        when(Utils.createLogger(any(HeadersInternalRequestHeaderV2.class), anyString(), any(ModuleContext.class)))
                .thenReturn(contextLogger);

        ModuleContext moduleContext = mock(ModuleContext.class);
        when(moduleContext.getModuleClassLoader()).thenReturn(getClass().getClassLoader());
        mpfIntermediateMessage = new MPFIntermediateMessageV2(MPFBaseUtil.createMockTimerMessage(contextLogger,
                new HelloRequest()))
                .withUpdatedHeader(new HeadersInternalRequestHeaderV2().withContext(new HeaderContextV2().withEventId(EVENT_ID))
                        .withServiceId(SERVICE_ID));
        mpfIntermediateMessage.setContextLogger(contextLogger);
    }

    @Test
    public void createTimerMessageTest() {
        String timerName = "timer-1";
        String businessObject = "timer-business-object";
        mpfIntermediateMessage.getUpdatedHeader().setBusinessObject(businessObject);
        Long recurringInterval = 120000L;
        PartitionGroupConfiguration partitionGroupConfiguration = createMockPartitionGroupConfiguration();
        MessageTimerUtils.createTimerMessage(mpfIntermediateMessage.getUpdatedHeader(), timerName,
                FACT_MESSAGE_TYPE, new HelloRequest(), 60000L, recurringInterval, TimeUnit.MILLISECONDS,
                        new MessageOptions().withPartitionGroupConfiguration(partitionGroupConfiguration), contextLogger)
                .doOnSuccess(val -> {
                    MessageServiceManagerTimerMessagePayloadV5 timerPayload = Json.decodeValue(val.getPayload(),
                            MessageServiceManagerTimerMessagePayloadV5.class).get();
                    assertEquals(timerName, timerPayload.getData().getTimerName());
                    assertEquals(FACT_MESSAGE_TYPE, timerPayload.getData().getMessageType());
                    assertEquals(recurringInterval, timerPayload.getData().getTimerRecurringInterval());
                    assertTrue(timerPayload.getData().getIsRecurring());
                    assertNull(timerPayload.getData().getMessageProcessingStartedTime());
                    assertNull(timerPayload.getData().getTransactionObjectS3FilePath());
                    assertNull(timerPayload.getData().getParkBackOffInSeconds());
                    assertNull(timerPayload.getData().getMaxRetryCount());
                    assertNull(timerPayload.getData().getCurrentRetryCount());
                    assertNull(timerPayload.getData().getHeaderStack());
                    assertNull(timerPayload.getData().getLicensePlate());
                    assertNull(timerPayload.getData().getDataspaceId());
                    assertNull(timerPayload.getData().getMessageFlowStatus());
                    assertNull(timerPayload.getData().getContextualOwner());
                    assertNull(timerPayload.getData().getMessageKey());
                    assertNull(timerPayload.getData().getPartitionGroupName());
                    assertNull(timerPayload.getData().getOwnerIdentifier());
                    assertNull(timerPayload.getData().getMessageProcessingIdentifier());
                    assertNull(timerPayload.getData().getLocalizationCode());
                    assertNull(timerPayload.getData().getAuthZToken());
                    assertNull(timerPayload.getData().getMessageService());
                    assertNull(timerPayload.getData().getRegion());
                    assertNull(timerPayload.getData().getApplicationId());
                    assertNull(timerPayload.getData().getMessageProcessingStartedTime());
                    assertNotNull(timerPayload.getData().getJsonBlob());
                    assertNotNull(timerPayload.getData().getStack());
                    assertNotNull(timerPayload.getData().getRunAtTime());
                    assertNotNull(timerPayload.getData().getPayload());
                    TimerJsonData timerJsonData = Json.decodeValue(timerPayload.getData().getJsonBlob(),
                            TimerJsonData.class).get();
                    assertEquals(SERVICE_ID, timerJsonData.getServiceId());
                    assertEquals(partitionGroupConfiguration.getPartitionGroupName(),
                            timerJsonData.getPartitionGroupConfiguration().getPartitionGroupName());
                    assertEquals(partitionGroupConfiguration.getPartitionKey(),
                            timerJsonData.getPartitionGroupConfiguration().getPartitionKey());
                    assertEquals(partitionGroupConfiguration.getResponsePartitionGroupName(),
                            timerJsonData.getPartitionGroupConfiguration().getResponsePartitionGroupName());
                    assertEquals(partitionGroupConfiguration.getResponsePartitionKey(),
                            timerJsonData.getPartitionGroupConfiguration().getResponsePartitionKey());
                    assertEquals(partitionGroupConfiguration.getFailOnInvalidPartitionGroup(),
                            timerJsonData.getPartitionGroupConfiguration().getFailOnInvalidPartitionGroup());
                    assertEquals(businessObject, timerJsonData.getBusinessObject());
                    assertNull(timerJsonData.getMessageProcessingStartedTime());
                    assertNull(timerJsonData.getMessageService());
                    assertNotNull(val.getPartitionGroupConfiguration());
                    assertEquals(timerName, val.getPartitionGroupConfiguration().getPartitionKey());
                })
                .test().assertNoErrors()
                .assertValue(val -> null == val.getMessageService())
                .assertValue(val -> TIMER_MESSAGE_TYPE_V6.equals(val.getMessageType()))
                .assertValue(val -> "message-service-manager:timerMessagePayload:v5.json".equals(val.getPayloadSchemaName()))
                .assertValue(val -> EVENT_ID.equals(val.getParentProcessingId()));
    }

    @Test
    public void createTimerMessageTest_partitionKeySetWhenMissing() {
        String timerName = "timer-1";
        MessageTimerUtils.createTimerMessage(mpfIntermediateMessage.getUpdatedHeader(), timerName,
                        FACT_MESSAGE_TYPE, new HelloRequest(), 60000L, 120000L, TimeUnit.MILLISECONDS,
                        new MessageOptions(), contextLogger)
                .doOnSuccess(val -> {
                    assertNotNull(val.getPartitionGroupConfiguration());
                    assertEquals(timerName, val.getPartitionGroupConfiguration().getPartitionKey());
                })
                .test().assertNoErrors();
    }

    @Test
    public void createTimerMessageTestV5() {
        String timerName = "timer-1";
        when(mpfConfigRetriever.useServiceIdInTimers()).thenReturn(false);
        MessageTimerUtils.createTimerMessage(mpfIntermediateMessage.getUpdatedHeader(), timerName,
                        FACT_MESSAGE_TYPE, new HelloRequest(), 60000L, 120000L, null,
                        new MessageOptions().withPartitionGroupConfiguration(new PartitionGroupConfiguration().withPartitionGroupName(PARTITION_GROUP_NAME)),
                        contextLogger)
                .doOnSuccess(val -> {
                    MessageServiceManagerTimerMessagePayloadV4 timerMessagePayload = Json.decodeValue(val.getPayload(),
                            MessageServiceManagerTimerMessagePayloadV4.class).get();
                    assertEquals(timerName, timerMessagePayload.getData().getTimerName());
                    assertEquals(EVENT_ID, timerMessagePayload.getData().getAdditionalProperties().get("parentProcessingId"));
                    assertEquals(PARTITION_GROUP_NAME, timerMessagePayload.getData().getPartitionGroupName());
                    assertNull(timerMessagePayload.getData().getMessageProcessingStartedTime());
                    assertNull(timerMessagePayload.getData().getAdditionalProperties().get("serviceId"));
                    assertNotNull(val.getPartitionGroupConfiguration());
                    assertEquals(timerName, val.getPartitionGroupConfiguration().getPartitionKey());
                })
                .test().assertNoErrors()
                .assertValue(val -> null == val.getMessageService())
                .assertValue(val -> TIMER_MESSAGE_TYPE_V5.equals(val.getMessageType()))
                .assertValue(val -> "message-service-manager:timerMessagePayload:v4.json".equals(val.getPayloadSchemaName()))
                .assertValue(val -> EVENT_ID.equals(val.getParentProcessingId()));
    }

    @Test
    public void createTimer_useRetrialConfigProvidedOnTimerMessage() {
        String timerName = "mock-timer";
        int maxRetryCountOnTimerMsg = 2;
        int parkBackoffOnTimerMsg = 15;
        long messageProcessingStartedTime = 1234L;

        TLTimerMessageV2 mockTimerMsg = new TLTimerMessageV2()
                .withTimerName(timerName)
                .withMsUntilExecute(2)
                .withRetrialConfiguration(new MessageRetrialConfiguration()
                        .withMaxRetryCount(maxRetryCountOnTimerMsg)
                        .withParkBackOffInSeconds(parkBackoffOnTimerMsg));

        TestObserver<Message> timerMessageObserver = MessageTimerUtils.createTimerMessage(mpfIntermediateMessage, List.of(new MessageStackEntry()),
                        null, mockTimerMsg, true, contextLogger, "mock-message-key", "mock-parent-id", "mock-application", messageProcessingStartedTime)
                .test().assertNoErrors();

        Message constructedTimerMessage = timerMessageObserver.values().get(0);
        JsonObject timerMsgPayload = ((JsonObject) Json.decodeValue(((JsonObject) Json.decodeValue(constructedTimerMessage.getPayload()).get()).getJsonObject("data").getString("jsonBlob")).get());

        assertEquals(mockTimerMsg.getRetrialConfiguration().getMaxRetryCount(), constructedTimerMessage.getRetrialConfiguration().getMaxRetryCount());
        assertEquals(timerMsgPayload.getInteger("maxRetryCount").intValue(), constructedTimerMessage.getRetrialConfiguration().getMaxRetryCount());
        assertNotEquals(mpfIntermediateMessage.getMessage().getRetrialConfiguration().getMaxRetryCount(), constructedTimerMessage.getRetrialConfiguration().getMaxRetryCount());

        assertEquals(mockTimerMsg.getRetrialConfiguration().getParkBackOffInSeconds(), constructedTimerMessage.getRetrialConfiguration().getParkBackOffInSeconds());
        assertEquals(timerMsgPayload.getLong("parkBackOffInSeconds").longValue(), constructedTimerMessage.getRetrialConfiguration().getParkBackOffInSeconds());
        assertNotEquals(mpfIntermediateMessage.getMessage().getRetrialConfiguration().getParkBackOffInSeconds(), constructedTimerMessage.getRetrialConfiguration().getParkBackOffInSeconds());

        assertEquals(messageProcessingStartedTime, timerMsgPayload.getLong("messageProcessingStartedTime").longValue());
    }

    @Test
    public void createTimer_useRetrialConfigOnProcessedMsgIfNotPresentOnTimerMessage() {
        String timerName = "mock-timer";
        long messageProcessingStartedTime = 1234L;
        TLTimerMessageV2 mockTimerMsg = new TLTimerMessageV2()
                .withTimerName(timerName)
                .withMsUntilExecute(2);

        TestObserver<Message> timerMessageObserver = MessageTimerUtils.createTimerMessage(mpfIntermediateMessage, List.of(new MessageStackEntry()),
                        null, mockTimerMsg, true, contextLogger, "mock-message-key", "mock-parent-id", "mock-application", messageProcessingStartedTime)
                .test().assertNoErrors();

        Message constructedTimerMessage = timerMessageObserver.values().get(0);
        assertEquals(mpfIntermediateMessage.getMessage().getRetrialConfiguration().getMaxRetryCount(), constructedTimerMessage.getRetrialConfiguration().getMaxRetryCount());
        assertEquals(mpfIntermediateMessage.getMessage().getRetrialConfiguration().getParkBackOffInSeconds(), constructedTimerMessage.getRetrialConfiguration().getParkBackOffInSeconds());

        MessageServiceManagerTimerMessagePayloadV5 payload = Json.decodeValue(constructedTimerMessage.getPayload(), MessageServiceManagerTimerMessagePayloadV5.class).get();
        TimerJsonData jsonData = Json.decodeValue(payload.getData().getJsonBlob(), TimerJsonData.class).get();
        assertEquals(mpfIntermediateMessage.getMessage().getRetrialConfiguration().getMaxRetryCount(), jsonData.getMaxRetryCount().longValue());
        assertEquals(mpfIntermediateMessage.getMessage().getRetrialConfiguration().getParkBackOffInSeconds(), jsonData.getParkBackOffInSeconds().longValue());
        assertEquals(messageProcessingStartedTime, jsonData.getMessageProcessingStartedTime().longValue());
    }

    @Test
    public void createTimer_shouldPreserveOriginalBusinessObjectForReplay() {
        String originalBusinessObject = "{\"source\":\"original\"}";
        String updatedHeaderBusinessObject = "{\"source\":\"updatedHeader\"}";
        mpfIntermediateMessage.getMessage().getContext().getHeaders().setBusinessObject(originalBusinessObject);
        mpfIntermediateMessage.getUpdatedHeader().setBusinessObject(updatedHeaderBusinessObject);

        TLTimerMessageV2 timerMessage = new TLTimerMessageV2()
                .withTimerName("mock-timer")
                .withMsUntilExecute(1000);

        Message timer = MessageTimerUtils.createTimerMessage(mpfIntermediateMessage, List.of(), null,
                        timerMessage, true, contextLogger, "mock-message-key", "mock-parent-id",
                        "mock-application", 1234L)
                .blockingGet();

        TimerJsonData timerJsonData = Json.decodeValue(timer.getPayload(), MessageServiceManagerTimerMessagePayloadV5.class)
                .flatMap(decoded -> Json.decodeValue(decoded.getData().getJsonBlob(), TimerJsonData.class))
                .get();

        assertEquals(originalBusinessObject, timerJsonData.getBusinessObject());
    }

    @Test
    public void createTimer_shouldClearBusinessObjectWhenHeadersOverrideBusinessObjectBlank() {
        String originalBusinessObject = "{\"source\":\"original\"}";
        mpfIntermediateMessage.getMessage().getContext().getHeaders().setBusinessObject(originalBusinessObject);

        TLTimerMessageV2 timerMessage = new TLTimerMessageV2()
                .withTimerName("mock-timer")
                .withMsUntilExecute(1000)
                .withMessageOptions(new MessageOptions()
                        .withHeadersOverride(new EventClientRx.HeadersOverride().withBusinessObject("")));

        Message timer = MessageTimerUtils.createTimerMessage(mpfIntermediateMessage, List.of(), null,
                        timerMessage, true, contextLogger, "mock-message-key", "mock-parent-id",
                        "mock-application", 1234L)
                .blockingGet();

        TimerJsonData timerJsonData = Json.decodeValue(timer.getPayload(), MessageServiceManagerTimerMessagePayloadV5.class)
                .flatMap(decoded -> Json.decodeValue(decoded.getData().getJsonBlob(), TimerJsonData.class))
                .get();

        assertNull(timerJsonData.getBusinessObject());
    }

    @Test
    public void createTimer_shouldOverrideBusinessObjectWhenHeadersOverrideBusinessObjectProvided() {
        String originalBusinessObject = "{\"source\":\"original\"}";
        String overrideBusinessObject = "{\"source\":\"override\"}";
        mpfIntermediateMessage.getMessage().getContext().getHeaders().setBusinessObject(originalBusinessObject);

        TLTimerMessageV2 timerMessage = new TLTimerMessageV2()
                .withTimerName("mock-timer")
                .withMsUntilExecute(1000)
                .withMessageOptions(new MessageOptions()
                        .withHeadersOverride(new EventClientRx.HeadersOverride().withBusinessObject(overrideBusinessObject)));

        Message timer = MessageTimerUtils.createTimerMessage(mpfIntermediateMessage, List.of(), null,
                        timerMessage, true, contextLogger, "mock-message-key", "mock-parent-id",
                        "mock-application", 1234L)
                .blockingGet();

        TimerJsonData timerJsonData = Json.decodeValue(timer.getPayload(), MessageServiceManagerTimerMessagePayloadV5.class)
                .flatMap(decoded -> Json.decodeValue(decoded.getData().getJsonBlob(), TimerJsonData.class))
                .get();

        assertEquals(overrideBusinessObject, timerJsonData.getBusinessObject());
    }

    @Test
    public void createTimer_retrialConfigProvidedOnTimerMessageInvalid_fallbackToDefaultValues() {
        String timerName = "mock-timer";
        int maxRetryCountOnTimerMsg = -1;
        int parkBackoffOnTimerMsg = -20;
        long messageProcessingStartedTime = 12321324L;
        TLTimerMessageV2 mockTimerMsg = new TLTimerMessageV2()
                .withTimerName(timerName)
                .withMsUntilExecute(2)
                .withRetrialConfiguration(new MessageRetrialConfiguration()
                        .withMaxRetryCount(maxRetryCountOnTimerMsg)
                        .withParkBackOffInSeconds(parkBackoffOnTimerMsg));

        MPFIntermediateMessageV2 mockMpfIntermediateMessage = new MPFIntermediateMessageV2(MPFBaseUtil.createMockTimerMessage(contextLogger,
                new HelloRequest()))
                .withUpdatedHeader(new HeadersInternalRequestHeaderV2().withContext(new HeaderContextV2().withEventId(EVENT_ID))
                        .withServiceId(SERVICE_ID));

        int maxRetryCountOnMsgOptions = 10;
        int parkBackoffOnMsgOptions = 200;
        mockMpfIntermediateMessage.getMessage().getRetrialConfiguration().setMaxRetryCount(maxRetryCountOnMsgOptions);
        mockMpfIntermediateMessage.getMessage().getRetrialConfiguration().setParkBackOffInSeconds(parkBackoffOnMsgOptions);

        TestObserver<Message> timerMessageObserver = MessageTimerUtils.createTimerMessage(mockMpfIntermediateMessage, List.of(new MessageStackEntry()),
                        null, mockTimerMsg, true, contextLogger, "mock-message-key", "mock-parent-id", "mock-application", messageProcessingStartedTime)
                .test().assertNoErrors();

        Message constructedTimerMessage = timerMessageObserver.values().get(0);
        TimerJsonData timerMsgPayload = Json.decodeValue((Json.decodeValue(constructedTimerMessage.getPayload(), MessageServiceManagerTimerMessagePayloadV5.class).get())
                .getData().getJsonBlob(), TimerJsonData.class).get();

        assertNotEquals(mockTimerMsg.getRetrialConfiguration().getMaxRetryCount(), constructedTimerMessage.getRetrialConfiguration().getMaxRetryCount());
        assertNotEquals(maxRetryCountOnMsgOptions, constructedTimerMessage.getRetrialConfiguration().getMaxRetryCount());
        assertEquals(EnvironmentUtils.getDefaultParkMessageMaxRetryCount(), constructedTimerMessage.getRetrialConfiguration().getMaxRetryCount());
        assertEquals(timerMsgPayload.getMaxRetryCount().intValue(), constructedTimerMessage.getRetrialConfiguration().getMaxRetryCount());

        assertNotEquals(mockTimerMsg.getRetrialConfiguration().getParkBackOffInSeconds(), constructedTimerMessage.getRetrialConfiguration().getParkBackOffInSeconds());
        assertNotEquals(parkBackoffOnMsgOptions , constructedTimerMessage.getRetrialConfiguration().getParkBackOffInSeconds());
        assertEquals(EnvironmentUtils.getDefaultParkMessageBackoffSeconds(), constructedTimerMessage.getRetrialConfiguration().getParkBackOffInSeconds());
        assertEquals(timerMsgPayload.getParkBackOffInSeconds().longValue(), constructedTimerMessage.getRetrialConfiguration().getParkBackOffInSeconds());
        assertEquals(messageProcessingStartedTime, timerMsgPayload.getMessageProcessingStartedTime().longValue());
    }

    @Test
    public void createTimerForReplayTest() {
        mpfIntermediateMessage.getMessage().setRetrialConfiguration(new MessageRetrialConfiguration()
                .withMaxRetryCount(2)
                .withParkBackOffInSeconds(80000));
        mpfIntermediateMessage.getMessage().setPartitionGroupConfiguration(MPFBaseUtil.createMockPartitionGroupConfiguration());
        mpfIntermediateMessage.getMessage().setMessageError(new MessageError()
                .withErrorMessage(EXPECTED_ERROR_MESSAGE)
                .withIsRetryableError(true));
        MessageTimerUtils.createTimerMessageForReplay(mpfIntermediateMessage, 6000L, false, null, "target-app")
                .test().awaitCount(1).assertNoErrors()
                .assertValue(val -> null == val.getMessageService())
                .assertValue(val -> TIMER_MESSAGE_TYPE_V6.equals(val.getMessageType()))
                .assertValue(val -> EVENT_ID.equals(val.getParentProcessingId()))
                .assertValue(val -> "message-service-manager:timerMessagePayload:v5.json".equals(val.getPayloadSchemaName()))
                .assertValue(val -> {
                    MessageServiceManagerTimerMessagePayloadV5 timerPayload =
                            Json.decodeValue(val.getPayload(), MessageServiceManagerTimerMessagePayloadV5.class).get();
                    TimerJsonData timerJsonData = Json.decodeValue(timerPayload.getData().getJsonBlob(), TimerJsonData.class).get();
                    assertEquals(Integer.valueOf(2), timerJsonData.getMaxRetryCount());
                    assertEquals(Long.valueOf(80000), timerJsonData.getParkBackOffInSeconds());
                    assertEquals(mpfIntermediateMessage.getMessage().getPartitionGroupConfiguration().getPartitionGroupName(),
                             timerJsonData.getPartitionGroupConfiguration().getPartitionGroupName());
                    assertEquals(mpfIntermediateMessage.getMessage().getPartitionGroupConfiguration().getPartitionKey(),
                            timerJsonData.getPartitionGroupConfiguration().getPartitionKey());
                    assertEquals(mpfIntermediateMessage.getMessage().getPartitionGroupConfiguration().getResponsePartitionGroupName(),
                            timerJsonData.getPartitionGroupConfiguration().getResponsePartitionGroupName());
                    assertEquals(mpfIntermediateMessage.getMessage().getPartitionGroupConfiguration().getResponsePartitionKey(),
                            timerJsonData.getPartitionGroupConfiguration().getResponsePartitionKey());
                    assertEquals(mpfIntermediateMessage.getMessage().getMessageError().getErrorMessage(),
                            timerJsonData.getMessageError().getErrorMessage());
                    assertEquals(mpfIntermediateMessage.getMessage().getMessageError().isRetryableError(),
                            timerJsonData.getMessageError().isRetryableError());
                    assertNull(timerJsonData.getMessageService());
                    assertNull(timerJsonData.getMessageProcessingStartedTime());
                    assertEquals(ERROR_RETRY_PARTITION_GROUP, val.getPartitionGroupConfiguration().getPartitionGroupName());
                    return true;
                });
    }

    @Test
    public void createTimerForReplayWithMessageFlowTest() {
        mpfIntermediateMessage.getMessage().setMessageFlow(new TLMessageFlowState()
                .withCurrentBaseState("base")
                .withCurrentSubState("sub"));
        MessageTimerUtils.createTimerMessageForReplay(mpfIntermediateMessage, 6000L, true, null, null)
                .test().awaitCount(1).assertNoErrors()
                .assertValue(val -> null == val.getMessageService())
                .assertValue(val -> TIMER_MESSAGE_TYPE_V6.equals(val.getMessageType()))
                .assertValue(val -> "message-service-manager:timerMessagePayload:v5.json".equals(val.getPayloadSchemaName()));
    }

    @Test
    public void validateAndCreateTimerMessagesTest() {
        TranslateClient translateClient = mock(TranslateClient.class);
        TLTimerMessageV2 timer = new TLTimerMessageV2()
                .withTimerName("timer-1")
                .withMessageService(DECIDER_MESSAGE_SERVICE)
                .withMessageType(DECIDER_MESSAGE_TYPE).withMsUntilExecute(60000);
        MessageTimerUtils.validateAndCreateTimerMessages(Single.just(translateClient), Collections.singletonList(timer),
                        mpfIntermediateMessage, true, contextLogger, PARENT_PROCESSING_ID)
                .test().awaitCount(1).assertNoErrors()
                .assertValue(val -> null == val.get(0).getMessageService())
                .assertValue(val -> TIMER_MESSAGE_TYPE_V6.equals(val.get(0).getMessageType()))
                .assertValue(val -> "message-service-manager:timerMessagePayload:v5.json".equals(val.get(0).getPayloadSchemaName()))
                .assertValue(val -> {
                    TimerJsonData timerJson = Json.decodeValue(val.get(0).getPayload(),
                            MessageServiceManagerTimerMessagePayloadV5.class)
                            .flatMap(decodedMsg -> Json.decodeValue(decodedMsg.getData().getJsonBlob(), TimerJsonData.class))
                            .get();
                    assertEquals(mpfIntermediateMessage.getMessageStateHolder().getMessageState(), MPFMessageState.AWAITING_RESPONSE);
                    assertEquals(mpfIntermediateMessage.getMessageStateHolder().getTargetMessageService(), timerJson.getMessageService());
                    assertNotNull(val.get(0).getPartitionGroupConfiguration());
                    assertEquals(timer.getTimerName(), val.get(0).getPartitionGroupConfiguration().getPartitionKey());
                    assertNotNull(timerJson.getMessageProcessingStartedTime());
                    return !mpfIntermediateMessage.getMessage().getS3MessageKey().equals(timerJson.getMessageKey());
                }).assertValue(val -> PARENT_PROCESSING_ID.equals(val.get(0).getParentProcessingId()));
    }

    @Test
    public void validateAndCreateTimerMessagesTestReplayUseSameId() {
        TranslateClient translateClient = mock(TranslateClient.class);
        mpfIntermediateMessage.getMessage().setMessageType(MPF_DECIDER_ERROR_MESSAGE_TYPE);
        TLTimerMessageV2 timer = new TLTimerMessageV2()
                .withTimerName("timer-1")
                .withMessageService(DECIDER_MESSAGE_SERVICE)
                .withMessageOptions(new MessageOptions().withUseOriginalMessageProcessingId(true))
                .withMessageType(DECIDER_MESSAGE_TYPE).withMsUntilExecute(60000);
        MessageTimerUtils.validateAndCreateTimerMessages(Single.just(translateClient),
                        Collections.singletonList(timer), mpfIntermediateMessage, true, contextLogger, PARENT_PROCESSING_ID)
                .test().awaitCount(1).assertNoErrors()
                .assertValue(val -> null == val.get(0).getMessageService())
                .assertValue(val -> TIMER_MESSAGE_TYPE_V6.equals(val.get(0).getMessageType()))
                .assertValue(val -> "message-service-manager:timerMessagePayload:v5.json".equals(val.get(0).getPayloadSchemaName()))
                .assertValue(val -> {
                    MessageServiceManagerTimerMessagePayloadV5 timerMsg = Json.decodeValue(val.get(0).getPayload(),
                            MessageServiceManagerTimerMessagePayloadV5.class).get();
                    assertEquals(mpfIntermediateMessage.getMessageStateHolder().getMessageState(), MPFMessageState.AWAITING_RESPONSE);
                    assertEquals(mpfIntermediateMessage.getMessageStateHolder().getTargetMessageService(), timer.getMessageService());
                    assertEquals(ERROR_RETRY_PARTITION_GROUP, (val.get(0)).getPartitionGroupConfiguration().getPartitionGroupName());
                    TimerJsonData timerJsonData = Json.decodeValue(timerMsg.getData().getJsonBlob(), TimerJsonData.class).get();
                    assertNotNull(val.get(0).getPartitionGroupConfiguration());
                    assertEquals(timer.getTimerName(), val.get(0).getPartitionGroupConfiguration().getPartitionKey());
                    assertNotNull(timerJsonData.getMessageProcessingStartedTime());
                    return mpfIntermediateMessage.getMessage().getS3MessageKey().equals(timerJsonData.getMessageKey())
                           && StringUtils.isBlank(timerMsg.getData().getTransactionObjectS3FilePath());
                });
    }

    @Test
    public void validateAndCreateTimerMessagesTestReplayUseDifferentId() {
        TranslateClient translateClient = mock(TranslateClient.class);
        mpfIntermediateMessage.getMessage().setMessageType(MPF_DECIDER_ERROR_MESSAGE_TYPE);
        TLTimerMessageV2 timer = new TLTimerMessageV2()
                .withTimerName("timer-1")
                .withMessageService(DECIDER_MESSAGE_SERVICE)
                .withMessageOptions(new MessageOptions().withUseOriginalMessageProcessingId(false))
                .withMessageType(DECIDER_MESSAGE_TYPE).withMsUntilExecute(60000);
        MessageTimerUtils.validateAndCreateTimerMessages(Single.just(translateClient),
                        Collections.singletonList(timer), mpfIntermediateMessage, true, contextLogger, PARENT_PROCESSING_ID)
                .test().awaitCount(1).assertNoErrors()
                .assertValue(val -> null == val.get(0).getMessageService())
                .assertValue(val -> TIMER_MESSAGE_TYPE_V6.equals(val.get(0).getMessageType()))
                .assertValue(val -> "message-service-manager:timerMessagePayload:v5.json".equals(val.get(0).getPayloadSchemaName()))
                .assertValue(val -> {
                    TimerJsonData timerJsonData = Json.decodeValue(val.get(0).getPayload(),
                            MessageServiceManagerTimerMessagePayloadV5.class)
                            .flatMap(decodedMsg -> Json.decodeValue(decodedMsg.getData().getJsonBlob(), TimerJsonData.class))
                            .get();
                    assertEquals(mpfIntermediateMessage.getMessageStateHolder().getMessageState(), MPFMessageState.AWAITING_RESPONSE);
                    assertEquals(mpfIntermediateMessage.getMessageStateHolder().getTargetMessageService(), timerJsonData.getMessageService());
                    assertEquals(ERROR_RETRY_PARTITION_GROUP, (val.get(0)).getPartitionGroupConfiguration().getPartitionGroupName());
                    assertNotNull(val.get(0).getPartitionGroupConfiguration());
                    assertEquals(timer.getTimerName(), val.get(0).getPartitionGroupConfiguration().getPartitionKey());
                    assertNotNull(timerJsonData.getMessageProcessingStartedTime());
                    return !mpfIntermediateMessage.getMessage().getS3MessageKey().equals(timerJsonData.getMessageKey())
                            && StringUtils.isBlank(timerJsonData.getTransactionObjectId());
                });
    }

    @Test
    public void validateAndCreateTimerMessagesTwrTest() {
        TranslateClient translateClient = mock(TranslateClient.class);
        mpfIntermediateMessage.getMessage().setMessageType(MPF_DECIDER_ERROR_MESSAGE_TYPE);
         String transactionObjectId = getTransactionObjectId();
         mpfIntermediateMessage.getMessage().setTransactionObjectId(transactionObjectId);
        TLTimerMessageV2 timer = new TLTimerMessageV2()
                .withTimerName("timer-1")
                .withMessageService(DECIDER_MESSAGE_SERVICE)
                .withMessageOptions(new MessageOptions().withUseOriginalMessageProcessingId(true))
                .withMessageType(DECIDER_MESSAGE_TYPE).withMsUntilExecute(60000);
        MessageTimerUtils.validateAndCreateTimerMessages(Single.just(translateClient),
                        Collections.singletonList(timer), mpfIntermediateMessage, true, contextLogger, PARENT_PROCESSING_ID)
                .test().awaitCount(1).assertNoErrors()
                .assertValue(val -> "message-service-manager:timerMessagePayload:v5.json".equals(val.get(0).getPayloadSchemaName()))
                .assertValue(val -> {
                    TimerJsonData timerJsonData = Json.decodeValue(val.get(0).getPayload(),
                            MessageServiceManagerTimerMessagePayloadV5.class)
                            .flatMap(decodedMsg -> Json.decodeValue(decodedMsg.getData().getJsonBlob(), TimerJsonData.class))
                            .get();
                    return transactionObjectId.equals(timerJsonData.getTransactionObjectId());
                });
    }

    @Test
    public void validateAndCreateTimerMessagesDecoupledTest() {
        updateIntermediateMessageHeadersForDecoupled(mpfIntermediateMessage);
        TranslateClient translateClient = mock(TranslateClient.class);
        TLTimerMessageV2 timer = new TLTimerMessageV2()
                .withTimerName("timer-1")
                .withMessageService(DECIDER_MESSAGE_SERVICE)
                .withMessageType(DECIDER_MESSAGE_TYPE).withMsUntilExecute(60000)
                .withSendNoResponse(true);
        MessageTimerUtils.validateAndCreateTimerMessages(Single.just(translateClient),
                        Collections.singletonList(timer), mpfIntermediateMessage, true, contextLogger, PARENT_PROCESSING_ID)
                .test().awaitCount(1).assertNoErrors()
                .assertValue(val -> null == val.get(0).getMessageService())
                .assertValue(val -> TIMER_MESSAGE_TYPE_V6.equals(val.get(0).getMessageType()))
                .assertValue(val -> "message-service-manager:timerMessagePayload:v5.json".equals(val.get(0).getPayloadSchemaName()))
                .assertValue(val -> {
                    MessageServiceManagerTimerMessagePayloadV5 timerMsg = Json.decodeValue(val.get(0).getPayload(),
                            MessageServiceManagerTimerMessagePayloadV5.class).get();
                    TimerJsonData jsonData = Json.decodeValue(timerMsg.getData().getJsonBlob(), TimerJsonData.class).get();
                    assertNotNull(jsonData.getMessageProcessingStartedTime());
                    return !mpfIntermediateMessage.getMessage().getS3MessageKey().equals(timerMsg.getData().getMessageKey());
                })
                .assertValue(val -> val.get(0).getStack().isEmpty())
                .assertValue(val -> val.get(0).getPayload().contains("qwerty-qwertz-azerty"))
                .assertValue(val -> !val.get(0).getPayload().contains("headerStackEntry7"))
                .assertValue(val -> val.get(0).getPayload().contains("headerStackEntry11"));
    }

    @Test
    public void validateTimerBlankNameTest() {
        MessageTimerUtils.validateTimer("", 60000)
                .test().awaitCount(1)
                .assertFailureAndMessage(MPFBadRequestException.class, "Timer name cannot be empty");
    }

    @Test
    public void validateTimerInvalidNameTest() {
        MessageTimerUtils.validateTimer("illegal<>Name", 60000)
                .test().awaitCount(1)
                .assertFailureAndMessage(MPFBadRequestException.class, "Timer name has invalid characters, "
                        + "contains a character other than ASCII alphanumerics, '_' and '-'");
    }

    @Test
    public void validateTimerInvalidMsToExecuteTest() {
        MessageTimerUtils.validateTimer("timer-1", 0)
                .test().awaitCount(1)
                .assertFailureAndMessage(MPFBadRequestException.class, "msUntilExecute must be greater than 0");
    }

    @Test
    public void validateTimerCompleteInvalidTimeUnitTest() {
        Set<String> names = new HashSet<>();
        names.add("timer-1");
        MessageTimerUtils.validateTimerComplete(60000, TimeUnit.MILLISECONDS, true, "timer-1", contextLogger, names)
                .test().awaitCount(1)
                .assertFailureAndMessage(MPFBadRequestException.class, "Message Timer recur interval type"
                        + " only supports days, hours and minutes.");
    }

    @Test
    public void validateTimerCompleteInvalidMsToExecuteTest() {
        Set<String> names = new HashSet<>();
        names.add("timer-1");
        MessageTimerUtils.validateTimerComplete(0, TimeUnit.MINUTES, true, "timer-1", contextLogger, names)
                .test().awaitCount(1)
                .assertFailureAndMessage(MPFBadRequestException.class, "Message Timer recur interval cannot be less than 1.");
    }
}
