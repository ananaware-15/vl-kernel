/*
 * Copyright (C) 2021. TraceLink Inc.
 * All rights reserved.
 * www.tracelink.com
 */

package com.tracelink.dnp.sdk.mpf.utils;

import com.github.jknack.handlebars.internal.text.StringEscapeUtils;
import com.tracelink.dnp.adminutils.TimerFactHolder;
import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.api.context.messages.MPFHistoryEntry;
import com.tracelink.dnp.api.context.messages.MPFStackEntry;
import com.tracelink.dnp.api.context.rx.DnpContextRx;
import com.tracelink.dnp.api.context.transport.rx.EventClientRx;
import com.tracelink.dnp.api.context.transport.rx.TransportClientRx;
import com.tracelink.dnp.pojos.headers.HeaderContextV2;
import com.tracelink.dnp.pojos.headers.internalrequestheaderv2.HeadersInternalRequestHeaderV2;
import com.tracelink.dnp.pojos.messageservicemanager.timermessagepayloadv1.MessageServiceManagerTimerMessagePayloadV1;
import com.tracelink.dnp.pojos.resourcemanager.resourcev1.Data;
import com.tracelink.dnp.pojos.resourcemanager.resourcev1.LocalizedValueTypeDefinition;
import com.tracelink.dnp.sdk.config.MPFConfigRetriever;
import com.tracelink.dnp.sdk.config.MPFConfigRetrieverRegistry;
import com.tracelink.dnp.sdk.context.MPFTestBaseHelper;
import com.tracelink.dnp.sdk.context.ModuleContext;
import com.tracelink.dnp.sdk.context.transport.MessageClientBase;
import com.tracelink.dnp.sdk.context.transport.rx.MessageClientRxImpl;
import com.tracelink.dnp.sdk.exceptions.StackEmptyException;
import com.tracelink.dnp.sdk.models.HelloRequest;
import com.tracelink.dnp.sdk.mpf.message.DNPMessageHeaderInternal;
import com.tracelink.dnp.sdk.mpf.message.MPFContextInternal;
import com.tracelink.dnp.sdk.mpf.message.MPFHeaderInternal;
import com.tracelink.dnp.sdk.mpf.message.MessageInternal;
import com.tracelink.dnp.sdk.mpf.message.history.MPFHistoryEntryImpl;
import com.tracelink.dnp.sdk.mpf.message.history.MPFHistoryEntryInternal;
import com.tracelink.dnp.sdk.mpf.message.history.MPFHistoryImpl;
import com.tracelink.dnp.sdk.mpf.message.history.MPFHistoryInternal;
import com.tracelink.dnp.sdk.mpf.message.stack.MPFStackEntryImpl;
import com.tracelink.dnp.sdk.mpf.message.stack.MPFStackEntryInternal;
import com.tracelink.dnp.sdk.mpf.message.stack.MPFStackImpl;
import com.tracelink.dnp.sdk.mpf.message.stack.MPFStackInternal;
import com.tracelink.dnp.sdk.mpf.produce.ProducerRegistry;
import com.tracelink.dnp.sdk.utils.JsonSchemaManager;
import com.tracelink.dnp.sdk.utils.Utils;

import java.time.Instant;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

import io.reactivex.Single;
import io.vertx.core.json.Json;
import org.apache.commons.lang3.StringUtils;
import org.apache.kafka.clients.producer.Producer;
import org.junit.AfterClass;
import org.junit.Before;
import org.junit.BeforeClass;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.junit.runners.BlockJUnit4ClassRunner;
import org.mockito.Mockito;
import org.mockito.internal.verification.VerificationModeFactory;
import org.powermock.api.mockito.PowerMockito;
import org.powermock.core.classloader.annotations.PowerMockIgnore;
import org.powermock.core.classloader.annotations.PrepareForTest;
import org.powermock.modules.junit4.PowerMockRunner;
import org.powermock.modules.junit4.PowerMockRunnerDelegate;

import io.vertx.reactivex.core.Vertx;

import static com.tracelink.dnp.api.context.messages.MPFMessageClass.REQUEST;
import static com.tracelink.dnp.api.context.messages.MPFMessageClass.RESPONSE;
import static com.tracelink.dnp.sdk.mpf.utils.MPFBaseUtil.createMockHeadersInternalRequestHeaderV2;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertNotNull;
import static org.junit.Assert.assertTrue;
import static org.junit.Assert.assertThat;
import static org.junit.Assert.fail;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyList;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.doReturn;
import static org.mockito.Mockito.spy;
import static org.powermock.api.mockito.PowerMockito.mock;
import static org.powermock.api.mockito.PowerMockito.when;
import static org.hamcrest.Matchers.is;

/**
 * Test class for message utils.
 * Created on 6/3/20
 *
 * @author Alex Stucki
 */
@RunWith(PowerMockRunner.class)
@PowerMockRunnerDelegate(BlockJUnit4ClassRunner.class)
@PowerMockIgnore({"javax.management.*", "javax.net.ssl.*", "com.sun.org.apache.xerces.*", "javax.xml.*", "org.xml.*"})
@PrepareForTest({Utils.class, MPFS3HelperImpl.class, MessageClientBase.class,
        ProducerRegistry.class, MPFConfigRetrieverRegistry.class, Producer.class, JsonSchemaManager.class})
public class MessageUtilsTest extends MPFTestBaseHelper{

    private ModuleContext moduleContext;
    private ContextLogger contextLogger;

    private static final String MESSAGE_TYPE_1 = "messageType1";
    private static final String MESSAGE_TYPE_2 = "messageType2";
    private static final String MESSAGE_SERVICE = "messageService";
    private static final String KEY_ID = "keyID";
    private static final String TEST_SCHEMA = "testSchema";
    private static final String MPF_ID_1 = "mpfId1";
    private static final long CONSUMED_TIME = 1L;
    private static final long PROCESS_TIME = 10L;
    private static final long PUBLISH_TIME = 11L;
    private static final int SEQUENCE_NUMBER = 1;
    private static MessageClientRxImpl messageClientRx;
    private static MessageClientRxImpl spiedMessageClientRx;
    private static MPFConfigRetriever mpfConfigRetriever;
    private static Vertx vertx;
    private static DnpContextRx context;
    private static TransportClientRx clients;
    private static EventClientRx eventClient;

    @BeforeClass
    public static void beforeClass() {
        System.out.println("*************************************************************");
        System.out.println(String.format("**** Begin Test %s", MessageUtilsTest.class));
        System.out.println("**** Any warning and errors after this point are expected");
        System.out.println("*************************************************************");
    }

    @AfterClass
    public static void after() {
        System.out.println("*************************************************************");
        System.out.println(String.format("**** End Test %s", MessageUtilsTest.class));
        System.out.println("*************************************************************");
    }

    @Before
    public void before() throws Exception {
        init();
        contextLogger = mock(ContextLogger.class);
        PowerMockito.mockStatic(Utils.class);
        when(Utils.createStartUpLogger(anyString(), anyString(), any(ModuleContext.class)))
                .thenReturn(contextLogger);
        when(Utils.createLogger(any(HeadersInternalRequestHeaderV2.class), anyString(), any(ModuleContext.class)))
                .thenReturn(contextLogger);

        moduleContext = mock(ModuleContext.class);
    }

    @Test
    public void testBuildMpfContext() {
        var contextImpl = MessageUtils.buildMpfContext(getMessage());
        assertNotNull(contextImpl);
        assertEquals(MESSAGE_TYPE_2, contextImpl.inputMessageType());
        assertEquals("test-app", contextImpl.publishingAppName());
        assertEquals(MPF_ID_1, contextImpl.messageProcessingId());

        assertEquals(1, contextImpl.mpfHistory().history().size());
        var historyEntry = contextImpl.mpfHistory().history().get(0);
        assertEquals(CONSUMED_TIME, historyEntry.consumedTime());
        assertEquals(PUBLISH_TIME, historyEntry.publishTime());
        assertEquals(PROCESS_TIME, historyEntry.processTime());
        assertEquals(SEQUENCE_NUMBER, historyEntry.sequenceNumber());

        var historyHeader = historyEntry.mpfHeader();
        assertEquals(MESSAGE_SERVICE, historyHeader.destinationMessageService());
        assertEquals(MESSAGE_TYPE_1, historyHeader.inputMessageType());
        assertEquals(REQUEST, historyHeader.messageClass());
        assertFalse(contextImpl.mpfStack().isEmpty());

        var stackEntry = contextImpl.mpfStack().peek();
        verifyStackEntry(stackEntry);
        assertFalse(contextImpl.mpfStack().isEmpty());

        stackEntry = contextImpl.mpfStack().pop();
        verifyStackEntry(stackEntry);
        assertTrue(contextImpl.mpfStack().isEmpty());
    }

    @Test
    public void testCreateLoggerForHandlers() {
        var headers = new HeadersInternalRequestHeaderV2();
        headers.setEventName("event");
        headers.setDataspace("default");
        headers.setLicensePlate("lp");
        var context = new HeaderContextV2();
        context.setOwnerId("owner");
        headers.setContext(context);
        String handlerClassName = "handlerclass";
        assertNotNull(MessageUtils.createLoggerForHandler(headers, handlerClassName, moduleContext));

        PowerMockito.verifyStatic(Utils.class, VerificationModeFactory.times(1));
        Utils.createLogger(headers, handlerClassName, moduleContext);
    }

    @Test
    public void testUpdateMpfContextForHistory() {
        var msgInternal = getMessage();
        var history = msgInternal.getMpfContextInternal().getMpfHistoryInternal().getHistory();
        history.get(0).setProcessTime(0);
        history.get(0).setPublishTime(0);
        var consumedTime = Instant.now().toEpochMilli();
        history.get(0).setConsumedTime(consumedTime);
        var updateMsgInternal = MessageUtils.updateMPFContextForHistory(msgInternal);
        var historyEntry1 = updateMsgInternal.getMpfContextInternal().getMpfHistoryInternal().getHistory().get(0);
        var historyEntry2 = updateMsgInternal.getMpfContextInternal().getMpfHistoryInternal().getHistory().get(1);
        assertEquals(historyEntry1.getProcessTime(), historyEntry2.getPublishTime() - historyEntry1.getConsumedTime());
    }

    @Test
    public void testPopEmptyStack() {
        var stack = new MPFStackInternal();
        stack.setStack(Collections.emptyList());
        var internalMsg = getMessage();
        internalMsg.getMpfContextInternal().setMpfStackInternal(stack);
        var contextImpl = MessageUtils.buildMpfContext(internalMsg);

        try {
            assertTrue(contextImpl.mpfStack().isEmpty());
            contextImpl.mpfStack().pop();
            fail();
        } catch (StackEmptyException e) {
            assertEquals("Cannot pop on an empty stack", e.getMessage());
        }
    }

    @Test
    public void testPeekEmptyStack() {
        var stack = new MPFStackInternal();
        stack.setStack(Collections.emptyList());
        var internalMsg = getMessage();
        internalMsg.getMpfContextInternal().setMpfStackInternal(stack);
        var contextImpl = MessageUtils.buildMpfContext(internalMsg);

        try {
            assertTrue(contextImpl.mpfStack().isEmpty());
            contextImpl.mpfStack().peek();
            fail();
        } catch (StackEmptyException e) {
            assertEquals("Cannot peek on an empty stack", e.getMessage());
        }
    }

    @Test
    public void testSortStackEntries() {
        var list = new ArrayList<MPFStackEntry>();
        list.add(MPFStackEntryImpl.builder().withSequenceNumber(3).build());
        list.add(MPFStackEntryImpl.builder().withSequenceNumber(1).build());
        list.add(MPFStackEntryImpl.builder().withSequenceNumber(2).build());
        var stack = MPFStackImpl.builder().withStack(list).build();

        assertEquals(3, stack.pop().sequenceNumber());
        assertEquals(2, stack.pop().sequenceNumber());
        assertEquals(1, stack.pop().sequenceNumber());
        assertTrue(stack.isEmpty());
    }

    @Test
    public void testSortHistoryEntries() {
        var list = new ArrayList<MPFHistoryEntry>();
        list.add(MPFHistoryEntryImpl.builder().withSequenceNumber(2).build());
        list.add(MPFHistoryEntryImpl.builder().withSequenceNumber(1).build());
        list.add(MPFHistoryEntryImpl.builder().withSequenceNumber(3).build());
        var history = MPFHistoryImpl.builder().withHistory(list).build();

        assertEquals(1, history.history().get(0).sequenceNumber());
        assertEquals(2, history.history().get(1).sequenceNumber());
        assertEquals(3, history.history().get(2).sequenceNumber());
    }

    @Test
    public void testMessageVersionBumpUp() {
        var msgInternal = getMessage();
        assertEquals(msgInternal.getMpfContextInternal().getVersion(), 1);
        MessageUtils.bumpUpMessageVersion(msgInternal.getMpfContextInternal());
        assertEquals(msgInternal.getMpfContextInternal().getVersion(), 2);
        MessageUtils.bumpUpMessageVersion(msgInternal.getMpfContextInternal());
        MessageUtils.bumpUpMessageVersion(msgInternal.getMpfContextInternal());
        assertEquals(msgInternal.getMpfContextInternal().getVersion(), 4);
    }

    @Test
    public void testTimerPublishFact() {
        HeaderContextV2 contextV2 = new HeaderContextV2()
                .withOwnerId("OwnerPerson")
                .withAppName("TestApp")
                .withAuthzToken("AuthToken");
        HeadersInternalRequestHeaderV2 headersV2 = new HeadersInternalRequestHeaderV2()
                .withContext(contextV2)
                .withLicensePlate("ILOVNY")
                .withLocalizationCode("locale")
                .withDataspace("Spaaaace")
                .withProcessNetworkId("412")
                .withContextualOwner("416")
                .withSpanId("Spinspan")
                .withTraceId("Tracetrack")
                .withStack(new HashMap<>());

        clients = Mockito.mock(TransportClientRx.class);
        eventClient = Mockito.mock(EventClientRx.class);
        context = Mockito.mock(DnpContextRx.class);
        doReturn(clients).when(context).transport();
        doReturn(eventClient).when(clients).events();

        vertx = Mockito.mock(Vertx.class);
        messageClientRx = new MessageClientRxImpl(contextLogger,
                createMockHeadersInternalRequestHeaderV2(),
                moduleContext,
                vertx,
                eventClient, contextReqs);
        spiedMessageClientRx = spy(messageClientRx);
        MessageClientRxImpl messageClientRx = new MessageClientRxImpl(contextLogger,
                createMockHeadersInternalRequestHeaderV2(),
                moduleContext,
                vertx,
                eventClient, contextReqs);
        spiedMessageClientRx = spy(messageClientRx);
        MessageServiceManagerTimerMessagePayloadV1 message = new MessageServiceManagerTimerMessagePayloadV1();

        TimerFactHolder factHolder = new TimerFactHolder(
                spiedMessageClientRx, "type",
                message, "AuthTokenOVERWRITE",
                "licensePlateOVERWRITE",
                "localeOVERWRITE",
                "pnId",
                "contextualOwner",
                "ownerId","{\"id\":\"value\"}", "");

        DNPMessageHeaderInternal headers = MessageUtils.createDNPTimerMessageHeader(headersV2,factHolder);

        assertEquals("AuthTokenOVERWRITE" ,headers.getAuthzToken());
        assertEquals("licensePlateOVERWRITE" ,headers.getLicensePlate());
        assertEquals("localeOVERWRITE" ,headers.getLocalizationCode());
    }

    @Test
    public void testGetPayloadActV2() {
        context = Mockito.mock(DnpContextRx.class);
        initTranslationMocksV2(MPFBaseUtil.createMockActivityRequestMessageInternal(contextLogger),
                context, contextLogger);
        String v1 = "No UiScreen(s) found matching Route: {{route}}.";
        String v2 = "An error occurred getting UiScreen(s) matching Route: \"/somewhere\".";
        initResourceKeysV2(v1, v2);

        String k1 = "i18n.solution.incident.welcomeMessage.i18n";
        String k2 = "i18n.solution.incident.farewellMessage.i18n";
        HelloRequest helloRequest = new HelloRequest();
        helloRequest.setMessage(StringUtils.joinWith(" ", k1, k2));
        String result = MessageUtils.getPayload(contextLogger, helloRequest,"" ,
                java.util.Optional.ofNullable(context.translate()));
        String message = Json.decodeValue(result, HelloRequest.class).getMessage();
        assertThat(message, is(StringUtils.joinWith(" ", v1, v2)));
    }

    @Test
    public void testTranslatePayloadActV2() {
        context = Mockito.mock(DnpContextRx.class);
        initTranslationMocksV2(MPFBaseUtil.createMockActivityRequestMessageInternal(contextLogger),
                context, contextLogger);
        String v1 = "No UiScreen(s) found matching Route: {{route}}.";
        String v2 = "An error occurred getting UiScreen(s) matching Route: \"/somewhere\".";
        initResourceKeysV2(v1, v2);
        String payload = "\"payload\": {\n" +
                "\t\t\"translatedResult\": [\n" +
                "\t\t\t\"i18n.solution.incident.welcomeMessage.i18n\",\n" +
                "\t\t\t\"i18n.solution.incident.farewellMessage.i18n\"\n" +
                "\t\t]\n" +
                "\t}";
        String result = MessageUtils.translatePayloadAct(payload, context.translate());
        String expectedResponse = "\"payload\": {\n" +
                "\t\t\"translatedResult\": [\n" +
                "\t\t\t\"" + StringEscapeUtils.escapeJson(v1) + "\",\n" +
                "\t\t\t\"" + StringEscapeUtils.escapeJson(v2) + "\"\n" +
                "\t\t]\n" +
                "\t}";
        assertThat(result, is(expectedResponse));
    }

    private void initResourceKeysV2(String v1, String v2) {
        String detailedKey1 = "incident.welcomeMessage";
        String detailedKey2 = "incident.farewellMessage";
        com.tracelink.dnp.pojos.resourcemanager.resourcev2
                .LocalizedValueTypeDefinition localizedValueTypeDefinitionv1 = new com.tracelink.dnp.pojos
                .resourcemanager.resourcev2
                .LocalizedValueTypeDefinition()
                .withRequestIdentifier("")
                .withValue(v1)
                .withLanguage("en-US");

        com.tracelink.dnp.pojos.resourcemanager.resourcev2
                .LocalizedValueTypeDefinition localizedValueTypeDefinitionv2 = new com.tracelink.dnp.pojos
                .resourcemanager.resourcev2
                .LocalizedValueTypeDefinition()
                .withRequestIdentifier("")
                .withValue(v2)
                .withLanguage("en-US");

        List<com.tracelink.dnp.pojos.resourcemanager.resourcev2
                .LocalizedValueTypeDefinition> localizedValueTypeDefinitionsv1 = List.of(localizedValueTypeDefinitionv1);
        List<com.tracelink.dnp.pojos.resourcemanager.resourcev2
                .LocalizedValueTypeDefinition> localizedValueTypeDefinitionsv2 = List.of(localizedValueTypeDefinitionv2);

        com.tracelink.dnp.pojos.resourcemanager.resourcev2
                .Data data1 = new com.tracelink.dnp.pojos.resourcemanager.resourcev2
                .Data().withDefaultLanguage("en-US").withLocalizedValues(localizedValueTypeDefinitionsv1);
        com.tracelink.dnp.pojos.resourcemanager.resourcev2
                .Data data2 = new com.tracelink.dnp.pojos.resourcemanager.resourcev2
                .Data().withDefaultLanguage("en-US").withLocalizedValues(localizedValueTypeDefinitionsv2);

        Single<Map<String, String>> allKeysAndValues =
                Single.fromCallable(() -> Map.of(detailedKey1, Json.encode(data1),
                        detailedKey2, Json.encode(data2)));
        doReturn(allKeysAndValues)
                .when(redisClient).rxGetMultiHashFieldValue(anyString(), anyList());
    }

    @Test
    public void testGetPayloadAct() {
        context = Mockito.mock(DnpContextRx.class);
        initTranslationMocks(MPFBaseUtil.createMockActivityRequestMessageInternal(contextLogger),
                context, contextLogger);
        String v1 = "No UiScreen(s) found matching Route: {{route}}.";
        String v2 = "An error occurred getting UiScreen(s) matching Route: \"/somewhere\".";
        initResourceKeys(v1, v2);

        String k1 = "i18n.solution.incident.welcomeMessage.i18n";
        String k2 = "i18n.solution.incident.farewellMessage.i18n";
        HelloRequest helloRequest = new HelloRequest();
        helloRequest.setMessage(StringUtils.joinWith(" ", k1, k2));
        String result = MessageUtils.getPayload(contextLogger, helloRequest,"" ,
                java.util.Optional.ofNullable(context.translate()));
        String message = Json.decodeValue(result, HelloRequest.class).getMessage();
        assertThat(message, is(StringUtils.joinWith(" ", v1, v2)));
    }

    @Test
    public void testTranslatePayloadAct() {
        context = Mockito.mock(DnpContextRx.class);
        initTranslationMocks(MPFBaseUtil.createMockActivityRequestMessageInternal(contextLogger),
                context, contextLogger);
        String v1 = "No UiScreen(s) found matching Route: {{route}}.";
        String v2 = "An error occurred getting UiScreen(s) matching Route: \"/somewhere\".";
        initResourceKeys(v1, v2);
        String payload = "\"payload\": {\n" +
                "\t\t\"translatedResult\": [\n" +
                "\t\t\t\"i18n.solution.incident.welcomeMessage.i18n\",\n" +
                "\t\t\t\"i18n.solution.incident.farewellMessage.i18n\"\n" +
                "\t\t]\n" +
                "\t}";
        String result = MessageUtils.translatePayloadAct(payload, context.translate());
        String expectedResponse = "\"payload\": {\n" +
                "\t\t\"translatedResult\": [\n" +
                "\t\t\t\"" + StringEscapeUtils.escapeJson(v1) + "\",\n" +
                "\t\t\t\"" + StringEscapeUtils.escapeJson(v2) + "\"\n" +
                "\t\t]\n" +
                "\t}";
        assertThat(result, is(expectedResponse));
    }

    private void initResourceKeys(String v1, String v2) {
        String detailedKey1 = "incident.welcomeMessage";
        String detailedKey2 = "incident.farewellMessage";
        LocalizedValueTypeDefinition localizedValueTypeDefinitionv1 = new LocalizedValueTypeDefinition()
                .withRequestIdentifier("")
                .withIsDefault(true)
                .withValue(v1)
                .withLanguage("en-US")
                .withIsRef(false);

        LocalizedValueTypeDefinition localizedValueTypeDefinitionv2 = new LocalizedValueTypeDefinition()
                .withRequestIdentifier("")
                .withIsDefault(true)
                .withValue(v2)
                .withLanguage("en-US")
                .withIsRef(false);

        List<LocalizedValueTypeDefinition> localizedValueTypeDefinitionsv1 = List.of(localizedValueTypeDefinitionv1);
        List<LocalizedValueTypeDefinition> localizedValueTypeDefinitionsv2 = List.of(localizedValueTypeDefinitionv2);

        Data data1 = new Data().withLocalizedValues(localizedValueTypeDefinitionsv1);
        Data data2 = new Data().withLocalizedValues(localizedValueTypeDefinitionsv2);

        Single<Map<String, String>> allKeysAndValues =
                Single.fromCallable(() -> Map.of(detailedKey1, Json.encode(data1),
                        detailedKey2, Json.encode(data2)));
        doReturn(allKeysAndValues)
                .when(redisClient).rxGetMultiHashFieldValue(anyString(), anyList());
    }

    @Test
    public void testS3Censor(){
        String censoredToken = MessageUtils.censorAuthZToken("\"contextualOwner\":\"27c47d4d-23bc-4afe-aad5-ee5fa4bd7f11\",\"authzToken\":\"eyJhbGciOiJFUzI1NiJ9.eyJVc2VyIjp7ImlkIjoiMGEzMzgzZDAtZjliMC0xMWVhLThlNTYtMDI0MmFjMTEwMDE1IiwiZW1haWwiOiJrY2hpdGFsZSthZG1pbkB0cmFjZWxpbmsuY29tIiwiZ2l2ZW5OYW1lIjoiS2V0YWtpIiwic3VybmFtZSI6IkNoaXRhbGUiLCJhY3RpdmUiOnRydWV9LCJDb21wYW55TWVtYmVyc2hpcHMiOlt7Im5hbWUiOiJQUk9NRVRIRVVTX0FQUExJQ0FUSU9OIiwibmV0d29ya05vZGVJZCI6ImNmN2NjN2Q5LTg1MzgtNGZkOC1iMjg3LTQyYzAxZWZlMGQ0NiJ9XSwiQXBwbGljYXRpb25NZW1iZXJzaGlwcyI6W10sIlByb2Nlc3NOZXR3b3JrTWVtYmVyc2hpcHMiOltdfQ._7xjL1ziyUL_QU3TmTIgMadtVpYaushBH94osHZSi4nsE0OiXM3OrXBJo8TJzoDQ4KB8W9OGnUVOtJt6c2qB1w\",\"spanId\":null,");
        assertEquals(censoredToken, "\"contextualOwner\":\"27c47d4d-23bc-4afe-aad5-ee5fa4bd7f11\",\"authzToken\":\"[CENSORED]\",\"spanId\":null,");
    }

    private void verifyStackEntry(MPFStackEntry stackEntry) {
        assertEquals(MESSAGE_TYPE_1, stackEntry.inputMessgeType());
        assertEquals(MESSAGE_SERVICE, stackEntry.returnMessageService());
        assertEquals(RESPONSE, stackEntry.messageClass());
        assertEquals(SEQUENCE_NUMBER, stackEntry.sequenceNumber());
    }

    private List<MPFStackEntryInternal> getStackEntries() {
        var list = new ArrayList<MPFStackEntryInternal>();
        var stackEntry = new MPFStackEntryInternal();
        stackEntry.setInputMessgeType(MESSAGE_TYPE_1);
        stackEntry.setMessageClass(RESPONSE);
        stackEntry.setReturnMessageService(MESSAGE_SERVICE);
        stackEntry.setSequenceNumber(SEQUENCE_NUMBER);
        list.add(stackEntry);
        return list;
    }

    private MPFStackInternal getStack() {
        var stack = new MPFStackInternal();
        stack.setStack(getStackEntries());
        return stack;
    }

    private List<MPFHistoryEntryInternal> getHistoryEntries() {
        var list = new ArrayList<MPFHistoryEntryInternal>();
        var entry = new MPFHistoryEntryInternal();
        entry.setConsumedTime(CONSUMED_TIME);
        entry.setProcessTime(PROCESS_TIME);
        entry.setPublishTime(PUBLISH_TIME);
        entry.setSequenceNumber(SEQUENCE_NUMBER);
        entry.setMpfHeader(getHeader());
        list.add(entry);
        return list;
    }

    private MPFHistoryInternal getHistory() {
        var history = new MPFHistoryInternal();
        history.setHistory(getHistoryEntries());
        return history;
    }

    private MPFHeaderInternal getHeader() {
        var header = new MPFHeaderInternal();
        header.setDestinationMessageService(MESSAGE_SERVICE);
        header.setInputMessageType(MESSAGE_TYPE_1);
        header.setMessageClass(REQUEST);
        header.setMessageKeyId(KEY_ID);
        header.setNeedSkip(false);
        header.setPayloadSchemaName(TEST_SCHEMA);
        return header;
    }

    private DNPMessageHeaderInternal getMessageHeader() {
        DNPMessageHeaderInternal messageHeader = new DNPMessageHeaderInternal();
        messageHeader.setPublishingAppName("test-app");
        return messageHeader;
    }

    private MPFContextInternal getContext() {
        var context = new MPFContextInternal();
        context.setMessageProcessingId(MPF_ID_1);
        context.setMpfHistoryInternal(getHistory());
        context.setMpfStackInternal(getStack());
        return context;
    }

    private MessageInternal getMessage() {
        var msg = new MessageInternal();
        msg.setMpfContextInternal(getContext());

        var header = getHeader();
        header.setInputMessageType(MESSAGE_TYPE_2);
        msg.setMpfHeaderInternal(header);

        msg.setDnpMessageHeaderInternal(getMessageHeader());
        return msg;
    }
}
