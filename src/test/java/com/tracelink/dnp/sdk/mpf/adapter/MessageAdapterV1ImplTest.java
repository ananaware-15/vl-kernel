/*
 *  Copyright (C) 2021. TraceLink Inc.
 *  All rights reserved.
 *  www.tracelink.com
 */

package com.tracelink.dnp.sdk.mpf.adapter;

import com.tracelink.dnp.adminutils.test.UnitTestUtils;
import com.tracelink.dnp.api.TLObject;
import com.tracelink.dnp.api.annotation.TLMessageHandler;
import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.api.context.messages.MPFContext;
import com.tracelink.dnp.api.context.messages.MPFMessageClass;
import com.tracelink.dnp.api.context.messages.MPFStackEntry;
import com.tracelink.dnp.api.context.rx.DnpContextRx;
import com.tracelink.dnp.api.exceptions.MPFBadRequestException;
import com.tracelink.dnp.api.handlers.messages.rx.TLDeciderMessageHandlerRx;
import com.tracelink.dnp.api.messages.TLDeciderMessage;
import com.tracelink.dnp.api.messages.TLDeciderMessageReturn;
import com.tracelink.dnp.api.messages.TLDeciderMessageReturnSuccess;
import com.tracelink.dnp.api.messages.TLEndProcessingMessage;
import com.tracelink.dnp.api.messages.TLFactMessage;
import com.tracelink.dnp.pojos.applicationmanager.fetchappmessageinforesponsev1.ApplicationManagerFetchAppMessageInfoResponseV1;
import com.tracelink.dnp.pojos.headers.internalrequestheaderv2.HeadersInternalRequestHeaderV2;
import com.tracelink.dnp.sdk.MPFContextReqsCarrier;
import com.tracelink.dnp.sdk.authzclient.VaultKeyLoader;
import com.tracelink.dnp.sdk.authzclient.opa.PolicyVerifier;
import com.tracelink.dnp.sdk.authzclient.token.TLAuthzTokenClient;
import com.tracelink.dnp.sdk.authzclient.token.TLAuthzTokenFactory;
import com.tracelink.dnp.sdk.context.DnpContextBuilder;
import com.tracelink.dnp.sdk.context.MPFTestBaseHelper;
import com.tracelink.dnp.sdk.context.ModuleContext;
import com.tracelink.dnp.sdk.handlers.messages.v1.DnpBaseDeciderProcessorV1;
import com.tracelink.dnp.sdk.handlers.messages.v1.DnpMessageProcessorV1Builder;
import com.tracelink.dnp.sdk.handlers.messages.v1.rx.DnpDeciderProcessorRxV1;
import com.tracelink.dnp.sdk.models.HelloResponse;
import com.tracelink.dnp.sdk.mpf.message.DNPMessageHeaderInternal;
import com.tracelink.dnp.sdk.mpf.message.KafkaOutboundMessageWrapper;
import com.tracelink.dnp.sdk.mpf.message.MPFIntermediateMessageBase;
import com.tracelink.dnp.sdk.mpf.message.v1.MPFContextInternal;
import com.tracelink.dnp.sdk.mpf.message.v1.history.MPFHistoryEntryInternal;
import com.tracelink.dnp.sdk.mpf.message.v1.history.MPFHistoryInternal;
import com.tracelink.dnp.sdk.mpf.message.v1.stack.MPFStackEntryInternal;
import com.tracelink.dnp.sdk.mpf.message.v1.stack.MPFStackInternal;
import com.tracelink.dnp.sdk.mpf.message.v1.MPFHeaderInternal;
import com.tracelink.dnp.sdk.mpf.message.v1.MPFIntermediateMessageV1;
import com.tracelink.dnp.sdk.mpf.message.v1.MPFKafkaMessageInternal;
import com.tracelink.dnp.sdk.mpf.message.v1.MessageInternal;
import com.tracelink.dnp.sdk.mpf.message.v2.MPFIntermediateMessageV2;
import com.tracelink.dnp.sdk.mpf.utils.MPFErrorHandlingUtil;
import com.tracelink.dnp.sdk.mpf.utils.MPFS3Helper;
import com.tracelink.dnp.sdk.mpf.utils.MessageUtils;
import com.tracelink.dnp.sdk.prefixlookup.PrefixLookupManagerVertex;
import com.tracelink.dnp.sdk.utils.ContextPoolHelper;
import com.tracelink.dnp.utils.parser.JsonObject;

import org.apache.commons.lang3.tuple.Pair;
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

import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Map;

import io.reactivex.Single;
import io.vertx.core.json.Json;
import io.vertx.reactivex.core.Vertx;

import static com.tracelink.dnp.sdk.mpf.utils.MPFBaseUtil.DECIDER_MESSAGE_SERVICE;
import static com.tracelink.dnp.sdk.mpf.utils.MPFBaseUtil.DECIDER_MESSAGE_TYPE;
import static com.tracelink.dnp.sdk.mpf.utils.MPFBaseUtil.FACT_MESSAGE_TYPE;
import static com.tracelink.dnp.sdk.mpf.utils.MPFBaseUtil.LICENSE_PLATE;
import static com.tracelink.dnp.sdk.mpf.utils.MPFBaseUtil.MPF_DELIMITER;
import static com.tracelink.dnp.sdk.mpf.utils.MPFBaseUtil.createMockDeciderMPFKafkaMessageInternal;
import static com.tracelink.dnp.sdk.mpf.utils.MPFBaseUtil.createMockDeciderMessage;
import static com.tracelink.dnp.sdk.mpf.utils.MPFBaseUtil.createMockDeciderMessageInternal;
import static com.tracelink.dnp.sdk.mpf.utils.MPFBaseUtil.getMockDefaultConfigMap;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertNotNull;
import static org.junit.Assert.assertTrue;
import static org.junit.Assert.fail;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyBoolean;
import static org.mockito.ArgumentMatchers.anyInt;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.atLeastOnce;
import static org.mockito.Mockito.doReturn;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.spy;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;
import static org.powermock.api.mockito.PowerMockito.mockStatic;
import static org.powermock.api.mockito.PowerMockito.whenNew;

/**
 * Test class for MessageAdapterV1.
 * <p>
 * Create 04NOV2021
 *
 * @author alyman
 */
@RunWith(PowerMockRunner.class)
@PowerMockRunnerDelegate(BlockJUnit4ClassRunner.class)
@PowerMockIgnore({"javax.management.*", "javax.net.ssl.*", "javax.crypto.*", "javax.security.*",
        "javax.xml.*", "com.sun.org.apache.xerces.*", "javax.xml.*", "org.xml.*"})
@PrepareForTest({MPFS3Helper.class, MessageAdapterV1Impl.class, ClassLoader.class, TLAuthzTokenFactory.class,
        PrefixLookupManagerVertex.class, VaultKeyLoader.class, KafkaOutboundMessageWrapper.class})
public class MessageAdapterV1ImplTest extends MPFTestBaseHelper {

    private static final String PREFIX = "prefix";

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

    private static ModuleContext moduleContext;
    private static ContextLogger contextLogger;
    private static MPFS3Helper mpfs3HelperImpl;

    private static Vertx vertx;
    private static PrefixLookupManagerVertex prefixLookupManager;
    private static TLAuthzTokenFactory tlAuthzTokenFactory;
    private static TLAuthzTokenClient tlAuthzTokenClient;

    private MessageInternal messageInternal;
    private static MessageAdapterV1Impl messageAdapterV1Impl;
    private static MessageAdapterV1Impl spiedMessageAdapter;
    private DnpBaseDeciderProcessorV1 dnpBaseDeciderProcessor1;
    private static MPFContextReqsCarrier contextReqs;
    private MPFKafkaMessageInternal kafkaMessageInternal;

    private static ClassLoader classLoader;

    @TLMessageHandler(
            messageType = "app1:decider-message-type:v1",
            messageService = "app1:decider-message-service:v1"
    )
    public static class TLDeciderTest extends TLDeciderMessageHandlerRx {

        @Override
        public Single<TLDeciderMessageReturn> processMessage(DnpContextRx dnpContextRx, MPFContext mpfContext,
                                                             TLObject payload) {
            System.out.println("processMessage.");
            return null;
        }
    }

    public static class DeciderTestProcessorV1 extends DnpDeciderProcessorRxV1 {

        String name;

        public DeciderTestProcessorV1(DnpMessageProcessorV1Builder messageProcessorBuilder, String name) {
            super(messageProcessorBuilder);
            this.name = name;
        }

        @Override
        protected Single<TLDeciderMessageReturnSuccess> handleMessage(MPFIntermediateMessageV1 intermediateMessage) {
            TLFactMessage factMessage = new TLFactMessage();
            factMessage.setMessageType(FACT_MESSAGE_TYPE);
            factMessage.setPayload(new HelloResponse());
            List<TLFactMessage> facts = new ArrayList<>();
            facts.add(factMessage);
            TLDeciderMessage deciderMessage = new TLEndProcessingMessage();
            deciderMessage.setMessageType(DECIDER_MESSAGE_TYPE);
            deciderMessage.setMessageService(DECIDER_MESSAGE_SERVICE);
            deciderMessage.setPayload(new HelloResponse());
            TLDeciderMessageReturnSuccess deciderMessageReturn = new TLDeciderMessageReturnSuccess();
            deciderMessageReturn.setFacts(facts);
            deciderMessageReturn.setDeciderMessage(deciderMessage);
            return Single.just(deciderMessageReturn);
        }

        @Override
        public String getName() {
            return name;
        }

        @Override
        public String getFQN() {
            return name;
        }
    }

    @BeforeClass
    public static void before() {
        System.out.println("*************************************************************");
        System.out.println(String.format("**** Begin Test %s", MessageAdapterV1ImplTest.class));
        System.out.println("**** Any warning and errors after this point are expected");
        System.out.println("*************************************************************");
    }

    @AfterClass
    public static void after() {
        System.out.println("*************************************************************");
        System.out.println(String.format("**** End Test %s", MessageAdapterV1ImplTest.class));
        System.out.println("*************************************************************");
    }

    @Before
    public void beforeEach() throws Exception {
        init();

        vertx = Vertx.vertx();
        classLoader = mock(ClassLoader.class);
        Class clazz = ApplicationManagerFetchAppMessageInfoResponseV1.class;
        PowerMockito.when(classLoader.loadClass(anyString())).thenReturn(clazz);

        io.vertx.core.json.JsonObject config = new io.vertx.core.json.JsonObject(getMockDefaultConfigMap());
        moduleContext = ModuleContext.builder(config).withModuleClassLoader(classLoader).build();

        TLDeciderTest handler = new TLDeciderTest();
        DnpMessageProcessorV1Builder messageProcessorBuilder =
                (DnpMessageProcessorV1Builder) new DnpMessageProcessorV1Builder()
                        .withMessageHandler(handler)
                        .withVertx(vertx)
                        .withModuleConfig(new JsonObject(moduleContext.getConfigMap()))
                        .withModuleContext(moduleContext)
                        .withLicensePlate(LICENSE_PLATE)
                        .withScanRecord(createScanRecord(handler));
        messageInternal = createMockDeciderMessageInternal(contextLogger);
        dnpBaseDeciderProcessor1 =
                spy(new DeciderTestProcessorV1(messageProcessorBuilder,
                        PREFIX + DECIDER_MESSAGE_SERVICE + MPF_DELIMITER + DECIDER_MESSAGE_TYPE));
        doReturn(Single.just(List.of(messageInternal))).when(dnpBaseDeciderProcessor1)
                .processMessage(any(MPFIntermediateMessageBase.class));

        contextLogger = spy(UnitTestUtils.createUnitTestLogger(getClass()));

        tlAuthzTokenClient = mock(TLAuthzTokenClient.class);
        when(tlAuthzTokenClient.initialize(anyString())).thenReturn(Single.just(tlAuthzTokenClient));

        tlAuthzTokenFactory = mock(TLAuthzTokenFactory.class);
        when(tlAuthzTokenFactory.getTokenClient(any(DnpContextBuilder.class)))
                .thenReturn(Single.just(tlAuthzTokenClient));

        mockStatic(TLAuthzTokenFactory.class);
        when(TLAuthzTokenFactory.getInstance()).thenReturn(tlAuthzTokenFactory);

        prefixLookupManager = mock(PrefixLookupManagerVertex.class);
        when(prefixLookupManager.getMsgHandlerPrefix(anyString(), anyString(), anyString(),
                anyString(), anyBoolean())).thenReturn(
                Single.just(Pair.of("ownerId", PREFIX)));

        mpfs3HelperImpl = mock(MPFS3Helper.class);
        kafkaMessageInternal = createMockDeciderMPFKafkaMessageInternal(contextLogger);

        when(mpfs3HelperImpl.saveMPFMessageToS3(anyString(), any(DNPMessageHeaderInternal.class),
                anyString(), anyInt(), any(HeadersInternalRequestHeaderV2.class), any(MPFContextReqsCarrier.class)))
                .thenReturn(Single.just(getS3IdForMessage()));
        when(mpfs3HelperImpl.getMPFMessageFromS3(anyString(), any(HeadersInternalRequestHeaderV2.class),
                any(MPFContextReqsCarrier.class), any(DNPMessageHeaderInternal.class)))
                .thenReturn(Single.just(Json.encode(messageInternal)));

        mockStatic(MPFS3Helper.class);
        whenNew(MPFS3Helper.class).withAnyArguments().thenReturn(mpfs3HelperImpl);

        contextReqs = new MPFContextReqsCarrier(mock(VaultKeyLoader.class), prefixLookupManager,
                mock(PolicyVerifier.class), ContextPoolHelper::getGraalContextPoolForHandler);

        messageAdapterV1Impl = (MessageAdapterV1Impl) MessageAdapterV1Impl.createAdapter(vertx, kafkaMessageInternal,
                moduleContext, contextLogger, contextReqs).blockingGet();
        spiedMessageAdapter = spy(messageAdapterV1Impl);

        whenNew(MessageAdapterV1Impl.class).withAnyArguments().thenReturn(spiedMessageAdapter);
    }

    @Test
    public void testUploadToS3Success() {
        spiedMessageAdapter.uploadMessagesToS3(List.of(messageInternal))
                .test()
                .awaitCount(1)
                .assertResult(Map.of(getS3IdForMessage(), messageInternal));

        verify(mpfs3HelperImpl, never())
                .getMPFMessageFromS3(anyString(), any(HeadersInternalRequestHeaderV2.class),
                        any(MPFContextReqsCarrier.class), any(DNPMessageHeaderInternal.class));
        verify(mpfs3HelperImpl, atLeastOnce()).saveMPFMessageToS3(anyString(), any(DNPMessageHeaderInternal.class),
                anyString(), anyInt(), any(HeadersInternalRequestHeaderV2.class), any(MPFContextReqsCarrier.class));
    }

    @Test
    public void testUploadToS3ErrorMessageType() {
        messageInternal.getMpfHeaderInternal()
                .setInputMessageType(MPFErrorHandlingUtil.getErrorMessageTypeFQN(moduleContext.getAppName()));
        spiedMessageAdapter.uploadMessagesToS3(List.of(messageInternal))
                .test()
                .awaitCount(1)
                .assertResult(Map.of(getS3IdForMessage(), messageInternal));

        verify(mpfs3HelperImpl, never())
                .getMPFMessageFromS3(anyString(), any(HeadersInternalRequestHeaderV2.class),
                        any(MPFContextReqsCarrier.class), any(DNPMessageHeaderInternal.class));
        verify(mpfs3HelperImpl, never()).saveMPFMessageToS3(anyString(), any(DNPMessageHeaderInternal.class),
                anyString(), anyInt(), any(HeadersInternalRequestHeaderV2.class), any(MPFContextReqsCarrier.class));
    }

    @Test
    public void testProcessMessage() {
        messageInternal.getMpfHeaderInternal()
                .setInputMessageType(MPFErrorHandlingUtil.getErrorMessageTypeFQN(moduleContext.getAppName()));
        spiedMessageAdapter.processMessage(messageInternal, dnpBaseDeciderProcessor1)
                .test()
                .awaitCount(1)
                .assertResult(Arrays.asList(messageInternal));

        verify(dnpBaseDeciderProcessor1).processMessage(any(MPFIntermediateMessageBase.class));
    }

    @Test
    public void testErrorV2Message() {
        spiedMessageAdapter.processMessage(createMockDeciderMessage(contextLogger), dnpBaseDeciderProcessor1)
                .test()
                .assertError(MPFBadRequestException.class)
                .assertErrorMessage("V1 Message handler invoked with a non-V1 message."
                        + " Message handler FQN is " + "prefixapp-name:decider-service:v1:app-name:decider:v1"
                        + ", incoming message type is " + "app-name:decider:v1");
    }

    @Test
    public void testInitFromMessage() {
        MessageAdapterV1Impl.createAdapter(vertx, kafkaMessageInternal,
                        moduleContext, contextLogger, contextReqs)
                .test()
                .awaitCount(1)
                .assertResult(spiedMessageAdapter);

        verify(mpfs3HelperImpl, never())
                .getMPFMessageFromS3(anyString(), any(HeadersInternalRequestHeaderV2.class),
                        any(MPFContextReqsCarrier.class), any(DNPMessageHeaderInternal.class));
    }

    @Test
    public void testInitFromS3() {
        kafkaMessageInternal.setPayload(null);
        kafkaMessageInternal.setMpfContextInternal(null);
        messageAdapterV1Impl = (MessageAdapterV1Impl) MessageAdapterV1Impl.createAdapter(vertx, kafkaMessageInternal,
                moduleContext, contextLogger, contextReqs).blockingGet();
        spiedMessageAdapter = spy(messageAdapterV1Impl);
        try {
            whenNew(MessageAdapterV1Impl.class).withAnyArguments().thenReturn(spiedMessageAdapter);
        } catch (Exception ex) {
            fail();
        }

        MessageAdapterV1Impl.createAdapter(vertx, kafkaMessageInternal,
                        moduleContext, contextLogger, contextReqs)
                .test()
                .awaitCount(1)
                .assertResult(spiedMessageAdapter);

        verify(mpfs3HelperImpl, atLeastOnce())
                .getMPFMessageFromS3(anyString(), any(HeadersInternalRequestHeaderV2.class),
                        any(MPFContextReqsCarrier.class), any(DNPMessageHeaderInternal.class));
    }

    @Test
    public void testBuildMpfContext() {
        var contextImpl = MessageAdapterV1Impl.buildMpfContext(getMessage());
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
        assertEquals(MPFMessageClass.ACTIVITY_REQUEST, historyHeader.messageClass());
        assertFalse(contextImpl.mpfStack().isEmpty());

        var stackEntry = contextImpl.mpfStack().peek();
        verifyStackEntry(stackEntry);
        assertFalse(contextImpl.mpfStack().isEmpty());

        stackEntry = contextImpl.mpfStack().pop();
        verifyStackEntry(stackEntry);
        assertTrue(contextImpl.mpfStack().isEmpty());
    }

    /*************************
     * Util methods
     *************************/

    private String getS3IdForMessage() {
        return MessageUtils.generateS3ObjectId(
                messageInternal.getMpfContextInternal().getMessageProcessingId(),
                messageInternal.getMpfContextInternal().getVersion());
    }

    private void verifyStackEntry(MPFStackEntry stackEntry) {
        assertEquals(MESSAGE_TYPE_1, stackEntry.inputMessgeType());
        assertEquals(MESSAGE_SERVICE, stackEntry.returnMessageService());
        assertEquals(MPFMessageClass.ACTIVITY_RESPONSE, stackEntry.messageClass());
        assertEquals(SEQUENCE_NUMBER, stackEntry.sequenceNumber());
    }

    private List<MPFStackEntryInternal> getStackEntries() {
        var list = new ArrayList<MPFStackEntryInternal>();
        var stackEntry = new MPFStackEntryInternal();
        stackEntry.setInputMessgeType(MESSAGE_TYPE_1);
        stackEntry.setMessageClass(MPFMessageClass.ACTIVITY_RESPONSE);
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
        header.setMessageClass(MPFMessageClass.ACTIVITY_REQUEST);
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