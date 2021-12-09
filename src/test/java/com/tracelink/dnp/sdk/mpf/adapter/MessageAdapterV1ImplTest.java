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
import com.tracelink.dnp.api.context.rx.DnpContextRx;
import com.tracelink.dnp.api.handlers.messages.rx.TLDeciderMessageHandlerRx;
import com.tracelink.dnp.api.messages.TLDeciderMessage;
import com.tracelink.dnp.api.messages.TLDeciderMessageReturn;
import com.tracelink.dnp.api.messages.TLDeciderMessageReturnSuccess;
import com.tracelink.dnp.api.messages.TLEndProcessingMessage;
import com.tracelink.dnp.api.messages.TLFactMessage;
import com.tracelink.dnp.pojos.applicationmanager.fetchappmessageinforesponsev1.ApplicationManagerFetchAppMessageInfoResponseV1;
import com.tracelink.dnp.pojos.headers.internalrequestheaderv2.HeadersInternalRequestHeaderV2;
import com.tracelink.dnp.sdk.MPFContextReqsCarrier;
import com.tracelink.dnp.sdk.authzclient.TLAuthzClient;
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
import com.tracelink.dnp.sdk.mpf.message.MPFPayloadBase;
import com.tracelink.dnp.sdk.mpf.message.v1.MPFIntermediateMessage;
import com.tracelink.dnp.sdk.mpf.message.v1.MPFKafkaMessageInternal;
import com.tracelink.dnp.sdk.mpf.message.v1.MessageInternal;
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
import static com.tracelink.dnp.sdk.mpf.utils.MPFBaseUtil.createMockDeciderMessageInternal;
import static com.tracelink.dnp.sdk.mpf.utils.MPFBaseUtil.getMockDefaultConfigMap;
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
@PrepareForTest({MPFS3Helper.class, MessageAdapterV1Impl.class,
        ClassLoader.class, TLAuthzTokenFactory.class,
        TLAuthzClient.class,
        PrefixLookupManagerVertex.class, VaultKeyLoader.class,
        KafkaOutboundMessageWrapper.class})
public class MessageAdapterV1ImplTest extends MPFTestBaseHelper {

    private static final String PREFIX = "prefix";

    private static ModuleContext moduleContext;
    private static ContextLogger contextLogger;
    private static MPFS3Helper mpfs3HelperImpl;

    private static Vertx vertx;
    private static PrefixLookupManagerVertex prefixLookupManager;
    private static TLAuthzTokenFactory tlAuthzTokenFactory;
    private static TLAuthzClient tlAuthzClient;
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
        protected Single<TLDeciderMessageReturnSuccess> handleMessage(MPFIntermediateMessage intermediateMessage) {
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

        DnpMessageProcessorV1Builder messageProcessorBuilder = new DnpMessageProcessorV1Builder()
                .withVertx(vertx)
                .withModuleConfig(new JsonObject(moduleContext.getConfigMap()))
                .withModuleContext(moduleContext)
                .withMessageHandler(new TLDeciderTest())
                .withLicensePlate(LICENSE_PLATE);
        messageInternal = createMockDeciderMessageInternal(contextLogger);
        dnpBaseDeciderProcessor1 =
                spy(new DeciderTestProcessorV1(messageProcessorBuilder,
                        PREFIX + DECIDER_MESSAGE_SERVICE + MPF_DELIMITER + DECIDER_MESSAGE_TYPE));
        doReturn(Single.just(Arrays.asList(messageInternal))).when(dnpBaseDeciderProcessor1)
                .processMessage(any(MPFPayloadBase.class));

        contextLogger = spy(UnitTestUtils.createUnitTestLogger(getClass()));

        tlAuthzClient = mock(TLAuthzClient.class);

        mockStatic(TLAuthzClient.class);
        whenNew(TLAuthzClient.class).withAnyArguments().thenReturn(tlAuthzClient);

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
        spiedMessageAdapter.uploadToS3(List.of(messageInternal))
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
        spiedMessageAdapter.uploadToS3(List.of(messageInternal))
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

        verify(dnpBaseDeciderProcessor1).processMessage(any(MPFPayloadBase.class));
    }

    @Test
    public void testInitFromMessage() {
        spiedMessageAdapter.createAdapter(vertx, kafkaMessageInternal,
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

        spiedMessageAdapter.createAdapter(vertx, kafkaMessageInternal,
                        moduleContext, contextLogger, contextReqs)
                .test()
                .awaitCount(1)
                .assertResult(spiedMessageAdapter);

        verify(mpfs3HelperImpl, atLeastOnce())
                .getMPFMessageFromS3(anyString(), any(HeadersInternalRequestHeaderV2.class),
                        any(MPFContextReqsCarrier.class), any(DNPMessageHeaderInternal.class));
    }

    private String getS3IdForMessage() {
        return MessageUtils.generateS3ObjectId(
                messageInternal.getMpfContextInternal().getMessageProcessingId(),
                messageInternal.getMpfContextInternal().getVersion());
    }
}