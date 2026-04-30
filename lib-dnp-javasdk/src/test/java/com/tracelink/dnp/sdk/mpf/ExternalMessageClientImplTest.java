package com.tracelink.dnp.sdk.mpf;

import com.tracelink.dnp.adminutils.FactGeneratorUtils;
import com.tracelink.dnp.adminutils.TimerFactHolder;
import com.tracelink.dnp.adminutils.TimerRequestHolder;
import com.tracelink.dnp.adminutils.authorization.exception.TokenValidationException;
import com.tracelink.dnp.adminutils.mpf.AdminMessageOptions;
import com.tracelink.dnp.adminutils.mpf.ExternalMessageClient;
import com.tracelink.dnp.adminutils.mpf.message.MPFMessageState;
import com.tracelink.dnp.adminutils.mpf.message.Message;
import com.tracelink.dnp.api.TLObject;
import com.tracelink.dnp.api.context.headers.EventHeaders;
import com.tracelink.dnp.api.context.headers.Headers;
import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.api.context.messages.MPFMessageClass;
import com.tracelink.dnp.api.context.rx.DnpContextRx;
import com.tracelink.dnp.api.context.transport.rx.EventClientRx;
import com.tracelink.dnp.api.context.transport.rx.TransportClientRx;
import com.tracelink.dnp.api.context.worldview.rx.S3ClientRx;
import com.tracelink.dnp.api.context.worldview.rx.WorldviewClientRx;
import com.tracelink.dnp.api.context.worldview.tldb.S3TypeEnum;
import com.tracelink.dnp.api.exceptions.BadRequestException;
import com.tracelink.dnp.api.exceptions.RetryableException;
import com.tracelink.dnp.api.messages.v2.payload.MessageError;
import com.tracelink.dnp.api.messages.v2.payload.MessageOptions;
import com.tracelink.dnp.pojos.forwarding.outboundmpfmessagev1.Data;
import com.tracelink.dnp.pojos.forwarding.outboundmpfmessagev1.ForwardingOutboundMpfMessageV1;
import com.tracelink.dnp.pojos.headers.HeaderContextV2;
import com.tracelink.dnp.pojos.headers.internalrequestheaderv2.HeadersInternalRequestHeaderV2;
import com.tracelink.dnp.pojos.mpfdlqmanager.markmessageaspoisonv1.MessageProcessingIdOwnerIdTypeDefinition;
import com.tracelink.dnp.routemanager.prefixlookup.PrefixLookupManager;
import com.tracelink.dnp.sdk.MPFContextReqsCarrier;
import com.tracelink.dnp.sdk.authzclient.TestVaultKeyLoaderProvider;
import com.tracelink.dnp.sdk.authzclient.VaultKeyLoader;
import com.tracelink.dnp.sdk.authzclient.opa.PolicyVerifier;
import com.tracelink.dnp.sdk.authzclient.token.TLAuthzTokenClient;
import com.tracelink.dnp.sdk.authzclient.token.TLAuthzTokenFactory;
import com.tracelink.dnp.sdk.config.MPFConfigRetriever;
import com.tracelink.dnp.sdk.context.ContextTestHelper;
import com.tracelink.dnp.sdk.context.DnpContextBuilder;
import com.tracelink.dnp.sdk.context.ModuleContext;
import com.tracelink.dnp.sdk.context.transport.rx.MessageClientRxImpl;
import com.tracelink.dnp.sdk.mpf.utils.MPFBaseUtil;
import com.tracelink.dnp.sdk.smclient.rx.VaultKeyLoaderFactory;
import com.tracelink.dnp.sdk.utils.GlobalConstants;
import com.tracelink.dnp.sdk.utils.TestUtils;
import io.reactivex.Completable;
import io.reactivex.Maybe;
import io.reactivex.Single;
import io.vertx.core.json.Json;
import org.apache.commons.lang3.NotImplementedException;
import org.apache.commons.lang3.tuple.Pair;
import org.junit.AfterClass;
import org.junit.Before;
import org.junit.BeforeClass;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.junit.runners.BlockJUnit4ClassRunner;
import org.mockito.ArgumentCaptor;
import org.mockito.Mockito;
import org.powermock.api.mockito.PowerMockito;
import org.powermock.core.classloader.annotations.PowerMockIgnore;
import org.powermock.core.classloader.annotations.PrepareForTest;
import org.powermock.modules.junit4.PowerMockRunner;
import org.powermock.modules.junit4.PowerMockRunnerDelegate;
import org.powermock.reflect.Whitebox;

import java.util.List;
import java.util.Map;
import java.util.stream.Collectors;

import static com.tracelink.dnp.sdk.mpf.utils.MPFBaseUtil.CURRENT_TL_REGION;
import static com.tracelink.dnp.sdk.mpf.utils.MPFBaseUtil.DECIDER_MESSAGE_SERVICE;
import static com.tracelink.dnp.sdk.mpf.utils.MPFBaseUtil.DECIDER_MESSAGE_TYPE;
import static com.tracelink.dnp.sdk.mpf.utils.MPFBaseUtil.FACT_MESSAGE_TYPE;
import static com.tracelink.dnp.sdk.utils.GlobalConstants.DNP_RUNTIME_APP_NAME;
import static com.tracelink.dnp.sdk.utils.GlobalConstants.DNP_RUNTIME_MODULE_NAME;
import static com.tracelink.dnp.utils.DnpUtils.uuid;
import static org.hamcrest.MatcherAssert.assertThat;
import static org.hamcrest.Matchers.is;
import static org.hamcrest.Matchers.notNullValue;
import static org.hamcrest.Matchers.nullValue;
import static org.junit.Assert.assertEquals;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;
import static org.powermock.api.mockito.PowerMockito.mockStatic;

@RunWith(PowerMockRunner.class)
@PowerMockRunnerDelegate(BlockJUnit4ClassRunner.class)
@PowerMockIgnore({"com.sun.org.apache.xerces.*", "javax.xml.*", "org.xml.*", "javax.management.*", "javax.net.ssl.*"})
@PrepareForTest({VaultKeyLoaderFactory.class, ExternalMessageClientImpl.class, TLAuthzTokenFactory.class})
public class ExternalMessageClientImplTest extends ContextTestHelper {
    private DnpContextRx dnpContextRx;
    private S3ClientRx s3ClientRx;
    private EventClientRx eventClientRx;
    private MessageClientRxImpl messageClientRx;
    private Message message;
    protected static MPFConfigRetriever mpfConfigRetriever;

    @BeforeClass
    public static void beforeAll() {
        System.out.println("*************************************************************");
        System.out.println("**** Begin Test " + ExternalMessageClientImplTest.class.getSimpleName());
        System.out.println("**** Any warning and errors after this point are expected");
        System.out.println("*************************************************************");

        TestUtils.setupMicrometerMetrics();
        System.setProperty("local", "true");
    }

    @AfterClass
    public static void afterAll() {
        System.out.println("*************************************************************");
        System.out.println("**** End Test " + ExternalMessageClientImplTest.class.getSimpleName());
        System.out.println("*************************************************************");
    }

    @Before
    public void beforeEach() throws Exception {
        super.beforeEach();
        Map<String, Object> moduleConfigMap = Map.of(
                "initialOwner", GlobalConstants.PROMETHEUS_OWNER_ID,
                "initialOutboundDataSpace", GlobalConstants.STARTUP_DATASPACE);

        this.moduleContext = ModuleContext.builder()
                .withConfigMap(moduleConfigMap)
                .withModuleClassLoader(this.getClass().getClassLoader())
                .withAppName(DNP_RUNTIME_APP_NAME)
                .withModuleName(String.join(".", DNP_RUNTIME_APP_NAME, DNP_RUNTIME_MODULE_NAME))
                .build();
        dnpContextRx = mock(DnpContextRx.class);
        WorldviewClientRx worldviewClientRx = mock(WorldviewClientRx.class);
        s3ClientRx = mock(S3ClientRx.class);
        TransportClientRx transportClientRx = mock(TransportClientRx.class);
        eventClientRx = mock(EventClientRx.class);
        ContextLogger logger = mock(ContextLogger.class);
        when(dnpContextRx.worldview()).thenReturn(worldviewClientRx);
        when(worldviewClientRx.s3()).thenReturn(s3ClientRx);
        when(dnpContextRx.transport()).thenReturn(transportClientRx);
        when(transportClientRx.events()).thenReturn(eventClientRx);
        when(dnpContextRx.log()).thenReturn(logger);

        messageClientRx = PowerMockito.mock(MessageClientRxImpl.class);
        PowerMockito.when(messageClientRx.sendMessageUnsafe(any(Message.class))).thenReturn(Completable.complete());
        PowerMockito.when(messageClientRx.sendMessageUnsafe(any(Message.class), any(EventClientRx.class)))
                .thenReturn(Completable.complete());
        when(messageClientRx.publishFactAdminBase(anyString(), any(TLObject.class), any(AdminMessageOptions.class),
                any(EventClientRx.class))).thenReturn(Completable.complete());
        when(messageClientRx.publishFactBaseUnsafe(anyString(), anyString())).thenReturn(Completable.complete());
        when(messageClientRx.sendRequestAdminBase(anyString(), anyString(), any(TLObject.class),
                any(AdminMessageOptions.class), any(EventClientRx.class)))
                .thenReturn(Completable.complete());
        when(messageClientRx.sendRequestUnsafe(anyString(), anyString(), any(TLObject.class),
                any(MessageOptions.class))).thenReturn(Completable.complete());
        PowerMockito.whenNew(MessageClientRxImpl.class).withAnyArguments().thenReturn(messageClientRx);
        when(transportClientRx.messages()).thenReturn(messageClientRx);

        VaultKeyLoader loader = TestVaultKeyLoaderProvider.DEFAULT_KEY_LOADER;
        PowerMockito.mockStatic(VaultKeyLoaderFactory.class);
        PowerMockito.when(VaultKeyLoaderFactory.getVaultKeyLoader()).thenReturn(Maybe.just(loader));
        mockFeatureToggleClient();

        message = MPFBaseUtil.createMockDeciderMessage(contextLogger);
    }

    @Test
    public void testPublishFactUnsafe() throws Exception {
        final String messageType = "ut:test:v1";
        final String payload = "{}";

        MessageClientRxImpl messageClient = PowerMockito.mock(MessageClientRxImpl.class);
        PowerMockito.when(messageClient.publishFactBaseUnsafe(anyString(), anyString()))
                .thenReturn(Completable.complete());
        PowerMockito.whenNew(MessageClientRxImpl.class).withAnyArguments().thenReturn(messageClient);

        HeaderContextV2 headerContext = new HeaderContextV2()
                .withOwnerId(uuid());
        HeadersInternalRequestHeaderV2 header = new HeadersInternalRequestHeaderV2()
                .withContext(headerContext);

        createClient()
                .flatMapCompletable(client -> client.publishFactUnsafe(header, messageType, payload))
                .test()
                .assertNoErrors();
    }

    @Test
    public void testPublishFactUnsafeAdminMessageOptions() {
        createClient()
                .flatMapCompletable(client -> client.publishFactUnsafe(header, MPFBaseUtil.FACT_MESSAGE_TYPE,
                        new MPFBaseUtil.MessagePayload(), eventClientRx, null))
                .test()
                .assertNoErrors();
        createClient()
                .flatMapCompletable(client -> client.publishFactUnsafe(header, MPFBaseUtil.FACT_MESSAGE_TYPE,
                        new MPFBaseUtil.MessagePayload(), eventClientRx, new AdminMessageOptions()))
                .test()
                .assertNoErrors();
        createClient()
                .flatMapCompletable(client -> client.publishFactUnsafe(header, MPFBaseUtil.FACT_MESSAGE_TYPE,
                        Json.encode(new MPFBaseUtil.MessagePayload()), eventClientRx, new AdminMessageOptions()))
                .test()
                .assertNoErrors();
        verify(messageClientRx, times(3)).publishFactAdminBase(eq(FACT_MESSAGE_TYPE),
                any(TLObject.class), any(AdminMessageOptions.class), any(EventClientRx.class));
    }

    @Test
    public void testSendRequestUnsafeAdminMessageOptions() {
        createClient()
                .flatMapCompletable(client -> client.sendRequestUnsafe(header, DECIDER_MESSAGE_TYPE,
                        DECIDER_MESSAGE_SERVICE, new MPFBaseUtil.MessagePayload(), null, eventClientRx))
                .test()
                .assertNoErrors();
        createClient()
                .flatMapCompletable(client -> client.sendRequestUnsafe(header, DECIDER_MESSAGE_TYPE,
                        DECIDER_MESSAGE_SERVICE, new MPFBaseUtil.MessagePayload(), new AdminMessageOptions(),
                        eventClientRx))
                .test()
                .assertNoErrors();
        verify(messageClientRx, times(2)).sendRequestAdminBase(eq(DECIDER_MESSAGE_TYPE),
                eq(DECIDER_MESSAGE_SERVICE), any(TLObject.class), any(AdminMessageOptions.class),
                any(EventClientRx.class));
    }

    @Test
    public void testSendMessageUnsafe() {
        createClient()
                .flatMapCompletable(client -> client.sendMessageUnsafe(Json.encode(message)))
                .test()
                .assertNoErrors();
        ArgumentCaptor<Message> messageCaptor = ArgumentCaptor.forClass(Message.class);
        Mockito.verify(messageClientRx, times(1)).sendMessageUnsafe(messageCaptor.capture());
        Message capturedMessage = messageCaptor.getValue();
        assertEquals(message.getMessageProcessingId(), capturedMessage.getMessageProcessingId());
        assertEquals(message.getPayload(), capturedMessage.getPayload());
        assertEquals(message.getMessageType(), capturedMessage.getMessageType());
        assertEquals(message.getMessageService(), capturedMessage.getMessageService());
        assertEquals(message.getContext().getHeaders().getContext().getAuthzToken(),
                capturedMessage.getContext().getHeaders().getContext().getAuthzToken());
    }

    @Test
    public void testSendMessageUnsafe_missingContextFields() {
        createClient()
                .flatMapCompletable(client -> client.sendMessageUnsafe(Json.encode(message.clone().withContext(null))))
                .test()
                .assertError(err -> err.getCause().getMessage().equals("Message context is null"));

        Message clonedMessage = message.clone();
        clonedMessage.getContext().setHeaders(null);
        Message finalClonedMessage = clonedMessage;
        createClient()
                .flatMapCompletable(client -> client.sendMessageUnsafe(Json.encode(finalClonedMessage)))
                .test()
                .assertError(err -> err.getCause().getMessage().equals("Message context.headers is null"));

        clonedMessage = message.clone();
        clonedMessage.getContext().getHeaders().setContext(null);
        Message finalClonedMessage2 = clonedMessage;
        createClient()
                .flatMapCompletable(client -> client.sendMessageUnsafe(Json.encode(finalClonedMessage2)))
                .test()
                .assertError(err -> err.getCause().getMessage().equals("Message context.headers.context is null"));

        clonedMessage = message.clone();
        clonedMessage.getContext().setPublishingOwnerId(null);
        clonedMessage.getContext().getHeaders().setContextualOwner(null);
        Message finalClonedMessage3 = clonedMessage;
        createClient()
                .flatMapCompletable(client -> client.sendMessageUnsafe(Json.encode(finalClonedMessage3)))
                .test()
                .assertError(err -> err.getCause().getMessage().equals("Message context dataspace or "
                        + "publishing owner id and contextual owner id is null"));

        clonedMessage = message.clone();
        clonedMessage.getContext().setPublishingOwnerId(null);
        Message finalClonedMessage4 = clonedMessage;
        createClient()
                .flatMapCompletable(client -> client.sendMessageUnsafe(Json.encode(finalClonedMessage4)))
                .test()
                .assertNoErrors();
    }

    @Test
    public void testSendMessageUnsafeAppS3Message() {
        String newAuthzToken = "testSendMessageUnsafeAppS3Message-authzToken";
        ForwardingOutboundMpfMessageV1 outboundMpfMessage = new ForwardingOutboundMpfMessageV1()
                .withData(new Data().withAppS3Message(Json.encode(message)));

        createClient()
                .flatMapCompletable(client -> client.sendMessageUnsafe(outboundMpfMessage, dnpContextRx,
                        headerV2 -> Single.just(newAuthzToken)))
                .test()
                .assertNoErrors();
        ArgumentCaptor<Message> messageCaptor = ArgumentCaptor.forClass(Message.class);
        Mockito.verify(messageClientRx, times(1))
                .sendMessageUnsafe(messageCaptor.capture(), any(EventClientRx.class));
        Message capturedMessage = messageCaptor.getValue();
        assertEquals(message.getMessageProcessingId(), capturedMessage.getMessageProcessingId());
        assertEquals(message.getPayload(), capturedMessage.getPayload());
        assertEquals(message.getMessageType(), capturedMessage.getMessageType());
        assertEquals(message.getMessageService(), capturedMessage.getMessageService());
        assertEquals(newAuthzToken, capturedMessage.getContext().getHeaders().getContext().getAuthzToken());
    }

    @Test
    public void testSendMessageUnsafeAppS3Message_missingContextHeaders() {
        message.getContext().setHeaders(null);
        String newAuthzToken = "testSendMessageUnsafeAppS3Message_missingContextHeaders-authzToken";
        ForwardingOutboundMpfMessageV1 outboundMpfMessage = new ForwardingOutboundMpfMessageV1()
                .withData(new Data().withAppS3Message(Json.encode(message)));

        createClient()
                .flatMapCompletable(client -> client.sendMessageUnsafe(outboundMpfMessage, dnpContextRx,
                        headerV2 -> Single.just(newAuthzToken)))
                .test()
                .assertError(err -> err.getMessage().equals("Message context.headers is null"));
        Mockito.verify(messageClientRx, times(0))
                .sendMessageUnsafe(any(Message.class), any(EventClientRx.class));
        Mockito.verify(messageClientRx, times(0)).sendMessageUnsafe(any(Message.class));
    }

    @Test
    public void testSendMessagePresignedS3MessageFile() {
        String newAuthzToken = "testSendMessagePresignedS3MessageFile-authzToken";
        String presignedUrl = "testSendMessagePresignedS3MessageFile-presignedUrl";
        ForwardingOutboundMpfMessageV1 outboundMpfMessage = new ForwardingOutboundMpfMessageV1()
                .withData(new Data().withPresignedS3MessageFile(presignedUrl));
        when(s3ClientRx.getPresignedObjectBytes(eq(presignedUrl)))
                .thenReturn(Single.just(Json.encode(message).getBytes()));

        createClient()
                .flatMapCompletable(client -> client.sendMessageUnsafe(outboundMpfMessage, dnpContextRx,
                        headerV2 -> Single.just(newAuthzToken)))
                .test()
                .assertNoErrors();
        ArgumentCaptor<Message> messageCaptor = ArgumentCaptor.forClass(Message.class);
        Mockito.verify(messageClientRx, times(1))
                .sendMessageUnsafe(messageCaptor.capture(), any(EventClientRx.class));
        Message capturedMessage = messageCaptor.getValue();
        assertEquals(message.getMessageProcessingId(), capturedMessage.getMessageProcessingId());
        assertEquals(message.getPayload(), capturedMessage.getPayload());
        assertEquals(message.getMessageType(), capturedMessage.getMessageType());
        assertEquals(message.getMessageService(), capturedMessage.getMessageService());
        assertEquals(newAuthzToken, capturedMessage.getContext().getHeaders().getContext().getAuthzToken());
        verify(s3ClientRx, times(1)).getPresignedObjectBytes(eq(presignedUrl));
    }

    @Test
    public void testSendMessagePresignedS3MessageFile_unexpiredUrl_expiredUrlContentsPresent() {
        String newAuthzToken = "testSendMessagePresignedS3MessageFile_requestExpired-authzToken";
        String presignedUrl = "testSendMessagePresignedS3MessageFile_requestExpired-presignedUrl";
        ForwardingOutboundMpfMessageV1 outboundMpfMessage = new ForwardingOutboundMpfMessageV1()
                .withData(new Data().withPresignedS3MessageFile(presignedUrl));
        when(s3ClientRx.getPresignedObjectBytes(eq(presignedUrl)))
                .thenReturn(Single.just(Json.encode(message.withMessageError(
                        new MessageError().withErrorMessage(ExternalMessageClientImpl.EXPIRED_URL_CONTENTS))).getBytes()));

        createClient()
                .flatMapCompletable(client -> client.sendMessageUnsafe(outboundMpfMessage, dnpContextRx,
                        headerV2 -> Single.just(newAuthzToken)))
                .test()
                .assertNoErrors();
        Mockito.verify(messageClientRx, times(1))
                .sendMessageUnsafe(any(Message.class), any(EventClientRx.class));
        Mockito.verify(messageClientRx, times(0)).sendMessageUnsafe(any(Message.class));
        verify(s3ClientRx, times(1)).getPresignedObjectBytes(eq(presignedUrl));
    }

    @Test
    public void testSendMessagePresignedS3MessageFile_errorGettingPresignedObject() {
        String newAuthzToken = "testSendMessagePresignedS3MessageFile_errorGettingPresignedObject-authzToken";
        String presignedUrl = "testSendMessagePresignedS3MessageFile_errorGettingPresignedObject-presignedUrl";
        ForwardingOutboundMpfMessageV1 outboundMpfMessage = new ForwardingOutboundMpfMessageV1()
                .withData(new Data().withPresignedS3MessageFile(presignedUrl));
        when(s3ClientRx.getPresignedObjectBytes(eq(presignedUrl)))
                .thenReturn(Single.error(new RuntimeException("Failed to get pre-signed object bytes for URL: " + presignedUrl)));

        createClient()
                .flatMapCompletable(client -> client.sendMessageUnsafe(outboundMpfMessage, dnpContextRx,
                        headerV2 -> Single.just(newAuthzToken)))
                .test()
                .assertError(RetryableException.class)
                .assertError(err -> err.getCause() instanceof RuntimeException &&
                        !err.getCause().getMessage().contains(presignedUrl) &&
                        err.getCause().getMessage().contains("[REDACTED]"));
        Mockito.verify(messageClientRx, times(0))
                .sendMessageUnsafe(any(Message.class), any(EventClientRx.class));
        Mockito.verify(messageClientRx, times(0)).sendMessageUnsafe(any(Message.class));
        verify(s3ClientRx, times(1)).getPresignedObjectBytes(eq(presignedUrl));
    }

    @Test
    public void testSendMessagePresignedS3MessageFile_missingContextHeadersContext() {
        String newAuthzToken = "testSendMessagePresignedS3MessageFile_missingContextHeadersContext-authzToken";
        String presignedUrl = "testSendMessagePresignedS3MessageFile_missingContextHeadersContext-presignedUrl";
        ForwardingOutboundMpfMessageV1 outboundMpfMessage = new ForwardingOutboundMpfMessageV1()
                .withData(new Data().withPresignedS3MessageFile(presignedUrl));
        message.getContext().getHeaders().setContext(null);
        when(s3ClientRx.getPresignedObjectBytes(eq(presignedUrl)))
                .thenReturn(Single.just(Json.encode(message).getBytes()));

        createClient()
                .flatMapCompletable(client -> client.sendMessageUnsafe(outboundMpfMessage, dnpContextRx,
                        headerV2 -> Single.just(newAuthzToken)))
                .test()
                .assertError(err -> err.getMessage().equals("Message context.headers.context is null"));
        Mockito.verify(messageClientRx, times(0))
                .sendMessageUnsafe(any(Message.class), any(EventClientRx.class));
        Mockito.verify(messageClientRx, times(0)).sendMessageUnsafe(any(Message.class));
        verify(s3ClientRx, times(1)).getPresignedObjectBytes(eq(presignedUrl));
    }

    @Test
    public void testSendMessage_missingOutboundMpfMessageFields() {
        String newAuthzToken = "n/a";
        createClient()
                .flatMapCompletable(client -> client.sendMessageUnsafe(null, dnpContextRx,
                        headerV2 -> Single.just(newAuthzToken)))
                .test()
                .assertError(err -> err.getMessage().equals(ExternalMessageClientImpl.INVALID_NULL_OUTBOUND_DATA));
        createClient()
                .flatMapCompletable(client -> client.sendMessageUnsafe(
                        new ForwardingOutboundMpfMessageV1(), dnpContextRx, headerV2 -> Single.just(newAuthzToken)))
                .test()
                .assertError(err -> err.getMessage().equals(ExternalMessageClientImpl.INVALID_NULL_OUTBOUND_DATA));
        createClient().flatMapCompletable(client -> client.sendMessageUnsafe(
                        new ForwardingOutboundMpfMessageV1().withData(new Data()
                                .withDestinationTLRegion("targetRegion")), dnpContextRx,
                        headerV2 -> Single.just(newAuthzToken)))
                .test()
                .assertError(err -> err.getMessage().equals(ExternalMessageClientImpl.INVALID_BLANK_OUTBOUND_FIELDS));
        Mockito.verify(messageClientRx, times(0))
                .sendMessageUnsafe(any(Message.class), any(EventClientRx.class));
        Mockito.verify(messageClientRx, times(0)).sendMessageUnsafe(any(Message.class));
        verify(s3ClientRx, times(0)).getPresignedObjectBytes(anyString());
    }

    @Test
    public void testPublishDatameshFactMessage() {
        String onBehalfOfApplication = "onBehalfOfApplicationRef";
        String businessObjectName = "businessObjectNameRef";
        int businessObjectVersion = 1;
        String objectId = "objectIdRef";
        String reasonForChange = "reasonForChangeRef";
        String factGeneratorAction = "UPDATE";
        String originalPayload = "{\"originalPayloadRef\":\"originalPayloadRef\"}";
        String updatedPayload = "{\"updatedPayloadRef\":\"updatedPayloadRef\"}";
        FactGeneratorUtils.FactGenerator factGenerator = FactGeneratorUtils.FactGenerator.builder()
                .withOnBehalfOfApplication(onBehalfOfApplication)
                .withBusinessObjectName(businessObjectName)
                .withBusinessObjectVersion(businessObjectVersion)
                .withObjectId(objectId)
                .withReasonForChange(reasonForChange)
                .withFactGeneratorAction(factGeneratorAction)
                .withOriginalPayload(originalPayload)
                .withUpdatedPayload(updatedPayload)
                .build();

        String messageType = "test:message:v1";

        createClient()
                .flatMapCompletable(client -> client.publishDataMeshFactUnsafe(header, factGenerator, messageType))
                .test()
                .assertNoErrors();
    }

    @Test
    public void testTimerPublishFact() {
        MessageClientRxImpl messageClient = PowerMockito.mock(MessageClientRxImpl.class);
        TLAuthzTokenFactory tlAuthzTokenFactory = mockAndGetAuthZTokenFactory();

        TimerFactHolder timerFactHolder = new TimerFactHolder.Builder()
                .setMessageClient(messageClient)
                .setMessageType("messageType")
                .setPayload(null)
                .setAuthzToken("authz")
                .setLicensePlate("lp")
                .setLocalizationCode("lc")
                .setProcessNetworkId("procNetworkId")
                .setContextualOwner("contextualOwner")
                .setOwnerId("ownerId")
                .setStack("stack")
                .setHeaderStack("headerStack")
                .setDestinationRegion(CURRENT_TL_REGION)
                .build();

        when(tlAuthzTokenFactory.getTokenClient(any(DnpContextBuilder.class))).thenReturn(Single.just(mock(TLAuthzTokenClient.class)));
        PowerMockito.when(messageClient.timerPublishFact(any())).thenAnswer(inv -> {
            TimerFactHolder holder = inv.getArgument(0);
            assertThat(holder.getMessageClient(), is(messageClient));
            assertThat(holder.getMessageType(), is(timerFactHolder.getMessageType()));
            assertThat(holder.getDestinationRegion(), is(timerFactHolder.getDestinationRegion()));
            return Completable.complete();
        });

        createClient()
                .flatMapCompletable(client -> client.timerPublishFact(timerFactHolder))
                .test()
                .assertNoErrors();

        verify(tlAuthzTokenFactory, Mockito.times(2)).getTokenClient(any(DnpContextBuilder.class));
    }

    @Test
    public void testTimerPublishRequest() {
        MessageClientRxImpl messageClient = PowerMockito.mock(MessageClientRxImpl.class);
        TLAuthzTokenFactory tlAuthzTokenFactory = mockAndGetAuthZTokenFactory();

        TimerRequestHolder timerRequestHolder = new TimerRequestHolder.Builder()
                .setMessageClient(messageClient)
                .setMessageType("messageType")
                .setMessageService("messageService")
                .setPayload(null)
                .setAuthzToken("authz")
                .setLicensePlate("lp")
                .setLocalizationCode("lc")
                .setProcessNetworkId("procNetworkId")
                .setContextualOwner("contextualOwner")
                .setOwnerId("ownerId")
                .setStack("stack")
                .setHeaderStack("headerStack")
                .setMaxRetryCount(100)
                .setCurrentRetryCount(0)
                .setParkBackOffInSeconds(1000L)
                .setDestinationRegion(CURRENT_TL_REGION)
                .build();

        when(tlAuthzTokenFactory.getTokenClient(any(DnpContextBuilder.class))).thenReturn(Single.just(mock(TLAuthzTokenClient.class)));
        PowerMockito.when(messageClient.timerPublishRequest(any())).thenAnswer(inv -> {
            TimerRequestHolder holder = inv.getArgument(0);
            assertThat(holder.getMessageClient(), is(messageClient));
            assertThat(holder.getMessageType(), is(timerRequestHolder.getMessageType()));
            assertThat(holder.getMessageService(), is(timerRequestHolder.getMessageService()));
            assertThat(holder.getDestinationRegion(), is(timerRequestHolder.getDestinationRegion()));
            return Completable.complete();
        });

        createClient()
                .flatMapCompletable(client -> client.timerPublishRequest(timerRequestHolder))
                .test()
                .assertNoErrors();

        verify(tlAuthzTokenFactory, Mockito.times(2)).getTokenClient(any(DnpContextBuilder.class));
    }

    @Test
    public void testVerifyAuthzTokenIfExpired_whenTokenIsStillValid() {
        TLAuthzTokenFactory tlAuthzTokenFactory = mockAndGetAuthZTokenFactory();
        TLAuthzTokenClient tokenClient = mock(TLAuthzTokenClient.class);
        TimerFactHolder timerFactHolder = new TimerFactHolder.Builder()
                .setAuthzToken("authz")
                .build();
        ArgumentCaptor<DnpContextBuilder> builderCaptor = ArgumentCaptor.forClass(DnpContextBuilder.class);

        when(tlAuthzTokenFactory.getTokenClient(builderCaptor.capture())).thenReturn(Single.just(tokenClient));

        createInitializedClient()
                .flatMap(client -> client.verifyAuthzTokenIfExpired(timerFactHolder))
                .test()
                .assertComplete()
                .assertNoErrors()
                .assertValue(tokenClient);

        assertEquals("authz", builderCaptor.getValue().getHeader().getContext().getAuthzToken());
    }

    @Test
    public void testVerifyAuthzTokenIfExpired_whenTokenChangesDuringValidation() {
        TLAuthzTokenFactory tlAuthzTokenFactory = mockAndGetAuthZTokenFactory();
        TimerFactHolder timerFactHolder = new TimerFactHolder.Builder()
                .setAuthzToken("expired-authz")
                .build();

        when(tlAuthzTokenFactory.getTokenClient(any(DnpContextBuilder.class))).thenAnswer(invocation -> {
            DnpContextBuilder builder = invocation.getArgument(0);
            builder.getHeader().getContext().withAuthzToken("refreshed-authz");
            return Single.just(mock(TLAuthzTokenClient.class));
        });

        createInitializedClient()
                .flatMap(client -> client.verifyAuthzTokenIfExpired(timerFactHolder))
                .test()
                .assertError(err -> TokenValidationException.matchReason(
                        err,
                        TokenValidationException.Reason.AUTHORIZATION_TOKEN_EXPIRED));
    }

    @Test
    public void testTimerPublishFact_whenGetTokenClientThrowsException() {
        MessageClientRxImpl messageClient = PowerMockito.mock(MessageClientRxImpl.class);
        TLAuthzTokenFactory tlAuthzTokenFactory = mockAndGetAuthZTokenFactory();

        TimerFactHolder timerFactHolder = new TimerFactHolder.Builder()
                .setMessageClient(messageClient)
                .setMessageType("messageType")
                .setPayload(null)
                .setAuthzToken("authz")
                .setLicensePlate("lp")
                .setLocalizationCode("lc")
                .setProcessNetworkId("procNetworkId")
                .setContextualOwner("contextualOwner")
                .setOwnerId("ownerId")
                .setStack("stack")
                .setHeaderStack("headerStack")
                .setDestinationRegion(CURRENT_TL_REGION)
                .build();

        TLAuthzTokenClient tokenClient = mock(TLAuthzTokenClient.class);
        when(tlAuthzTokenFactory.getTokenClient(any(DnpContextBuilder.class)))
                .thenReturn(Single.just(tokenClient))
                .thenReturn(Single.error(new TokenValidationException(
                        TokenValidationException.Reason.AUTHORIZATION_TOKEN_EXPIRED, new Throwable())));

        PowerMockito.when(messageClient.timerPublishFact(any())).thenAnswer(inv -> {
            TimerFactHolder holder = inv.getArgument(0);
            assertThat(holder.getMessageClient(), is(messageClient));
            assertThat(holder.getMessageType(), is(timerFactHolder.getMessageType()));
            assertThat(holder.getDestinationRegion(), is(timerFactHolder.getDestinationRegion()));
            return Completable.complete();
        });

        createClient()
                .flatMapCompletable(client -> client.timerPublishFact(timerFactHolder))
                .test()
                .assertError(exception ->
                        TokenValidationException.matchReason(exception,
                                TokenValidationException.Reason.AUTHORIZATION_TOKEN_EXPIRED));

        verify(tlAuthzTokenFactory, Mockito.times(2)).getTokenClient(any(DnpContextBuilder.class));
    }

    /**
     * Verify replayMessage() method.  This is just a thin pass-through to
     * MessageClientRxImpl.sendUpdatedMessageForReplay() so just verify the call is forwarded as expected.
     */
    @Test
    public void testReplayMessage() {
        String s3Key = message.getS3MessageKey();

        when(messageClientRx.sendUpdatedMessageForReplay(any())).thenReturn(Completable.complete());

        createClient()
                .flatMapCompletable(client -> client.replayMessage(dnpContextRx, s3Key))
                .test()
                .assertNoErrors();

        verify(messageClientRx).sendUpdatedMessageForReplay(s3Key);
    }

    @Test
    public void testGetMpfVersion() {
        createClient()
                .doOnSuccess(client -> assertThat(client.getMpfVersion(), is(notNullValue())))
                .test()
                .assertNoErrors();
    }

    @Test
    public void testDnpContext() {
        createClient()
                .map(this::getContextFromClient)
                .doOnSuccess(context -> {
                    assertThat(context.worldview(), is(notNullValue()));
                    assertThat(context.worldview().tldb(), is(nullValue()));
                })
                .test()
                .assertNoErrors();
    }

    @Test
    public void testMarkMessagesAsPoison_skipMessageTypeCheckTrue_marksAll() {
        List<MessageProcessingIdOwnerIdTypeDefinition> input = List.of(
                new MessageProcessingIdOwnerIdTypeDefinition().withMessageProcessingId("msg1").withOwnerId("owner1"),
                new MessageProcessingIdOwnerIdTypeDefinition().withMessageProcessingId("msg2").withOwnerId("owner2")
        );

        when(messageClientRx.setMessageStateInMemcachedByMessageProcessingId(anyString(), eq(MPFMessageState.POISON)))
                .thenReturn(Completable.complete());

        List<Pair<String, String>> expected = input.stream()
                .map(pair -> Pair.of(pair.getMessageProcessingId(), ""))
                .collect(Collectors.toList());

        createClient()
                .flatMap(client -> client.markMessagesAsPoison(dnpContextRx, input, true))
                .test()
                .assertComplete()
                .assertValue(expected);
    }

    @Test
    public void testMarkMessagesAsPoison_skipMessageTypeCheckTrue_marksAllEvenWithoutOwnerId() {
        List<MessageProcessingIdOwnerIdTypeDefinition> input = List.of(
                new MessageProcessingIdOwnerIdTypeDefinition().withMessageProcessingId("msg1"),
                new MessageProcessingIdOwnerIdTypeDefinition().withMessageProcessingId("msg2").withOwnerId("owner2")
        );

        when(messageClientRx.setMessageStateInMemcachedByMessageProcessingId(anyString(), eq(MPFMessageState.POISON)))
                .thenReturn(Completable.complete());

        List<Pair<String, String>> expected = input.stream()
                .map(def -> {
                    String messageId = def.getMessageProcessingId();
                    return Pair.of(messageId, "");
                })
                .collect(Collectors.toList());

        createClient()
                .flatMap(client -> client.markMessagesAsPoison(dnpContextRx, input, true))
                .test()
                .assertComplete()
                .assertValue(expected);
    }

    @Test
    public void testMarkMessagesAsPoison_skipMessageTypeCheckFalse_marksAll() {
        List<MessageProcessingIdOwnerIdTypeDefinition> input = List.of(
                new MessageProcessingIdOwnerIdTypeDefinition().withMessageProcessingId("msg1").withOwnerId("owner1"),
                new MessageProcessingIdOwnerIdTypeDefinition().withMessageProcessingId("msg2").withOwnerId("owner2")
        );

        Headers mockHeaders = mock(Headers.class);
        when(dnpContextRx.headers()).thenReturn(mockHeaders);
        EventHeaders mockEventHeaders = mock(EventHeaders.class);
        when(mockHeaders.event()).thenReturn(mockEventHeaders);
        when(mockEventHeaders.dataSpace()).thenReturn("default");

        when(s3ClientRx.doesObjectExist(eq(S3TypeEnum.STATIC), anyString()))
                .thenReturn(Single.just(true));

        Message mockDecodedMessage = mock(Message.class);
        when(mockDecodedMessage.getMessageClass()).thenReturn(MPFMessageClass.DECIDER_REQUEST);
        when(messageClientRx.getDecodedMessageFile(anyString()))
                .thenReturn(Single.just(mockDecodedMessage));

        when(messageClientRx.setMessageStateInMemcachedByMessageProcessingId(anyString(), eq(MPFMessageState.POISON)))
                .thenReturn(Completable.complete());

        List<Pair<String, String>> expected = input.stream()
                .map(pair -> Pair.of(pair.getMessageProcessingId(), ""))
                .collect(Collectors.toList());

        createClient()
                .flatMap(client -> client.markMessagesAsPoison(dnpContextRx, input, false))
                .test()
                .assertComplete()
                .assertValue(expected);
    }

    @Test
    public void testMarkMessagesAsPoison_skipMessageTypeCheckFalse_failsDueToMissingOwnerId() {
        List<MessageProcessingIdOwnerIdTypeDefinition> input = List.of(
                new MessageProcessingIdOwnerIdTypeDefinition().withMessageProcessingId("msg1"),
                new MessageProcessingIdOwnerIdTypeDefinition().withMessageProcessingId("msg2").withOwnerId("owner2")
        );

        Headers mockHeaders = mock(Headers.class);
        when(dnpContextRx.headers()).thenReturn(mockHeaders);
        EventHeaders mockEventHeaders = mock(EventHeaders.class);
        when(mockHeaders.event()).thenReturn(mockEventHeaders);
        when(mockEventHeaders.dataSpace()).thenReturn("default");

        createClient()
                .flatMap(client -> client.markMessagesAsPoison(dnpContextRx, input, false))
                .test()
                .assertError(BadRequestException.class)
                .assertErrorMessage("If skipMessageTypeCheck is false, "
                        + "then ownerId needs to be provided");
    }

    @Test
    public void testMarkMessagesAsPoison_skipMessageTypeCheckFalse_responseMessageUsesParentId() {
        String parentId = "parent-msg1";
        List<MessageProcessingIdOwnerIdTypeDefinition> input = List.of(
                new MessageProcessingIdOwnerIdTypeDefinition().withMessageProcessingId("msg1").withOwnerId("owner1")
        );

        Message mockDecodedMessage = mock(Message.class);
        when(mockDecodedMessage.getMessageClass()).thenReturn(MPFMessageClass.DECIDER_RESPONSE);
        when(mockDecodedMessage.getParentProcessingId()).thenReturn(parentId);

        Headers mockHeaders = mock(Headers.class);
        when(dnpContextRx.headers()).thenReturn(mockHeaders);
        EventHeaders mockEventHeaders = mock(EventHeaders.class);
        when(mockHeaders.event()).thenReturn(mockEventHeaders);
        when(mockEventHeaders.dataSpace()).thenReturn("default");

        when(messageClientRx.getDecodedMessageFile(anyString()))
                .thenReturn(Single.just(mockDecodedMessage));
        when(s3ClientRx.doesObjectExist(eq(S3TypeEnum.STATIC), anyString()))
                .thenReturn(Single.just(true));

        List<Pair<String, String>> expected = input.stream()
                .map(def -> Pair.of(parentId, ""))
                .collect(Collectors.toList());

        createClient()
                .flatMap(client -> {
                    when(messageClientRx.setMessageStateInMemcachedByMessageProcessingId(eq(parentId), eq(MPFMessageState.POISON)))
                            .thenReturn(Completable.complete());

                    return client.markMessagesAsPoison(dnpContextRx, input, false);
                })
                .test()
                .assertComplete()
                .assertNoErrors()
                .assertValue(expected);
    }

    @Test
    public void testMarkMessagesAsPoison_decodingFails_skipsMessageMarking() {
        List<MessageProcessingIdOwnerIdTypeDefinition> input = List.of(
                new MessageProcessingIdOwnerIdTypeDefinition().withMessageProcessingId("msg1").withOwnerId("owner1")
        );

        Headers mockHeaders = mock(Headers.class);
        when(dnpContextRx.headers()).thenReturn(mockHeaders);
        EventHeaders mockEventHeaders = mock(EventHeaders.class);
        when(mockHeaders.event()).thenReturn(mockEventHeaders);
        when(mockEventHeaders.dataSpace()).thenReturn("default");

        when(s3ClientRx.doesObjectExist(eq(S3TypeEnum.STATIC), anyString()))
                .thenReturn(Single.just(true));

        Exception exception = new RuntimeException("Decode failed");

        List<Pair<String, String>> expected = input.stream()
                .map(pair -> Pair.of(pair.getMessageProcessingId(), exception.getMessage()))
                .collect(Collectors.toList());

        createClient()
                .flatMap(client -> {
                    when(messageClientRx.getDecodedMessageFile(anyString()))
                            .thenReturn(Single.error(exception));

                    return client.markMessagesAsPoison(dnpContextRx, input, false);
                })
                .test()
                .assertComplete()
                .assertNoErrors()
                .assertValue(expected); // message skipped due to decoding error
    }

    @Test
    public void testMarkMessagesAsPoison_redisSetFails_skipsMessageMarking() {
        List<MessageProcessingIdOwnerIdTypeDefinition> input = List.of(
                new MessageProcessingIdOwnerIdTypeDefinition().withMessageProcessingId("msg1").withOwnerId("owner1")
        );

        Message mockDecodedMessage = mock(Message.class);
        when(mockDecodedMessage.getMessageClass()).thenReturn(MPFMessageClass.DECIDER_REQUEST);

        Headers mockHeaders = mock(Headers.class);
        when(dnpContextRx.headers()).thenReturn(mockHeaders);
        EventHeaders mockEventHeaders = mock(EventHeaders.class);
        when(mockHeaders.event()).thenReturn(mockEventHeaders);
        when(mockEventHeaders.dataSpace()).thenReturn("default");

        when(s3ClientRx.doesObjectExist(eq(S3TypeEnum.STATIC), anyString()))
                .thenReturn(Single.just(true));
        when(messageClientRx.getDecodedMessageFile(anyString()))
                .thenReturn(Single.just(mockDecodedMessage));

        Exception exception = new RuntimeException("Redis failure");

        List<Pair<String, String>> expected = input.stream()
                .map(pair -> Pair.of(pair.getMessageProcessingId(), exception.getMessage()))
                .collect(Collectors.toList());

        createClient()
                .flatMap(client -> {
                    when(messageClientRx.setMessageStateInMemcachedByMessageProcessingId(eq("msg1"), eq(MPFMessageState.POISON)))
                            .thenReturn(Completable.error(exception));

                    return client.markMessagesAsPoison(dnpContextRx, input, false);
                })
                .test()
                .assertComplete()
                .assertNoErrors()
                .assertValue(expected); // message skipped due to redis failure
    }

    @Test
    public void testExternalApplicationCoordinator() {
        try (var coordinator = new ExternalMessageClientImpl.ExternalApplicationCoordinator()) {
            coordinator.executeEntity(null, null, 0, "")
                    .test()
                    .assertError(NotImplementedException.class);

            coordinator.executeEntityUndecoded(null, null, 0, "")
                    .test()
                    .assertError(NotImplementedException.class);

            coordinator.executeNOOP(null, null)
                    .test()
                    .assertError(NotImplementedException.class);

            coordinator.verifySource(null)
                    .test()
                    .assertError(NotImplementedException.class);
        }
    }

    private Single<ExternalMessageClient> createClient() {
        PrefixLookupManager prefixLookupManagerVertex = Mockito.mock(PrefixLookupManager.class);

        MPFContextReqsCarrier carrier = new MPFContextReqsCarrier(
                VaultKeyLoaderFactory.getVaultKeyLoader().blockingGet(),
                prefixLookupManagerVertex,
                new PolicyVerifier(vertx),
                null);

        return Single.just(new ExternalMessageClientImpl())
                .flatMap(client -> client.initialize(carrier));
    }

    private Single<ExternalMessageClientImpl> createInitializedClient() {
        PrefixLookupManager prefixLookupManagerVertex = Mockito.mock(PrefixLookupManager.class);

        MPFContextReqsCarrier carrier = new MPFContextReqsCarrier(
                VaultKeyLoaderFactory.getVaultKeyLoader().blockingGet(),
                prefixLookupManagerVertex,
                new PolicyVerifier(vertx),
                null);

        ExternalMessageClientImpl client = new ExternalMessageClientImpl();
        return client.initialize(carrier).map(ignore -> client);
    }

    private DnpContextRx getContextFromClient(ExternalMessageClient client) {
        return Whitebox.getInternalState(client, DnpContextRx.class, ExternalMessageClientImpl.class);
    }

    private TLAuthzTokenFactory mockAndGetAuthZTokenFactory() {
        mockStatic(TLAuthzTokenFactory.class);
        TLAuthzTokenFactory tlAuthzTokenFactory = mock(TLAuthzTokenFactory.class);
        when(TLAuthzTokenFactory.getInstance()).thenReturn(tlAuthzTokenFactory);
        return tlAuthzTokenFactory;
    }
}
