package com.tracelink.dnp.sdk.mpf;

import com.tracelink.dnp.adminutils.TimerFactHolder;
import com.tracelink.dnp.adminutils.TimerRequestHolder;
import com.tracelink.dnp.adminutils.mpf.AdminMessageOptions;
import com.tracelink.dnp.adminutils.mpf.ExternalMessageClient;
import com.tracelink.dnp.api.TLObject;
import com.tracelink.dnp.api.context.DnpContext;
import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.api.context.rx.DnpContextRx;
import com.tracelink.dnp.api.context.transport.EventClient;
import com.tracelink.dnp.api.context.transport.TransportClient;
import com.tracelink.dnp.api.context.transport.rx.EventClientRx;
import com.tracelink.dnp.api.context.transport.rx.TransportClientRx;
import com.tracelink.dnp.api.context.worldview.rx.S3ClientRx;
import com.tracelink.dnp.api.context.worldview.rx.WorldviewClientRx;
import com.tracelink.dnp.api.exceptions.MPFRetryableException;
import com.tracelink.dnp.pojos.forwarding.outboundmpfmessagev1.Data;
import com.tracelink.dnp.pojos.forwarding.outboundmpfmessagev1.ForwardingOutboundMpfMessageV1;
import com.tracelink.dnp.pojos.headers.HeaderContextV2;
import com.tracelink.dnp.pojos.headers.internalrequestheaderv2.HeadersInternalRequestHeaderV2;
import com.tracelink.dnp.sdk.authzclient.TestVaultKeyLoaderProvider;
import com.tracelink.dnp.sdk.authzclient.VaultKeyLoader;
import com.tracelink.dnp.sdk.config.MPFConfigRetriever;
import com.tracelink.dnp.sdk.context.ContextTestHelper;
import com.tracelink.dnp.sdk.context.transport.EventClientHolder;
import com.tracelink.dnp.sdk.context.transport.MessageClientImpl;
import com.tracelink.dnp.sdk.context.transport.rx.MessageClientRxImpl;
import com.tracelink.dnp.sdk.mpf.message.v2.Message;
import com.tracelink.dnp.sdk.mpf.utils.MPFBaseUtil;
import com.tracelink.dnp.sdk.smclient.rx.VaultKeyLoaderFactory;
import io.reactivex.Completable;
import io.reactivex.Single;
import io.vertx.core.json.Json;
import io.vertx.micrometer.MicrometerMetricsOptions;
import io.vertx.micrometer.backends.BackendRegistries;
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

import java.util.Optional;

import static com.tracelink.dnp.sdk.mpf.utils.MPFBaseUtil.DECIDER_MESSAGE_SERVICE;
import static com.tracelink.dnp.sdk.mpf.utils.MPFBaseUtil.DECIDER_MESSAGE_TYPE;
import static com.tracelink.dnp.sdk.mpf.utils.MPFBaseUtil.FACT_MESSAGE_TYPE;
import static com.tracelink.dnp.utils.DnpUtils.uuid;
import static org.hamcrest.Matchers.is;
import static org.hamcrest.Matchers.notNullValue;
import static org.hamcrest.Matchers.nullValue;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyBoolean;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

@RunWith(PowerMockRunner.class)
@PowerMockRunnerDelegate(BlockJUnit4ClassRunner.class)
@PowerMockIgnore({"com.sun.org.apache.xerces.*", "javax.xml.*", "org.xml.*", "javax.management.*", "javax.net.ssl.*"})
@PrepareForTest({VaultKeyLoaderFactory.class, ExternalMessageClientImpl.class})
public class ExternalMessageClientImplTest extends ContextTestHelper {
    private DnpContextRx dnpContextRx;
    private DnpContext dnpContext;
    private S3ClientRx s3ClientRx;
    private EventClientRx eventClientRx;
    private MessageClientRxImpl messageClientRx;
    private MessageClientImpl messageClient;
    private Message message;
    protected static MPFConfigRetriever mpfConfigRetriever;

    @BeforeClass
    public static void beforeAll() {
        System.out.println("*************************************************************");
        System.out.println("**** Begin Test " + ExternalMessageClientImplTest.class.getSimpleName());
        System.out.println("**** Any warning and errors after this point are expected");
        System.out.println("*************************************************************");

        MicrometerMetricsOptions options = new MicrometerMetricsOptions();
        BackendRegistries.setupBackend(options);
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
                anyBoolean(), any(EventClientHolder.class)))
                .thenReturn(Completable.complete());
        when(messageClientRx.sendRequestAdminBase(anyString(), anyString(), any(TLObject.class),
                any(AdminMessageOptions.class), anyBoolean(), any(EventClientHolder.class)))
                .thenReturn(Completable.complete());
        PowerMockito.whenNew(MessageClientRxImpl.class).withAnyArguments().thenReturn(messageClientRx);
        when(transportClientRx.messages()).thenReturn(messageClientRx);

        dnpContext = mock(DnpContext.class);
        TransportClient transportClient = mock(TransportClient.class);
        EventClient eventClient = mock(EventClient.class);
        messageClient = mock(MessageClientImpl.class);

        when(dnpContext.log()).thenReturn(logger);
        when(dnpContext.transport()).thenReturn(transportClient);
        when(transportClient.events()).thenReturn(eventClient);
        when(transportClient.messages()).thenReturn(messageClient);

        when(messageClient.publishFactAdminBase(anyString(), any(TLObject.class), any(AdminMessageOptions.class),
                anyBoolean(), any(EventClientHolder.class)))
                .thenReturn(Completable.complete());
        when(messageClient.sendRequestAdminBase(anyString(), anyString(), any(TLObject.class),
                any(AdminMessageOptions.class), anyBoolean(), any(EventClientHolder.class)))
                .thenReturn(Completable.complete());

        VaultKeyLoader loader = TestVaultKeyLoaderProvider.DEFAULT_KEY_LOADER;
        PowerMockito.mockStatic(VaultKeyLoaderFactory.class);
        PowerMockito.when(VaultKeyLoaderFactory.getVaultKeyLoader()).thenReturn(Optional.of(loader));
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
    public void testPublishFactAdminMessageOptions() {
        createClient()
                .flatMapCompletable(client -> client.publishFact(dnpContextRx, MPFBaseUtil.FACT_MESSAGE_TYPE,
                        new MPFBaseUtil.MessagePayload(), null))
                .test()
                .assertNoErrors();
        createClient()
                .flatMapCompletable(client -> client.publishFact(dnpContextRx, MPFBaseUtil.FACT_MESSAGE_TYPE,
                        new MPFBaseUtil.MessagePayload(), new AdminMessageOptions()))
                .test()
                .assertNoErrors();
        verify(messageClientRx, times(2)).publishFactAdminBase(eq(FACT_MESSAGE_TYPE),
                any(TLObject.class), any(AdminMessageOptions.class), eq(true), any(EventClientHolder.class));

        createClient()
                .flatMapCompletable(client -> client.publishFact(dnpContext, MPFBaseUtil.FACT_MESSAGE_TYPE,
                        new MPFBaseUtil.MessagePayload(), null).toCompletable())
                .test()
                .assertNoErrors();
        createClient()
                .flatMapCompletable(client -> client.publishFact(dnpContext, MPFBaseUtil.FACT_MESSAGE_TYPE,
                        new MPFBaseUtil.MessagePayload(), new AdminMessageOptions()).toCompletable())
                .test()
                .assertNoErrors();
        verify(messageClient, times(2)).publishFactAdminBase(eq(FACT_MESSAGE_TYPE),
                any(TLObject.class), any(AdminMessageOptions.class), eq(true), any(EventClientHolder.class));
    }

    @Test
    public void testPublishFactUnsafeAdminMessageOptions() {
        createClient()
                .flatMapCompletable(client -> client.publishFactUnsafe(header, MPFBaseUtil.FACT_MESSAGE_TYPE,
                        new MPFBaseUtil.MessagePayload(), null))
                .test()
                .assertNoErrors();
        createClient()
                .flatMapCompletable(client -> client.publishFactUnsafe(header, MPFBaseUtil.FACT_MESSAGE_TYPE,
                        new MPFBaseUtil.MessagePayload(), new AdminMessageOptions()))
                .test()
                .assertNoErrors();
        createClient()
                .flatMapCompletable(client -> client.publishFactUnsafe(header, MPFBaseUtil.FACT_MESSAGE_TYPE,
                        Json.encode(new MPFBaseUtil.MessagePayload()), new AdminMessageOptions()))
                .test()
                .assertNoErrors();
        createClient()
                .flatMapCompletable(client -> client.publishFactUnsafe(header, MPFBaseUtil.FACT_MESSAGE_TYPE,
                        new MPFBaseUtil.MessagePayload(), null, eventClientRx))
                .test()
                .assertNoErrors();
        createClient()
                .flatMapCompletable(client -> client.publishFactUnsafe(header, MPFBaseUtil.FACT_MESSAGE_TYPE,
                        new MPFBaseUtil.MessagePayload(), new AdminMessageOptions(), eventClientRx))
                .test()
                .assertNoErrors();
        createClient()
                .flatMapCompletable(client -> client.publishFactUnsafe(header, MPFBaseUtil.FACT_MESSAGE_TYPE,
                        Json.encode(new MPFBaseUtil.MessagePayload()), new AdminMessageOptions(), eventClientRx))
                .test()
                .assertNoErrors();
        verify(messageClientRx, times(6)).publishFactAdminBase(eq(FACT_MESSAGE_TYPE),
                any(TLObject.class), any(AdminMessageOptions.class), eq(false), any(EventClientHolder.class));
    }

    @Test
    public void testSendRequestAdminMessageOptions() {
        createClient()
                .flatMapCompletable(client -> client.sendRequest(dnpContextRx, DECIDER_MESSAGE_TYPE,
                        DECIDER_MESSAGE_SERVICE, new MPFBaseUtil.MessagePayload(), null))
                .test()
                .assertNoErrors();
        createClient()
                .flatMapCompletable(client -> client.sendRequest(dnpContextRx, DECIDER_MESSAGE_TYPE,
                        DECIDER_MESSAGE_SERVICE, new MPFBaseUtil.MessagePayload(), new AdminMessageOptions()))
                .test()
                .assertNoErrors();
        verify(messageClientRx, times(2)).sendRequestAdminBase(eq(DECIDER_MESSAGE_TYPE),
                eq(DECIDER_MESSAGE_SERVICE), any(TLObject.class), any(AdminMessageOptions.class), eq(true),
                any(EventClientHolder.class));

        createClient()
                .flatMapCompletable(client -> client.sendRequest(dnpContext, DECIDER_MESSAGE_TYPE,
                        DECIDER_MESSAGE_SERVICE, new MPFBaseUtil.MessagePayload(), null).toCompletable())
                .test()
                .assertNoErrors();
        createClient()
                .flatMapCompletable(client -> client.sendRequest(dnpContext, DECIDER_MESSAGE_TYPE,
                        DECIDER_MESSAGE_SERVICE, new MPFBaseUtil.MessagePayload(), new AdminMessageOptions()).toCompletable())
                .test()
                .assertNoErrors();
        verify(messageClient, times(2)).sendRequestAdminBase(eq(DECIDER_MESSAGE_TYPE),
                eq(DECIDER_MESSAGE_SERVICE), any(TLObject.class), any(AdminMessageOptions.class), eq(true),
                any(EventClientHolder.class));
    }

    @Test
    public void testSendRequestUnsafeAdminMessageOptions() {
        createClient()
                .flatMapCompletable(client -> client.sendRequestUnsafe(header, DECIDER_MESSAGE_TYPE,
                        DECIDER_MESSAGE_SERVICE, new MPFBaseUtil.MessagePayload(), (AdminMessageOptions) null))
                .test()
                .assertNoErrors();
        createClient()
                .flatMapCompletable(client -> client.sendRequestUnsafe(header, DECIDER_MESSAGE_TYPE,
                        DECIDER_MESSAGE_SERVICE, new MPFBaseUtil.MessagePayload(), new AdminMessageOptions()))
                .test()
                .assertNoErrors();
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
        verify(messageClientRx, times(4)).sendRequestAdminBase(eq(DECIDER_MESSAGE_TYPE),
                eq(DECIDER_MESSAGE_SERVICE), any(TLObject.class), any(AdminMessageOptions.class), eq(false),
                any(EventClientHolder.class));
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
                .flatMapCompletable(client ->
                        client.sendMessageUnsafe(dnpContextRx, outboundMpfMessage, headerV2 -> newAuthzToken))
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
                .flatMapCompletable(client ->
                        client.sendMessageUnsafe(dnpContextRx, outboundMpfMessage, headerV2 -> newAuthzToken))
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
                .flatMapCompletable(client ->
                        client.sendMessageUnsafe(dnpContextRx, outboundMpfMessage, headerV2 -> newAuthzToken))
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
    public void testSendMessagePresignedS3MessageFile_requestExpired() {
        String newAuthzToken = "testSendMessagePresignedS3MessageFile_requestExpired-authzToken";
        String presignedUrl = "testSendMessagePresignedS3MessageFile_requestExpired-presignedUrl";
        ForwardingOutboundMpfMessageV1 outboundMpfMessage = new ForwardingOutboundMpfMessageV1()
                .withData(new Data().withPresignedS3MessageFile(presignedUrl));
        when(s3ClientRx.getPresignedObjectBytes(eq(presignedUrl)))
                .thenReturn(Single.just(ExternalMessageClientImpl.EXPIRED_URL_CONTENTS.getBytes()));

        createClient()
                .flatMapCompletable(client ->
                        client.sendMessageUnsafe(dnpContextRx, outboundMpfMessage, headerV2 -> newAuthzToken))
                .test()
                .assertError(MPFRetryableException.class);
        Mockito.verify(messageClientRx, times(0))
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
                .thenReturn(Single.error(new RuntimeException("Failed to get pre-signed object bytes")));

        createClient()
                .flatMapCompletable(client ->
                        client.sendMessageUnsafe(dnpContextRx, outboundMpfMessage, headerV2 -> newAuthzToken))
                .test()
                .assertError(MPFRetryableException.class)
                .assertError(err -> err.getCause() instanceof RuntimeException);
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
                .flatMapCompletable(client ->
                        client.sendMessageUnsafe(dnpContextRx, outboundMpfMessage, headerV2 -> newAuthzToken))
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
                .flatMapCompletable(client ->
                        client.sendMessageUnsafe(dnpContextRx, null, headerV2 -> newAuthzToken))
                .test()
                .assertError(err -> err.getMessage().equals(ExternalMessageClientImpl.INVALID_NULL_OUTBOUND_DATA));
        createClient()
                .flatMapCompletable(client ->
                        client.sendMessageUnsafe(dnpContextRx, new ForwardingOutboundMpfMessageV1(), headerV2 -> newAuthzToken))
                .test()
                .assertError(err -> err.getMessage().equals(ExternalMessageClientImpl.INVALID_NULL_OUTBOUND_DATA));
        createClient().flatMapCompletable(client -> client.sendMessageUnsafe(dnpContextRx,
                        new ForwardingOutboundMpfMessageV1().withData(new Data()
                                .withDestinationTLRegion("targetRegion")), headerV2 -> newAuthzToken))
                .test()
                .assertError(err -> err.getMessage().equals(ExternalMessageClientImpl.INVALID_BLANK_OUTBOUND_FIELDS));
        Mockito.verify(messageClientRx, times(0))
                .sendMessageUnsafe(any(Message.class), any(EventClientRx.class));
        Mockito.verify(messageClientRx, times(0)).sendMessageUnsafe(any(Message.class));
        verify(s3ClientRx, times(0)).getPresignedObjectBytes(anyString());
    }

    @Test
    public void testTimerPublishFact() {
        MessageClientRxImpl messageClient = PowerMockito.mock(MessageClientRxImpl.class);
        TimerFactHolder timerFactHolder = new TimerFactHolder(messageClient,
                "messageType",
                null,
                "authz",
                "lp",
                "lc",
                "procNetworkId",
                "conextualOwner",
                "ownerId",
                "stack",
                "headerStack");

        PowerMockito.when(messageClient.timerPublishFact(any())).thenAnswer(inv -> {
            TimerFactHolder holder = inv.getArgument(0);
            assertThat(holder.getMessageClient(), is(messageClient));
            assertThat(holder.getMessageType(), is(timerFactHolder.getMessageType()));
            return Completable.complete();
        });

        createClient()
                .flatMapCompletable(client -> client.timerPublishFact(timerFactHolder))
                .test()
                .assertNoErrors();
    }

    @Test
    public void testTimerPublishRequest() {
        MessageClientRxImpl messageClient = PowerMockito.mock(MessageClientRxImpl.class);
        TimerRequestHolder timerRequestHolder = new TimerRequestHolder(messageClient,
                "messageType",
                "messageService",
                null,
                "authz",
                "lp",
                "lc",
                "procNetworkId",
                "conextualOwner",
                "ownerId",
                "stack",
                "headerStack",
                100,
                0,
                1000L);

        PowerMockito.when(messageClient.timerPublishRequest(any())).thenAnswer(inv -> {
            TimerRequestHolder holder = inv.getArgument(0);
            assertThat(holder.getMessageClient(), is(messageClient));
            assertThat(holder.getMessageType(), is(timerRequestHolder.getMessageType()));
            assertThat(holder.getMessageService(), is(timerRequestHolder.getMessageService()));
            return Completable.complete();
        });

        createClient()
                .flatMapCompletable(client -> client.timerPublishRequest(timerRequestHolder))
                .test()
                .assertNoErrors();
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

    private Single<ExternalMessageClient> createClient() {
        return Single.just(new ExternalMessageClientImpl())
                .flatMap(ExternalMessageClientImpl::initialize);
    }

    private DnpContextRx getContextFromClient(ExternalMessageClient client) {
        return Whitebox.getInternalState(client, DnpContextRx.class, ExternalMessageClientImpl.class);
    }
}
