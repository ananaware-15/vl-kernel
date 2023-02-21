package com.tracelink.dnp.sdk.mpf;

import com.tracelink.dnp.adminutils.TimerFactHolder;
import com.tracelink.dnp.adminutils.TimerRequestHolder;
import com.tracelink.dnp.adminutils.mpf.ExternalMessageClient;
import com.tracelink.dnp.api.TLObject;
import com.tracelink.dnp.api.context.rx.DnpContextRx;
import com.tracelink.dnp.pojos.headers.HeaderContextV2;
import com.tracelink.dnp.pojos.headers.internalrequestheaderv2.HeadersInternalRequestHeaderV2;
import com.tracelink.dnp.sdk.authzclient.TestVaultKeyLoaderProvider;
import com.tracelink.dnp.sdk.authzclient.VaultKeyLoader;
import com.tracelink.dnp.sdk.context.ContextTestHelper;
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

import static com.tracelink.dnp.utils.DnpUtils.uuid;
import static org.hamcrest.Matchers.is;
import static org.hamcrest.Matchers.notNullValue;
import static org.hamcrest.Matchers.nullValue;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyString;

@RunWith(PowerMockRunner.class)
@PowerMockRunnerDelegate(BlockJUnit4ClassRunner.class)
@PowerMockIgnore({"com.sun.org.apache.xerces.*", "javax.xml.*", "org.xml.*", "javax.management.*", "javax.net.ssl.*"})
@PrepareForTest({VaultKeyLoaderFactory.class, ExternalMessageClientImpl.class})
public class ExternalMessageClientImplTest extends ContextTestHelper {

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
        VaultKeyLoader loader = TestVaultKeyLoaderProvider.DEFAULT_KEY_LOADER;
        PowerMockito.mockStatic(VaultKeyLoaderFactory.class);
        PowerMockito.when(VaultKeyLoaderFactory.getVaultKeyLoader()).thenReturn(Optional.of(loader));
        mockFeatureToggleClient();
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
    public void testSendMessageUnsafe() throws Exception {
        final Message message = MPFBaseUtil.createMockV2Message(contextLogger);

        MessageClientRxImpl messageClient = PowerMockito.mock(MessageClientRxImpl.class);
        PowerMockito.when(messageClient.sendMessageUnsafe(any(Message.class))).thenReturn(Completable.complete());
        PowerMockito.whenNew(MessageClientRxImpl.class).withAnyArguments().thenReturn(messageClient);

        createClient()
                .flatMapCompletable(client -> client.sendMessageUnsafe(Json.encode(message)))
                .test()
                .assertNoErrors();
        ArgumentCaptor<Message> messageCaptor = ArgumentCaptor.forClass(Message.class);
        Mockito.verify(messageClient, Mockito.times(1)).sendMessageUnsafe(messageCaptor.capture());
        Message capturedMessage = messageCaptor.getValue();
        assertEquals(message.getMessageProcessingId(), capturedMessage.getMessageProcessingId());
        assertEquals(message.getPayload(), capturedMessage.getPayload());
        assertEquals(message.getMessageType(), capturedMessage.getMessageType());
        assertEquals(message.getMessageService(), capturedMessage.getMessageService());
    }

    @Test
    public void testSendMessageUnsafe_missingContextFields() throws Exception {
        final Message message = MPFBaseUtil.createMockDeciderMessage(contextLogger);

        MessageClientRxImpl messageClient = PowerMockito.mock(MessageClientRxImpl.class);
        PowerMockito.when(messageClient.sendMessageUnsafe(any(Message.class))).thenReturn(Completable.complete());
        PowerMockito.whenNew(MessageClientRxImpl.class).withAnyArguments().thenReturn(messageClient);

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
                .assertError(err -> err.getCause().getMessage().equals( "Message context.headers is null"));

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
