package com.tracelink.dnp.sdk.context.transport.js;

import com.google.common.collect.Maps;
import com.tracelink.dnp.api.context.rx.DnpContextRx;
import com.tracelink.dnp.api.context.transport.rx.EventClientRx;
import com.tracelink.dnp.api.context.worldview.rx.S3ClientRx;
import com.tracelink.dnp.api.messages.v2.payload.MessageOptions;
import com.tracelink.dnp.featureflags.FeatureToggleClient;
import com.tracelink.dnp.sdk.config.MPFConfigRetriever;
import com.tracelink.dnp.sdk.context.JsTestBase;
import com.tracelink.dnp.sdk.context.JsTestEntity;
import com.tracelink.dnp.sdk.context.ModuleContext;
import com.tracelink.dnp.sdk.models.GenericTLObject;
import com.tracelink.dnp.sdk.models.Hello;
import com.tracelink.dnp.sdk.mpf.adapter.MessageAdapterV2Impl;
import com.tracelink.dnp.sdk.mpf.kafka.MPFKafkaProducer;
import com.tracelink.dnp.sdk.mpf.message.KafkaOutboundMessageWrapper;
import com.tracelink.dnp.sdk.mpf.message.MPFPayloadBase;
import com.tracelink.dnp.sdk.mpf.message.v1.MPFKafkaMessageInternal;
import com.tracelink.dnp.sdk.mpf.message.v1.MessageInternal;
import com.tracelink.dnp.sdk.mpf.message.v2.Message;
import com.tracelink.dnp.sdk.mpf.produce.ProducerRegistry;
import com.tracelink.dnp.sdk.mpf.utils.MPFS3Client;
import com.tracelink.dnp.sdk.mpf.utils.MPFS3Helper;
import com.tracelink.dnp.sdk.utils.JsonSchemaManager;
import com.tracelink.dnp.utils.parser.Json;
import com.tracelink.dnp.utils.parser.TypeReferences;
import io.micrometer.core.instrument.Timer;
import io.reactivex.Completable;
import io.reactivex.Single;
import io.reactivex.plugins.RxJavaPlugins;
import io.reactivex.schedulers.Schedulers;
import io.vertx.reactivex.kafka.client.producer.KafkaProducer;
import io.vertx.reactivex.kafka.client.producer.KafkaProducerRecord;
import org.apache.commons.lang3.tuple.Pair;
import org.graalvm.polyglot.proxy.ProxyObject;
import org.junit.Before;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.junit.runners.BlockJUnit4ClassRunner;
import org.mockito.ArgumentCaptor;
import org.mockito.Captor;
import org.mockito.Mock;
import org.mockito.Mockito;
import org.powermock.api.mockito.PowerMockito;
import org.powermock.core.classloader.annotations.PowerMockIgnore;
import org.powermock.core.classloader.annotations.PrepareForTest;
import org.powermock.modules.junit4.PowerMockRunner;
import org.powermock.modules.junit4.PowerMockRunnerDelegate;
import software.amazon.awssdk.awscore.exception.AwsServiceException;

import java.util.Map;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;

import static com.tracelink.dnp.sdk.mpf.utils.MPFBaseUtil.DECIDER_MESSAGE_SERVICE;
import static com.tracelink.dnp.sdk.mpf.utils.MPFBaseUtil.DECIDER_MESSAGE_TYPE;
import static com.tracelink.dnp.sdk.mpf.utils.MPFBaseUtil.FACT_MESSAGE_TYPE;
import static com.tracelink.dnp.sdk.mpf.utils.MPFBaseUtil.FACT_V1_MESSAGE_TYPE;
import static com.tracelink.dnp.sdk.mpf.utils.MPFBaseUtil.createMockDeciderMPFKafkaMessageInternal;
import static com.tracelink.dnp.sdk.mpf.utils.MPFBaseUtil.createMockFactMPFKafkaMessageInternal;
import static com.tracelink.dnp.sdk.mpf.utils.MPFBaseUtil.getMockRecordMetadata;
import static org.hamcrest.Matchers.emptyOrNullString;
import static org.hamcrest.Matchers.is;
import static org.hamcrest.Matchers.not;
import static org.hamcrest.Matchers.nullValue;
import static org.junit.Assert.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyBoolean;
import static org.mockito.ArgumentMatchers.anyList;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.atLeastOnce;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;
import static org.powermock.api.mockito.PowerMockito.whenNew;

@RunWith(PowerMockRunner.class)
@PowerMockRunnerDelegate(BlockJUnit4ClassRunner.class)
@PowerMockIgnore({"javax.management.*", "javax.net.ssl.*", "javax.crypto.*", "javax.security.*",
        "javax.xml.*", "com.sun.org.apache.xerces.*", "org.xml.*"})
@PrepareForTest({MPFConfigRetriever.class, ProducerRegistry.class, JsonSchemaManager.class, KafkaProducer.class,
        MPFKafkaProducer.class, MessageAdapterV2Impl.class})
@SuppressWarnings("unchecked")
public class MessageClientJsTest extends JsTestBase {

    private static final String scriptLocation = "src/test/resources/js/context/transport/messageClientTest.js";

    private JsTestEntity jsEntity;

    @Mock
    private KafkaProducer<Object, String> kafkaProducer;
    private static MessageAdapterV2Impl adapter;

    @Captor
    private static ArgumentCaptor<Message> s3MessageCaptor = ArgumentCaptor.forClass(Message.class);

    public MessageClientJsTest() {
        super(scriptLocation);
    }

    @Before
    public void beforeEach() throws Exception {
        super.beforeEach();

        ProducerRegistry producerRegistry = PowerMockito.mock(ProducerRegistry.class);
        PowerMockito.mockStatic(ProducerRegistry.class);
        when(ProducerRegistry.getInstance()).thenReturn(producerRegistry);
        kafkaProducer = mock(KafkaProducer.class);
        when(producerRegistry.getKafkaProducer()).thenReturn(Single.just(kafkaProducer));

        JsonSchemaManager jsonSchemaManager = PowerMockito.mock(JsonSchemaManager.class);
        PowerMockito.mockStatic(JsonSchemaManager.class);
        Mockito.when(JsonSchemaManager.getInstance(moduleContext)).thenReturn(jsonSchemaManager);
        Mockito.when(jsonSchemaManager.validateJson(any(), anyString(), anyString(), anyString(), any()))
                .thenReturn(Completable.complete());

        adapter = mock(MessageAdapterV2Impl.class);
        when(adapter.uploadMessageToS3(any(MPFPayloadBase.class)))
                .thenReturn(Single.just(Pair.of("s3_id", new Message())));
        when(adapter.uploadMessageToS3(any(ModuleContext.class), any(MPFPayloadBase.class), any(S3ClientRx.class),
                any(MPFS3Helper.class))).thenReturn(Single.just(Pair.of("s3_id", new Message())));
        when(adapter.createKafkaMessage(eq("s3_id"), any(Message.class), any()))
                .thenReturn(Single.just(new KafkaOutboundMessageWrapper("topic_name", "payload_json", "message_type")));
        whenNew(MessageAdapterV2Impl.class).withAnyArguments().thenReturn(adapter);

        jsEntity = createEntity();
    }

    @Test(timeout = TIMEOUT)
    public void testPublishFactV1Success() {
        String type = "publishFact";
        Hello hello = new Hello();

        MPFKafkaMessageInternal kafkaMessageInternal = createMockFactMPFKafkaMessageInternal(contextLogger);
        when(mpfs3Helper.saveMPFMessageToS3(any(MessageInternal.class), any(Timer.Sample.class),
                any(MPFS3Client.class)))
                .thenReturn(Single.just(kafkaMessageInternal));

        when(kafkaProducer.rxSend(any(KafkaProducerRecord.class))).thenReturn(Single.just(getMockRecordMetadata()));
        when(FeatureToggleClient.check(anyString(), anyBoolean(), any(DnpContextRx.class))).thenReturn(false);

        asyncExecuteV1(type, hello)
                .doOnSuccess(resp -> {
                    assertThat(resp, is(not(emptyOrNullString())));

                    Map<String, Object> map =
                            Json.decodeValue(resp, TypeReferences.MAP_STRING_OBJECT).orElse(Maps.newHashMap());
                    assertThat(map.get("type"), is(type));
                    assertThat(map.get("success"), is(true));
                    assertThat(map.get("error"), is(nullValue()));
                })
                .doOnError(Throwable::printStackTrace)
                .test()
                .awaitDone(5, TimeUnit.SECONDS)
                .assertNoErrors();
    }

    @Test(timeout = TIMEOUT)
    public void getMpfVersionV1Test() {
        String type = "getMpfVersion";
        Hello hello = new Hello();
        when(FeatureToggleClient.check(anyString(), anyBoolean(), any(DnpContextRx.class))).thenReturn(false);

        asyncExecuteV1(type, hello)
                .doOnSuccess(resp -> {
                    assertThat(resp, is(not(emptyOrNullString())));

                    Map<String, Object> map =
                            Json.decodeValue(resp, TypeReferences.MAP_STRING_OBJECT).orElse(Maps.newHashMap());
                    assertThat(map.get("type"), is(type));
                    assertThat(map.get("success"), is(true));
                    assertThat(map.get("error"), is(nullValue()));
                    assertThat(map.get("version"), is("V1"));
                })
                .doOnError(Throwable::printStackTrace)
                .test()
                .awaitDone(5, TimeUnit.SECONDS)
                .assertNoErrors();
    }

    @Test(timeout = TIMEOUT)
    public void getMpfVersionV2Test() {
        String type = "getMpfVersion";
        Hello hello = new Hello();

        asyncExecuteV1(type, hello)
                .doOnSuccess(resp -> {
                    assertThat(resp, is(not(emptyOrNullString())));

                    Map<String, Object> map =
                            Json.decodeValue(resp, TypeReferences.MAP_STRING_OBJECT).orElse(Maps.newHashMap());
                    assertThat(map.get("type"), is(type));
                    assertThat(map.get("success"), is(true));
                    assertThat(map.get("error"), is(nullValue()));
                    assertThat(map.get("version"), is("V2"));
                })
                .doOnError(Throwable::printStackTrace)
                .test()
                .awaitDone(5, TimeUnit.SECONDS)
                .assertNoErrors();
    }

    @Test(timeout = TIMEOUT)
    public void testPublishFactV1MessageOptionsFailure() {
        String type = "publishFact";
        Hello hello = new Hello();

        asyncExecuteV1(type, hello, new MessageOptions().withHeadersOverride(new EventClientRx.HeadersOverride()
                .withProcessNetworkId("pnwId")))
                .doOnSuccess(resp -> {
                    assertThat(resp, is(not(emptyOrNullString())));

                    Map<String, Object> map =
                            Json.decodeValue(resp, TypeReferences.MAP_STRING_OBJECT).orElse(Maps.newHashMap());
                    assertThat(map.get("type"), is(type));
                    assertThat(map.get("success"), is(false));
                    assertThat(map.get("error"), is(not(nullValue())));

                    Map<String, Object> error = (Map<String, Object>) map.get("error");
                    assertThat(error.get("message"), is("Message options is only compatible with V2 messages"));
                })
                .doOnError(Throwable::printStackTrace)
                .test()
                .awaitDone(5, TimeUnit.SECONDS)
                .assertNoErrors();
    }

    @Test(timeout = TIMEOUT)
    public void testPublishFactV2Success() {
        String type = "publishFact";
        Hello hello = new Hello();

        asyncExecuteV2(type, hello)
                .doOnSuccess(resp -> {
                    assertThat(resp, is(not(emptyOrNullString())));

                    Map<String, Object> map =
                            Json.decodeValue(resp, TypeReferences.MAP_STRING_OBJECT).orElse(Maps.newHashMap());
                    assertThat(map.get("type"), is(type));
                    assertThat(map.get("success"), is(true));
                    assertThat(map.get("error"), is(nullValue()));
                })
                .doOnError(Throwable::printStackTrace)
                .test()
                .awaitDone(5, TimeUnit.SECONDS)
                .assertNoErrors();
    }

    @Test(timeout = TIMEOUT)
    public void testPublishFactV2MessageOptionsSuccess() {
        String type = "publishFact";
        Hello hello = new Hello();

        asyncExecuteV2(type, hello, new MessageOptions().withHeadersOverride(new EventClientRx.HeadersOverride()
                .withProcessNetworkId("pnwId")))
                .doOnSuccess(resp -> {
                    assertThat(resp, is(not(emptyOrNullString())));

                    Map<String, Object> map =
                            Json.decodeValue(resp, TypeReferences.MAP_STRING_OBJECT).orElse(Maps.newHashMap());
                    assertThat(map.get("type"), is(type));
                    assertThat(map.get("success"), is(true));
                    assertThat(map.get("error"), is(nullValue()));
                })
                .doOnError(Throwable::printStackTrace)
                .test()
                .awaitDone(5, TimeUnit.SECONDS)
                .assertNoErrors();
    }

    @Test(timeout = TIMEOUT)
    public void testPublishFactV1Failure() {
        String type = "publishFact";
        Hello hello = new Hello();
        String exceptionMessage = "Test exception";

        MPFKafkaMessageInternal kafkaMessageInternal = createMockFactMPFKafkaMessageInternal(contextLogger);
        when(mpfs3Helper.saveMPFMessageToS3(any(MessageInternal.class), any(Timer.Sample.class),
                any(MPFS3Client.class)))
                .thenReturn(Single.just(kafkaMessageInternal));

        when(kafkaProducer.rxSend(any(KafkaProducerRecord.class))).thenReturn(Single.error(new Exception(exceptionMessage)));
        when(FeatureToggleClient.check(anyString(), anyBoolean(), any(DnpContextRx.class))).thenReturn(false);

        asyncExecuteV1(type, hello)
                .doOnSuccess(resp -> {
                    assertThat(resp, is(not(emptyOrNullString())));

                    Map<String, Object> map =
                            Json.decodeValue(resp, TypeReferences.MAP_STRING_OBJECT).orElse(Maps.newHashMap());
                    assertThat(map.get("type"), is(type));
                    assertThat(map.get("success"), is(false));
                    assertThat(map.get("error"), is(not(nullValue())));

                    Map<String, Object> error = (Map<String, Object>) map.get("error");
                    assertThat(error.get("message"), is(exceptionMessage));
                })
                .doOnError(Throwable::printStackTrace)
                .test()
                .awaitDone(5, TimeUnit.SECONDS)
                .assertNoErrors();
    }

    @Test(timeout = TIMEOUT)
    public void testPublishFactV2Failure() {
        String type = "publishFact";
        Hello hello = new Hello();
        String exceptionMessage = "Test exception";

        when(adapter.uploadMessageToS3(any(ModuleContext.class), any(MPFPayloadBase.class), any(S3ClientRx.class),
                any(MPFS3Helper.class)))
                .thenReturn(Single.error(() -> AwsServiceException.builder().message(exceptionMessage).build()));

        asyncExecuteV2(type, hello)
                .doOnSuccess(resp -> {
                    assertThat(resp, is(not(emptyOrNullString())));

                    Map<String, Object> map =
                            Json.decodeValue(resp, TypeReferences.MAP_STRING_OBJECT).orElse(Maps.newHashMap());
                    assertThat(map.get("type"), is(type));
                    assertThat(map.get("success"), is(false));
                    assertThat(map.get("error"), is(not(nullValue())));

                    Map<String, Object> error = (Map<String, Object>) map.get("error");
                    assertThat(error.get("message"), is(exceptionMessage));
                })
                .doOnError(Throwable::printStackTrace)
                .test()
                .awaitDone(5, TimeUnit.SECONDS)
                .assertNoErrors();
        verify(adapter, times(1)).uploadMessageToS3(any(ModuleContext.class),
                s3MessageCaptor.capture(), any(S3ClientRx.class), any(MPFS3Helper.class));
        Message outgoingMessage = s3MessageCaptor.getValue();
        verify(mpfs3Helper, atLeastOnce()).copyPresignedUrlsToMPFS3Location(anyList(),
                any(GenericTLObject.class), anyString(), eq(outgoingMessage.getMessageProcessingId()),
                eq(outgoingMessage.getContext().getPublishingOwnerId()),
                eq(outgoingMessage.getMessageProcessingStartedTime()),
                eq(outgoingMessage.getContext().getHeaders().getDataspace()), any(S3ClientRx.class));
    }

    @Test(timeout = TIMEOUT)
    public void testStartMessageProcessingSuccess() {
        when(FeatureToggleClient.check(anyString(), anyBoolean(), any(DnpContextRx.class))).thenReturn(false);
        RxJavaPlugins.setIoSchedulerHandler(scheduler -> Schedulers.from(Executors.newFixedThreadPool(5)));
        String type = "startMessageProcessing";
        Map<String, Object> hello = Map.of("data",
                ProxyObject.fromMap(Map.of("productCode", "productCode", "long", 1L)));

        MPFKafkaMessageInternal kafkaMessageInternal = createMockDeciderMPFKafkaMessageInternal(contextLogger);
        when(mpfs3Helper.saveMPFMessageToS3(any(MessageInternal.class), any(Timer.Sample.class),
                any(MPFS3Client.class)))
                .thenReturn(Single.just(kafkaMessageInternal));

        when(kafkaProducer.rxSend(any(KafkaProducerRecord.class))).thenReturn(Single.just(getMockRecordMetadata()));

        asyncExecute(type, DECIDER_MESSAGE_TYPE, hello, DECIDER_MESSAGE_SERVICE)
                .doOnSuccess(resp -> {
                    assertThat(resp, is(not(emptyOrNullString())));

                    Map<String, Object> map =
                            Json.decodeValue(resp, TypeReferences.MAP_STRING_OBJECT).orElse(Maps.newHashMap());
                    assertThat(map.get("type"), is(type));
                    assertThat(map.get("success"), is(true));
                    assertThat(map.get("error"), is(nullValue()));
                })
                .doOnError(Throwable::printStackTrace)
                .test()
                .awaitCount(1)
                .assertNoErrors();
    }

    @Test(timeout = TIMEOUT)
    public void testSendRequestSuccess() {
        RxJavaPlugins.setIoSchedulerHandler(scheduler -> Schedulers.from(Executors.newFixedThreadPool(5)));
        String type = "sendRequest";
        Map<String, Object> hello = Map.of("data",
                ProxyObject.fromMap(Map.of("productCode", "productCode", "long", 1L)));

        asyncExecute(type, DECIDER_MESSAGE_TYPE, hello, DECIDER_MESSAGE_SERVICE)
                .doOnSuccess(resp -> {
                    assertThat(resp, is(not(emptyOrNullString())));

                    Map<String, Object> map =
                            Json.decodeValue(resp, TypeReferences.MAP_STRING_OBJECT).orElse(Maps.newHashMap());
                    assertThat(map.get("type"), is(type));
                    assertThat(map.get("success"), is(true));
                    assertThat(map.get("error"), is(nullValue()));
                })
                .doOnError(Throwable::printStackTrace)
                .test()
                .awaitCount(1)
                .assertNoErrors();
        verify(adapter, times(1)).uploadMessageToS3(any(ModuleContext.class),
                s3MessageCaptor.capture(), any(S3ClientRx.class), any(MPFS3Helper.class));
        Message outgoingMessage = s3MessageCaptor.getValue();
        verify(mpfs3Helper, atLeastOnce()).copyPresignedUrlsToMPFS3Location(anyList(),
                any(GenericTLObject.class), anyString(), eq(outgoingMessage.getMessageProcessingId()),
                eq(outgoingMessage.getContext().getPublishingOwnerId()),
                eq(outgoingMessage.getMessageProcessingStartedTime()),
                eq(outgoingMessage.getContext().getHeaders().getDataspace()), any(S3ClientRx.class));
    }

    @Test(timeout = TIMEOUT)
    public void testSendRequestWithMessageOptionsSuccess() {
        RxJavaPlugins.setIoSchedulerHandler(scheduler -> Schedulers.from(Executors.newFixedThreadPool(5)));
        String type = "sendRequest";
        Map<String, Object> hello = Map.of("data",
                ProxyObject.fromMap(Map.of("productCode", "productCode", "long", 1L)));

        asyncExecute(type, DECIDER_MESSAGE_TYPE, hello, DECIDER_MESSAGE_SERVICE, new MessageOptions()
                .withHeadersOverride(new EventClientRx.HeadersOverride().withProcessNetworkId("pnwId")))
                .doOnSuccess(resp -> {
                    assertThat(resp, is(not(emptyOrNullString())));

                    Map<String, Object> map =
                            Json.decodeValue(resp, TypeReferences.MAP_STRING_OBJECT).orElse(Maps.newHashMap());
                    assertThat(map.get("type"), is(type));
                    assertThat(map.get("success"), is(true));
                    assertThat(map.get("error"), is(nullValue()));
                })
                .doOnError(Throwable::printStackTrace)
                .test()
                .awaitCount(1)
                .assertNoErrors();
        verify(adapter, times(1)).uploadMessageToS3(any(ModuleContext.class),
                s3MessageCaptor.capture(), any(S3ClientRx.class), any(MPFS3Helper.class));
        Message outgoingMessage = s3MessageCaptor.getValue();
        verify(mpfs3Helper, atLeastOnce()).copyPresignedUrlsToMPFS3Location(anyList(),
                any(GenericTLObject.class), anyString(), eq(outgoingMessage.getMessageProcessingId()),
                eq(outgoingMessage.getContext().getPublishingOwnerId()),
                eq(outgoingMessage.getMessageProcessingStartedTime()),
                eq(outgoingMessage.getContext().getHeaders().getDataspace()), any(S3ClientRx.class));
    }

    @Test(timeout = TIMEOUT)
    public void testStartMessageProcessingFailure() {
        String type = "startMessageProcessing";
        Hello hello = new Hello();
        String exceptionMessage = "Test exception";

        when(FeatureToggleClient.check(anyString(), anyBoolean(), any(DnpContextRx.class))).thenReturn(false);
        MPFKafkaMessageInternal kafkaMessageInternal = createMockDeciderMPFKafkaMessageInternal(contextLogger);
        when(mpfs3Helper.saveMPFMessageToS3(any(MessageInternal.class), any(Timer.Sample.class),
                any(MPFS3Client.class)))
                .thenReturn(Single.just(kafkaMessageInternal));

        when(kafkaProducer.rxSend(any(KafkaProducerRecord.class))).thenReturn(Single.error(new Exception(exceptionMessage)));

        asyncExecute(type, DECIDER_MESSAGE_TYPE, hello, DECIDER_MESSAGE_SERVICE)
                .doOnSuccess(resp -> {
                    assertThat(resp, is(not(emptyOrNullString())));

                    Map<String, Object> map =
                            Json.decodeValue(resp, TypeReferences.MAP_STRING_OBJECT).orElse(Maps.newHashMap());
                    assertThat(map.get("type"), is(type));
                    assertThat(map.get("success"), is(false));
                    assertThat(map.get("error"), is(not(nullValue())));

                    Map<String, Object> error = (Map<String, Object>) map.get("error");
                    assertThat(error.get("message"), is(exceptionMessage));
                })
                .doOnError(Throwable::printStackTrace)
                .test()
                .assertNoErrors();
    }

    @Test(timeout = TIMEOUT)
    public void testSendRequestFailure() {
        String type = "sendRequest";
        Hello hello = new Hello();
        String exceptionMessage = "Test exception";

        when(adapter.uploadMessageToS3(any(ModuleContext.class), any(MPFPayloadBase.class), any(S3ClientRx.class),
                any(MPFS3Helper.class)))
                .thenReturn(Single.error(() -> AwsServiceException.builder().message(exceptionMessage).build()));

        asyncExecute(type, DECIDER_MESSAGE_TYPE, hello, DECIDER_MESSAGE_SERVICE)
                .doOnSuccess(resp -> {
                    assertThat(resp, is(not(emptyOrNullString())));

                    Map<String, Object> map =
                            Json.decodeValue(resp, TypeReferences.MAP_STRING_OBJECT).orElse(Maps.newHashMap());
                    assertThat(map.get("type"), is(type));
                    assertThat(map.get("success"), is(false));
                    assertThat(map.get("error"), is(not(nullValue())));

                    Map<String, Object> error = (Map<String, Object>) map.get("error");
                    assertThat(error.get("message"), is(exceptionMessage));
                })
                .doOnError(Throwable::printStackTrace)
                .test()
                .assertNoErrors();
    }

    private Single<String> asyncExecuteV1(String type, Hello hello) {
        return asyncExecute(type, FACT_V1_MESSAGE_TYPE, hello, "");
    }

    private Single<String> asyncExecuteV1(String type, Hello hello, MessageOptions messageOptions) {
        return asyncExecute(type, FACT_V1_MESSAGE_TYPE, hello, "", messageOptions);
    }

    private Single<String> asyncExecuteV2(String type, Hello hello) {
        return asyncExecute(type, FACT_MESSAGE_TYPE, hello, "");
    }

    private Single<String> asyncExecuteV2(String type, Hello hello, MessageOptions messageOptions) {
        return asyncExecute(type, FACT_MESSAGE_TYPE, hello, "", messageOptions);
    }

    private Single<String> asyncExecute(String type, String messageType, Object hello, String messageService) {
        Map<String, Object> eventMap = Map.of(
                "type", type,
                "messageType", messageType,
                "payload", hello,
                "messageService", messageService);
        String event = Json.encode(eventMap).orElse("");
        return jsEntity.asyncExecute(event);
    }

    private Single<String> asyncExecute(String type, String messageType, Object hello, String messageService,
                                        MessageOptions messageOptions) {
        Map<String, Object> eventMap = Map.of(
                "type", type,
                "messageType", messageType,
                "payload", hello,
                "messageService", messageService,
                "messageOptions", messageOptions);
        String event = Json.encode(eventMap).orElse("");
        return jsEntity.asyncExecute(event);
    }
}
