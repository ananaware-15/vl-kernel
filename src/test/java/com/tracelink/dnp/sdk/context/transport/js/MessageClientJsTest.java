package com.tracelink.dnp.sdk.context.transport.js;

import com.google.common.collect.Maps;
import com.tracelink.dnp.api.TLObject;
import com.tracelink.dnp.sdk.config.MPFConfigRetriever;
import com.tracelink.dnp.sdk.config.MPFConfigRetrieverRegistry;
import com.tracelink.dnp.sdk.context.JsTestBase;
import com.tracelink.dnp.sdk.context.JsTestEntity;
import com.tracelink.dnp.sdk.context.MPFTestBaseHelper;
import com.tracelink.dnp.sdk.context.transport.MessageClientBase;
import com.tracelink.dnp.sdk.metrics.DefaultMetricRegistry;
import com.tracelink.dnp.sdk.models.Hello;
import com.tracelink.dnp.sdk.mpf.consume.MPFMessagePipelineManagerRegistry;
import com.tracelink.dnp.sdk.mpf.message.DNPMessageHeaderInternal;
import com.tracelink.dnp.sdk.mpf.message.MPFKafkaMessageInternal;
import com.tracelink.dnp.sdk.mpf.message.MessageInternal;
import com.tracelink.dnp.sdk.mpf.produce.ProducerRegistry;
import com.tracelink.dnp.sdk.mpf.utils.MPFS3HelperImpl;
import com.tracelink.dnp.sdk.mpf.utils.NotificationMessageUtils;
import com.tracelink.dnp.utils.parser.Json;
import com.tracelink.dnp.utils.parser.TypeReferences;
import io.reactivex.Single;
import io.vertx.micrometer.backends.BackendRegistries;
import io.vertx.reactivex.kafka.client.producer.KafkaProducer;
import io.vertx.reactivex.kafka.client.producer.KafkaProducerRecord;
import org.apache.kafka.clients.producer.Producer;
import org.junit.Before;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.junit.runners.BlockJUnit4ClassRunner;
import org.mockito.Mock;
import org.powermock.core.classloader.annotations.PowerMockIgnore;
import org.powermock.core.classloader.annotations.PrepareForTest;
import org.powermock.modules.junit4.PowerMockRunner;
import org.powermock.modules.junit4.PowerMockRunnerDelegate;

import java.util.Map;
import java.util.concurrent.TimeUnit;

import static com.tracelink.dnp.sdk.mpf.utils.MPFBaseUtil.createMockDeciderMPFKafkaMessageInternal;
import static com.tracelink.dnp.sdk.mpf.utils.MPFBaseUtil.getMockRecordMetadata;
import static org.hamcrest.Matchers.emptyOrNullString;
import static org.hamcrest.Matchers.is;
import static org.hamcrest.Matchers.not;
import static org.junit.Assert.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;
import static org.powermock.api.mockito.PowerMockito.mockStatic;
import static org.powermock.api.mockito.PowerMockito.whenNew;

@RunWith(PowerMockRunner.class)
@PowerMockRunnerDelegate(BlockJUnit4ClassRunner.class)
@PowerMockIgnore({"javax.management.*", "javax.net.ssl.*", "javax.crypto.*", "javax.security.*",
        "javax.xml.*", "com.sun.org.apache.xerces.*", "javax.xml.*", "org.xml.*"})
@PrepareForTest({MPFS3HelperImpl.class, MessageClientBase.class,
        ProducerRegistry.class, MPFConfigRetrieverRegistry.class, Producer.class,
        BackendRegistries.class, MPFConfigRetrieverRegistry.class, ProducerRegistry.class,
        KafkaProducer.class, MPFMessagePipelineManagerRegistry.class, DefaultMetricRegistry.class})
public class MessageClientJsTest extends JsTestBase {

    private static final String scriptLocation = "src/test/resources/js/context/transport/messageClientTest.js";

    private static MPFS3HelperImpl mpfs3Helper;
    private JsTestEntity jsEntity;

    @Mock
    private KafkaProducer<Object, Object> kafkaProducer;

    public MessageClientJsTest() {
        super(scriptLocation);
    }

    @Before
    public void beforeEach() throws Exception {
        super.beforeEach();

        MPFTestBaseHelper helper = new MPFTestBaseHelper();
        helper.init();

        mpfs3Helper = mock(MPFS3HelperImpl.class);
        MPFKafkaMessageInternal kafkaMessageInternal = createMockDeciderMPFKafkaMessageInternal();
        when(mpfs3Helper.saveMPFMessageToS3(any(MessageInternal.class)))
                .thenReturn(Single.just(kafkaMessageInternal));

        mockStatic(MPFS3HelperImpl.class);
        whenNew(MPFS3HelperImpl.class).withAnyArguments().thenReturn(mpfs3Helper);

        MPFConfigRetriever mpfConfigRetriever = mock(MPFConfigRetriever.class);
        MPFConfigRetrieverRegistry mpfConfigRetrieverRegistry = mock(MPFConfigRetrieverRegistry.class);
        when(mpfConfigRetrieverRegistry.getTlMpfConfigRetriever()).thenReturn(mpfConfigRetriever);

        mockStatic(MPFConfigRetrieverRegistry.class);
        when(MPFConfigRetrieverRegistry.getInstance()).thenReturn(mpfConfigRetrieverRegistry);

        //noinspection unchecked
        kafkaProducer = mock(KafkaProducer.class);

        ProducerRegistry producerRegistry = mock(ProducerRegistry.class);
        when(producerRegistry.getKafkaProducer()).thenReturn(Single.just(kafkaProducer));
        mockStatic(ProducerRegistry.class);
        when(ProducerRegistry.getInstance()).thenReturn(producerRegistry);

        mockStatic(NotificationMessageUtils.class);
        when(NotificationMessageUtils.createFactMessageInternal(any(), anyString(), any())).thenAnswer(inv -> {
            TLObject payload = inv.getArgument(2);

            MessageInternal internal = new MessageInternal();
            internal.setDnpMessageHeaderInternal(new DNPMessageHeaderInternal());
            internal.setPayload(Json.encode(payload).orElse(""));
            return Single.just(internal);
        });

        jsEntity = createEntity();
    }

    @Test//(timeout = TIMEOUT)
    public void testPublishFactSuccess() {
        String type = "publishFact";
        Hello hello = new Hello();

        when(kafkaProducer.rxSend(any(KafkaProducerRecord.class))).thenReturn(Single.just(getMockRecordMetadata()));

        asyncExecute(type, hello)
                .doOnSuccess(resp -> {
                    assertThat(resp, is(not(emptyOrNullString())));

                    Map<String, Object> map =
                            Json.decodeValue(resp, TypeReferences.MAP_STRING_OBJECT).orElse(Maps.newHashMap());
                    assertThat(map.get("success"), is(true));
                })
                .doOnError(Throwable::printStackTrace)
                .test()
                .awaitDone(5, TimeUnit.SECONDS)
                .assertNoErrors();
    }

    @Test
    public void testStartMessageProcessingSuccess() {
        String type = "startMessageProcessing";
        Hello hello = new Hello();

        asyncExecute(type, hello, "messageService")
                .doOnSuccess(resp -> {
                    assertThat(resp, is(not(emptyOrNullString())));
                })
                .doOnError(Throwable::printStackTrace)
                .test()
                .assertNoErrors();
    }

    private Single<String> asyncExecute(String type, Hello hello) {
        return asyncExecute(type, hello, "");
    }

    private Single<String> asyncExecute(String type, Hello hello, String messageService) {
        Map<String, Object> eventMap = Map.of(
                "type", type,
                "messageType", type,
                "payload", hello,
                "messageService", messageService);
        String event = Json.encode(eventMap).orElse("");
        return jsEntity.asyncExecute(event);
    }
}
