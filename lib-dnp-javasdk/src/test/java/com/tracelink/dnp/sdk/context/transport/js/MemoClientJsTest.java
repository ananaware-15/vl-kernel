package com.tracelink.dnp.sdk.context.transport.js;

import com.tracelink.dnp.adminutils.redis.RedissonClientProvider;
import com.tracelink.dnp.adminutils.redis.RedissonClientRegistry;
import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.api.exceptions.BadRequestException;
import com.tracelink.dnp.api.exceptions.UnknownPolyglotException;
import com.tracelink.dnp.api.models.TLJsonObject;
import com.tracelink.dnp.pojos.headers.internalrequestheaderv2.HeadersInternalRequestHeaderV2;
import com.tracelink.dnp.sdk.context.JsTestBase;
import com.tracelink.dnp.sdk.context.JsTestEntity;
import com.tracelink.dnp.sdk.context.ModuleContext;
import com.tracelink.dnp.sdk.memos.MemoListenerCollection;
import com.tracelink.dnp.sdk.metrics.MetricRegistry;
import com.tracelink.dnp.sdk.utils.EventUtils;
import com.tracelink.dnp.sdk.utils.ModuleCollection;
import com.tracelink.dnp.sdk.utils.Utils;
import com.tracelink.dnp.testutils.UnitTestUtils;
import com.tracelink.dnp.utils.parser.JsonObject;
import io.reactivex.Single;
import org.junit.Before;
import org.junit.Test;
import org.junit.jupiter.api.AfterEach;
import org.junit.runners.BlockJUnit4ClassRunner;
import org.mockito.ArgumentCaptor;
import org.mockito.Mockito;
import org.powermock.api.mockito.PowerMockito;
import org.powermock.core.classloader.annotations.PowerMockIgnore;
import org.powermock.core.classloader.annotations.PrepareForTest;
import org.powermock.modules.junit4.PowerMockRunnerDelegate;
import org.redisson.api.RPatternTopicRx;
import org.redisson.api.RReliableTopicRx;
import org.redisson.api.RedissonRxClient;
import org.redisson.api.listener.MessageListener;

import java.util.Map;
import java.util.concurrent.atomic.AtomicReference;

import static com.tracelink.dnp.utils.DnpUtils.uuid;
import static org.hamcrest.MatcherAssert.assertThat;
import static org.hamcrest.Matchers.instanceOf;
import static org.hamcrest.Matchers.is;
import static org.hamcrest.Matchers.startsWith;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyInt;
import static org.mockito.ArgumentMatchers.anyString;

@PowerMockRunnerDelegate(BlockJUnit4ClassRunner.class)
@PowerMockIgnore({"com.sun.org.apache.xerces.*", "javax.xml.*", "org.xml.*", "javax.management.*", "javax.net.ssl.*"})
@PrepareForTest({RedissonClientRegistry.class, Utils.class})
public class MemoClientJsTest extends JsTestBase {

    private static final String SCRIPT_LOCATION = "src/test/resources/js/context/transport/memoClientTest.js";
    private static final String TOPIC_FIELD_HEADER = "header";
    private static final String TOPIC_FIELD_PAYLOAD = "payload";
    private static final String METRIC_MEMO_DISPATCH_PREFIX = "memo.tx.";
    private static final String TOPIC_NAME = "foo-bar-" + uuid();

    private RReliableTopicRx reliableTopicRx;
    private RPatternTopicRx patternTopicRx;
    private JsTestEntity jsEntity;
    private MemoListenerCollection memoListenerCollection;
    private ContextLogger handlerLogger;

    public MemoClientJsTest() {
        super(SCRIPT_LOCATION);
    }

    @Before
    public void beforeEach() throws Exception {
        super.beforeEach();

        Mockito.when(s3ClientRx.doesObjectExist(any(), anyString(), any())).thenReturn(Single.just(false));

        reliableTopicRx = Mockito.mock(RReliableTopicRx.class);
        patternTopicRx = Mockito.mock(RPatternTopicRx.class);
        RedissonRxClient redissonRxClient = Mockito.mock(RedissonRxClient.class);
        Mockito.when(redissonRxClient.getReliableTopic(anyString())).thenReturn(reliableTopicRx);
        Mockito.when(redissonRxClient.getPatternTopic(anyString())).thenReturn(patternTopicRx);
        RedissonClientProvider provider = Mockito.mock(RedissonClientProvider.class);
        Mockito.when(provider.getClient()).thenReturn(Single.just(redissonRxClient));
        PowerMockito.mockStatic(RedissonClientRegistry.class);
        PowerMockito.when(RedissonClientRegistry.getProvider()).thenReturn(provider);

        jsEntity = createEntity();

        handlerLogger = Mockito.spy(UnitTestUtils.createUnitTestLogger(getClass()));
        PowerMockito.mockStatic(Utils.class);
        PowerMockito.when(Utils.createLogger(any(HeadersInternalRequestHeaderV2.class), anyString(), any(ModuleContext.class)))
                .thenReturn(handlerLogger);

        memoListenerCollection = Mockito.mock(MemoListenerCollection.class);
        Mockito.when(memoListenerCollection.addListener(any(), any(), anyString()))
                .thenAnswer(inv -> inv.getArgument(2));
        Mockito.when(memoListenerCollection.addListener(any(), any(), anyInt()))
                .thenAnswer(inv -> String.valueOf(inv.getArgument(2)));
        ModuleCollection.addItems(moduleContext, memoListenerCollection);
    }

    @AfterEach
    public void afterEach() {
        super.afterEach();
        memoListenerCollection.close();
    }

    @SuppressWarnings("unchecked")
    @Test
    public void testDispatch() {
        AtomicReference<String> redisPayload = new AtomicReference<>();
        Mockito.when(reliableTopicRx.publish(any())).thenAnswer(inv -> {
            Object publishPayload = inv.getArgument(0);
            assertThat(publishPayload, is(instanceOf(String.class)));
            redisPayload.set((String) publishPayload);
            return io.reactivex.rxjava3.core.Single.just(1L);
        });

        AtomicReference<TLJsonObject> payloadRef = new AtomicReference<>();
        asyncExecute("dispatch", "")
                .flatMap(result -> TLJsonObject.tlFromJson(result).toSingle())
                .map(result -> {
                    assertThat(result.containsKey("id"), is(true));
                    assertThat(result.remove("count"), is(1));
                    payloadRef.set(result);
                    return result;
                })
                .test()
                .awaitCount(1)
                .assertNoErrors();

        Mockito.verify(reliableTopicRx).publish(any());
        TLJsonObject publishPayload = TLJsonObject.tlFromJson(redisPayload.get()).get();
        assertThat(publishPayload.containsKey(TOPIC_FIELD_HEADER), is(true));
        assertThat(publishPayload.containsKey(TOPIC_FIELD_PAYLOAD), is(true));

        EventUtils eventUtils = new EventUtils(dnpContextBuilder);
        var expectHeader = eventUtils.createHeaderV2(dnpContextBuilder.getHeader(), null, TOPIC_NAME);
        expectHeader.getContext().withAppName(null).withEventId(null).withTimestamp(null);

        var receivedHeader = publishPayload.getJsonObject(TOPIC_FIELD_HEADER).mapTo(HeadersInternalRequestHeaderV2.class).get();
        receivedHeader.getContext().withEventId(null).withTimestamp(null);
        assertThat(TLJsonObject.tlMapFrom(receivedHeader).get(), is(TLJsonObject.tlMapFrom(expectHeader).get()));
        assertThat(publishPayload.getJsonObject(TOPIC_FIELD_PAYLOAD), is(payloadRef.get()));

        var metricRegistry = ModuleCollection.getItem(moduleContext, MetricRegistry.class);
        ArgumentCaptor<String> metricName = ArgumentCaptor.forClass(String.class);
        ArgumentCaptor<Map<String, String>> metricTags = ArgumentCaptor.forClass(Map.class);
        Mockito.verify(metricRegistry, Mockito.atLeast(3)).summary(metricName.capture(), metricTags.capture());
        assertThat(metricName.getAllValues().get(2), is(METRIC_MEMO_DISPATCH_PREFIX + TOPIC_NAME));

        ArgumentCaptor<String> logMsg = ArgumentCaptor.forClass(String.class);
        Mockito.verify(contextLogger).trace(logMsg.capture());
        assertThat(logMsg.getValue(), is(startsWith("MemoClient dispatch topic=" + TOPIC_NAME)));
    }

    @Test
    public void testAddListenerSuccess() {
        String listenerId = uuid();
        AtomicReference<MessageListener<String>> messageListenerRef = new AtomicReference<>();
        Mockito.when(reliableTopicRx.addListener(any(), any())).thenAnswer(inv -> {
            MessageListener<String> messageListener = inv.getArgument(1);
            messageListenerRef.set(messageListener);
            return io.reactivex.rxjava3.core.Single.just(listenerId);
        });

        asyncExecute("addListener", "success")
                .flatMap(result -> TLJsonObject.tlFromJson(result).toSingle())
                .map(result -> {
                    assertThat(result.containsKey("listenerId"), is(true));
                    assertThat(result.getString("listenerId"), is(listenerId));
                    return result;
                })
                .test()
                .awaitCount(1)
                .assertNoErrors();

        // Mock receive a message on the topic
        TLJsonObject memoPayload = new TLJsonObject().put("key", "value");
        String payload = new TLJsonObject()
                .put(TOPIC_FIELD_HEADER, TLJsonObject.tlMapFrom(dnpContextBuilder.getHeader()).get())
                .put(TOPIC_FIELD_PAYLOAD, memoPayload)
                .toString();

        MessageListener<String> messageListener = messageListenerRef.get();
        messageListener.onMessage(TOPIC_NAME, payload);

        ArgumentCaptor<String> warnMsg = ArgumentCaptor.forClass(String.class);
        Mockito.verify(handlerLogger).warn(warnMsg.capture());
        assertThat(warnMsg.getValue(), is("Received: " + memoPayload + " exists: false"));
    }

    @Test
    public void testAddListenerInvalidListener() {
        asyncExecute("addListener", "invalidListenerFunc")
                .doOnError(Throwable::printStackTrace)
                .test()
                .awaitCount(1)
                .assertError(UnknownPolyglotException.class);

        asyncExecute("addListener", "invalidListenerValue")
                .doOnError(Throwable::printStackTrace)
                .test()
                .awaitCount(1)
                .assertError(UnknownPolyglotException.class);
    }

    private Single<String> asyncExecute(String testName, String subTest) {
        JsonObject testData = new JsonObject()
                .put("test", testName)
                .put("subTest", subTest)
                .put("topic", TOPIC_NAME);
        return jsEntity.asyncExecute(testData.toString());
    }
}
