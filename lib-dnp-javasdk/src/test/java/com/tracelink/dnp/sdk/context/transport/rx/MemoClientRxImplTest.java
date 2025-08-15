package com.tracelink.dnp.sdk.context.transport.rx;

import com.tracelink.dnp.adminutils.redis.RedissonClientProvider;
import com.tracelink.dnp.adminutils.redis.RedissonClientRegistry;
import com.tracelink.dnp.api.context.headers.MemoHeaders;
import com.tracelink.dnp.api.context.rx.DnpContextRx;
import com.tracelink.dnp.api.context.transport.rx.MemoClientRx;
import com.tracelink.dnp.api.memos.MemoDispatchListenerRx;
import com.tracelink.dnp.api.memos.MemoListenerRx;
import com.tracelink.dnp.api.models.TLJsonObject;
import com.tracelink.dnp.pojos.headers.internalrequestheaderv2.HeadersInternalRequestHeaderV2;
import com.tracelink.dnp.sdk.context.JavaTestBase;
import com.tracelink.dnp.sdk.metrics.MetricRegistry;
import com.tracelink.dnp.sdk.utils.InternalHeadersUtils;
import com.tracelink.dnp.sdk.utils.ModuleCollection;
import com.tracelink.dnp.sdk.utils.TestUtils;
import io.reactivex.Completable;
import io.reactivex.Single;
import io.vertx.micrometer.backends.BackendRegistries;
import org.junit.After;
import org.junit.Before;
import org.junit.BeforeClass;
import org.junit.Test;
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

import java.util.Map;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;
import java.util.stream.Collectors;

import static com.tracelink.dnp.sdk.context.transport.rx.MemoClientRxImpl.METRIC_MEMO_DISPATCH_PREFIX;
import static com.tracelink.dnp.sdk.context.transport.rx.MemoClientRxImpl.METRIC_MEMO_HANDLE_PREFIX;
import static com.tracelink.dnp.sdk.context.transport.rx.MemoClientRxImpl.METRIC_MEMO_PROCESS_PREFIX;
import static com.tracelink.dnp.sdk.context.transport.rx.MemoClientRxImpl.TOPIC_FIELD_HEADER;
import static com.tracelink.dnp.sdk.context.transport.rx.MemoClientRxImpl.TOPIC_FIELD_PAYLOAD;
import static com.tracelink.dnp.utils.DnpUtils.uuid;
import static org.hamcrest.MatcherAssert.assertThat;
import static org.hamcrest.Matchers.instanceOf;
import static org.hamcrest.Matchers.is;
import static org.hamcrest.Matchers.notNullValue;
import static org.hamcrest.Matchers.startsWith;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.eq;

@SuppressWarnings("unchecked")
@PowerMockRunnerDelegate(BlockJUnit4ClassRunner.class)
@PowerMockIgnore({"com.sun.org.apache.xerces.*", "javax.xml.*", "org.xml.*", "javax.management.*", "javax.net.ssl.*"})
@PrepareForTest({RedissonClientRegistry.class})
public class MemoClientRxImplTest extends JavaTestBase {

    private static final String TOPIC_NAME = "foo-bar-" + uuid();
    private RReliableTopicRx reliableTopicRx;
    private RPatternTopicRx patternTopicRx;
    private MetricRegistry metricRegistry;

    @BeforeClass
    public static void beforeAll() {
        TestUtils.setupMicrometerMetrics();
    }

    @Before
    public void beforeEach() throws Exception {
        super.beforeEach();

        reliableTopicRx = Mockito.mock(RReliableTopicRx.class);
        patternTopicRx = Mockito.mock(RPatternTopicRx.class);
        RedissonRxClient redissonRxClient = Mockito.mock(RedissonRxClient.class);
        Mockito.when(redissonRxClient.getReliableTopic(anyString())).thenReturn(reliableTopicRx);
        Mockito.when(redissonRxClient.getPatternTopic(anyString())).thenReturn(patternTopicRx);
        RedissonClientProvider provider = Mockito.mock(RedissonClientProvider.class);
        Mockito.when(provider.getClient()).thenReturn(Single.just(redissonRxClient));
        PowerMockito.mockStatic(RedissonClientRegistry.class);
        PowerMockito.when(RedissonClientRegistry.getProvider()).thenReturn(provider);

        metricRegistry = Mockito.spy(new MetricRegistry(moduleContext));
        ModuleCollection.addItems(moduleContext, metricRegistry);
    }

    @After
    public void afterEach() {
        super.afterEach();
        ModuleCollection.removeAll(moduleContext);
        BackendRegistries.getDefaultNow().clear();
    }

    @SuppressWarnings("unchecked")
    @Test
    public void testDispatchSuccess() {
        var header = createRequestHeader();
        MemoClientRx memoClientRx = createClient(header);
        TLJsonObject payload = new TLJsonObject()
                .put("key1", "value1")
                .put("key2", "value2");

        AtomicReference<String> redisPayload = new AtomicReference<>();
        Mockito.when(reliableTopicRx.publish(any())).thenAnswer(inv -> {
            Object publishPayload = inv.getArgument(0);
            assertThat(publishPayload, is(instanceOf(String.class)));
            redisPayload.set((String) publishPayload);
            return io.reactivex.rxjava3.core.Single.just(1L);
        });

        memoClientRx.dispatch(TOPIC_NAME, payload)
                .test()
                .assertNoErrors();

        Mockito.verify(reliableTopicRx).publish(any());
        TLJsonObject publishPayload = TLJsonObject.tlFromJson(redisPayload.get()).get();
        assertThat(publishPayload.containsKey(TOPIC_FIELD_HEADER), is(true));
        assertThat(publishPayload.containsKey(TOPIC_FIELD_PAYLOAD), is(true));

        var expectHeader = TLJsonObject.tlMapFrom(InternalHeadersUtils.cloneHeaders(header).withEventName(TOPIC_NAME)).get();
        assertThat(publishPayload.getJsonObject(TOPIC_FIELD_HEADER), is(expectHeader));
        assertThat(publishPayload.getJsonObject(TOPIC_FIELD_PAYLOAD), is(payload));

        ArgumentCaptor<String> metricName = ArgumentCaptor.forClass(String.class);
        ArgumentCaptor<Map<String, String>> metricTags = ArgumentCaptor.forClass(Map.class);
        Mockito.verify(metricRegistry).summary(metricName.capture(), metricTags.capture());
        assertThat(metricName.getValue(), is(METRIC_MEMO_DISPATCH_PREFIX + TOPIC_NAME));

        ArgumentCaptor<String> logMsg = ArgumentCaptor.forClass(String.class);
        Mockito.verify(contextLogger).trace(logMsg.capture());
        assertThat(logMsg.getValue(), is(startsWith("MemoClient dispatch topic=" + TOPIC_NAME)));
    }

    @Test
    public void testDispatchParameterChecks() {
        MemoClientRx memoClientRx = createClient(createRequestHeader());
        TLJsonObject payload = new TLJsonObject()
                .put("key1", "value1")
                .put("key2", "value2");

        memoClientRx.dispatch(null, payload)
                .test()
                .assertError(IllegalArgumentException.class)
                .assertErrorMessage("Topic cannot be null or empty");

        memoClientRx.dispatch("", payload)
                .test()
                .assertError(IllegalArgumentException.class)
                .assertErrorMessage("Topic cannot be null or empty");

        memoClientRx.dispatch("    ", payload)
                .test()
                .assertError(IllegalArgumentException.class)
                .assertErrorMessage("Topic cannot be null or empty");

        memoClientRx.dispatch(TOPIC_NAME, null)
                .test()
                .assertError(IllegalArgumentException.class)
                .assertErrorMessage("Payload cannot be null");
    }

    @Test
    public void testAddListenerSuccess() {
        TestListener listener = new TestListener();

        String listenerId = uuid();
        Mockito.when(reliableTopicRx.addListener(any(Class.class), any()))
                .thenReturn(io.reactivex.rxjava3.core.Single.just(listenerId));

        MemoClientRx memoClientRx = createClient(createRequestHeader());
        memoClientRx.addListener(TOPIC_NAME, TLJsonObject.class, listener)
                .test()
                .assertNoErrors();

        Mockito.verify(reliableTopicRx).addListener(eq(String.class), any());

        ArgumentCaptor<String> logMsg = ArgumentCaptor.forClass(String.class);
        ArgumentCaptor<Object> logArg0 = ArgumentCaptor.forClass(Object.class);
        ArgumentCaptor<Object> logArg1 = ArgumentCaptor.forClass(Object.class);
        Mockito.verify(contextLogger).info(logMsg.capture(), logArg0.capture(), logArg1.capture());
        assertThat(logMsg.getValue(), is("MemoClient added listener [{}] on [{}]"));
        assertThat(logArg0.getValue(), is(notNullValue()));
        assertThat(logArg1.getValue(), is(TOPIC_NAME));
    }

    @Test
    public void testAddPatternListenerSuccess() {
        TestListener listener = new TestListener();

        int listenerId = 12345;
        Mockito.when(patternTopicRx.addListener(any(Class.class), any()))
                .thenReturn(io.reactivex.rxjava3.core.Single.just(listenerId));

        String topicName = "foo*";
        MemoClientRx memoClientRx = createClient(createRequestHeader());
        memoClientRx.addListener(topicName, TLJsonObject.class, listener)
                .test()
                .assertNoErrors();

        Mockito.verify(patternTopicRx).addListener(eq(String.class), any());

        ArgumentCaptor<String> logMsg = ArgumentCaptor.forClass(String.class);
        ArgumentCaptor<Object> logArg0 = ArgumentCaptor.forClass(Object.class);
        ArgumentCaptor<Object> logArg1 = ArgumentCaptor.forClass(Object.class);
        Mockito.verify(contextLogger).info(logMsg.capture(), logArg0.capture(), logArg1.capture());
        assertThat(logMsg.getValue(), is("MemoClient added listener [{}] on [{}]"));
        assertThat(logArg0.getValue(), is(notNullValue()));
        assertThat(logArg1.getValue(), is(topicName));
    }

    @Test
    public void testAddListenerParameterChecks() {
        TestListener listener = new TestListener();

        MemoClientRx memoClientRx = createClient(createRequestHeader());
        memoClientRx.addListener(null, TLJsonObject.class, listener)
                .test()
                .assertError(IllegalArgumentException.class)
                .assertErrorMessage("Topic cannot be null or empty");

        memoClientRx.addListener(" ", TLJsonObject.class, listener)
                .test()
                .assertError(IllegalArgumentException.class)
                .assertErrorMessage("Topic cannot be null or empty");

        memoClientRx.addListener(TOPIC_NAME, null, listener)
                .test()
                .assertError(IllegalArgumentException.class)
                .assertErrorMessage("PayloadType cannot be null");

        memoClientRx.addListener(TOPIC_NAME, TLJsonObject.class, null)
                .test()
                .assertError(IllegalArgumentException.class)
                .assertErrorMessage("Listener cannot be null");

        MemoListenerRx<TLJsonObject> mockListener = Mockito.mock(MemoListenerRx.class);
        memoClientRx.addListener(TOPIC_NAME, TLJsonObject.class, mockListener)
                .test()
                .assertError(IllegalArgumentException.class)
                .assertError(ex -> ex.getMessage().startsWith("Unsupported listener type: "));
    }

    @Test
    public void testReceiveMemoProcessSuccess() throws InterruptedException {
        // Setup listener
        AtomicReference<MemoHeaders> memoHeadersRef = new AtomicReference<>();
        AtomicReference<TLJsonObject> receivedMemoRef = new AtomicReference<>();
        CountDownLatch countDownLatch = new CountDownLatch(1);
        TestListener listener = new TestListener(memoHeadersRef, receivedMemoRef, countDownLatch, null);

        Mockito.when(reliableTopicRx.addListener(any(Class.class), any()))
                .thenReturn(io.reactivex.rxjava3.core.Single.just(uuid()));

        AtomicReference<String> listenerIdRef = new AtomicReference<>();
        var header = createRequestHeader();
        MemoClientRx memoClientRx = createClient(header);
        memoClientRx.addListener(TOPIC_NAME, TLJsonObject.class, listener)
                .doOnSuccess(listenerIdRef::set)
                .test()
                .assertNoErrors();

        // Simulate receiving a message on the topic
        TLJsonObject payload = new TLJsonObject()
                .put("key1", "value1")
                .put("key2", "value2");

        String redisPayload = new TLJsonObject()
                .put(TOPIC_FIELD_HEADER, TLJsonObject.tlMapFrom(header).get())
                .put(TOPIC_FIELD_PAYLOAD, payload)
                .toString();

        var listenerMap = ((MemoClientRxImpl) memoClientRx).getRedisListenerMap();
        assertThat(listenerMap.containsKey(listenerIdRef.get()), is(true));
        var info = listenerMap.get(listenerIdRef.get());
        info.getMessageListener().onMessage(TOPIC_NAME, redisPayload);

        // Wait for listener to receive the message and assert it matches the expected payload
        boolean await = countDownLatch.await(5, TimeUnit.SECONDS);
        assertThat(await, is(true));
        assertThat(receivedMemoRef.get(), is(payload));
        assertThat(memoHeadersRef.get().memoTopic(), is(TOPIC_NAME));

        // Verify metrics
        var meters = BackendRegistries.getDefaultNow().getMeters().stream()
                .filter(m -> m.getId().getName().contains(TOPIC_NAME))
                .collect(Collectors.toList());
        assertThat(meters.size(), is(2));

        var names = meters.stream().map(m -> m.getId().getName()).collect(Collectors.toList());
        assertThat(names.stream().filter(n -> n.contains(METRIC_MEMO_PROCESS_PREFIX)).count(), is(1L));
        assertThat(names.stream().filter(n -> n.contains(METRIC_MEMO_HANDLE_PREFIX)).count(), is(1L));

        meters.forEach(meter -> {
            AtomicBoolean successTag = new AtomicBoolean(false);
            AtomicBoolean topicTag = new AtomicBoolean(false);

            meter.getId().getTags().forEach(tag -> {
                if (tag.getKey().equals("isSuccess")) {
                    assertThat(tag.getValue(), is("true"));
                    successTag.set(true);
                } else if (tag.getKey().equals("topic")) {
                    assertThat(tag.getValue(), is(TOPIC_NAME));
                    topicTag.set(true);
                }
            });
            assertThat("Expecting 'isSuccess' tag", successTag.get(), is(true));
            assertThat("Expecting 'topic' tag", topicTag.get(), is(true));
        });
    }

    @Test
    public void testReceiveMemoProcessException() throws InterruptedException {
        // Setup listener
        AtomicReference<MemoHeaders> memoHeadersRef = new AtomicReference<>();
        AtomicReference<TLJsonObject> receivedMemoRef = new AtomicReference<>();
        CountDownLatch countDownLatch = new CountDownLatch(1);
        Exception error = new RuntimeException("Expected exception");
        TestListener listener = new TestListener(memoHeadersRef, receivedMemoRef, countDownLatch, error);

        Mockito.when(reliableTopicRx.addListener(any(Class.class), any()))
                .thenReturn(io.reactivex.rxjava3.core.Single.just(uuid()));

        AtomicReference<String> listenerIdRef = new AtomicReference<>();
        var header = createRequestHeader();
        MemoClientRx memoClientRx = createClient(header);
        memoClientRx.addListener(TOPIC_NAME, TLJsonObject.class, listener)
                .doOnSuccess(listenerIdRef::set)
                .test()
                .assertNoErrors();

        // Simulate receiving a message on the topic
        TLJsonObject payload = new TLJsonObject()
                .put("key1", "value1")
                .put("key2", "value2");

        String redisPayload = new TLJsonObject()
                .put(TOPIC_FIELD_HEADER, TLJsonObject.tlMapFrom(header).get())
                .put(TOPIC_FIELD_PAYLOAD, payload)
                .toString();

        var listenerMap = ((MemoClientRxImpl) memoClientRx).getRedisListenerMap();
        assertThat(listenerMap.containsKey(listenerIdRef.get()), is(true));
        var info = listenerMap.get(listenerIdRef.get());
        info.getMessageListener().onMessage(TOPIC_NAME, redisPayload);

        // Wait for listener to receive the message and assert it matches the expected payload
        boolean await = countDownLatch.await(5, TimeUnit.SECONDS);
        assertThat(await, is(true));
        assertThat(receivedMemoRef.get(), is(payload));
        assertThat(memoHeadersRef.get().memoTopic(), is(TOPIC_NAME));

        ArgumentCaptor<String> logMsg = ArgumentCaptor.forClass(String.class);
        ArgumentCaptor<Throwable> logEx = ArgumentCaptor.forClass(Throwable.class);
        Mockito.verify(contextLogger, Mockito.atLeastOnce()).error(logMsg.capture(), logEx.capture());
        assertThat(logMsg.getValue(), is(String.format("MemoClient listener failed to process memo [%s]", TOPIC_NAME)));
        assertThat(logEx.getValue(), is(error));

        // Verify metrics
        var meters = BackendRegistries.getDefaultNow().getMeters().stream()
                .filter(m -> m.getId().getName().contains(TOPIC_NAME))
                .collect(Collectors.toList());
        assertThat(meters.size(), is(2));

        var names = meters.stream().map(m -> m.getId().getName()).collect(Collectors.toList());
        assertThat(names.stream().filter(n -> n.contains(METRIC_MEMO_PROCESS_PREFIX)).count(), is(1L));
        assertThat(names.stream().filter(n -> n.contains(METRIC_MEMO_HANDLE_PREFIX)).count(), is(1L));

        meters.forEach(meter -> {
            AtomicBoolean successTag = new AtomicBoolean(false);
            AtomicBoolean topicTag = new AtomicBoolean(false);

            meter.getId().getTags().forEach(tag -> {
                if (tag.getKey().equals("isSuccess")) {
                    assertThat(tag.getValue(), is("false"));
                    successTag.set(true);
                } else if (tag.getKey().equals("topic")) {
                    assertThat(tag.getValue(), is(TOPIC_NAME));
                    topicTag.set(true);
                }
            });
            assertThat("Expecting 'isSuccess' tag", successTag.get(), is(true));
            assertThat("Expecting 'topic' tag", topicTag.get(), is(true));
        });
    }

    private MemoClientRx createClient(HeadersInternalRequestHeaderV2 headerV2) {
        return new MemoClientRxImpl(dnpContextBuilder.withHeader(headerV2));
    }

    private static class TestListener implements MemoDispatchListenerRx<TLJsonObject> {
        private final AtomicReference<MemoHeaders> memoHeadersRef;
        private final AtomicReference<TLJsonObject> receivedMemoRef;
        private final CountDownLatch countDownLatch;
        private final Exception error;

        TestListener() {
            this(null, null, null, null);
        }

        TestListener(AtomicReference<MemoHeaders> memoHeadersRef,
                     AtomicReference<TLJsonObject> receivedMemoRef,
                     CountDownLatch countDownLatch,
                     Exception error) {
            this.receivedMemoRef = receivedMemoRef;
            this.memoHeadersRef = memoHeadersRef;
            this.countDownLatch = countDownLatch;
            this.error = error;
        }

        @Override
        public Completable processMemo(DnpContextRx context, TLJsonObject memo) {
            return Completable.fromAction(() -> {
                memoHeadersRef.set(context.headers().memo());
                receivedMemoRef.set(memo);
                countDownLatch.countDown();
                if (error != null) {
                    throw error;
                }
            });
        }
    }
}
