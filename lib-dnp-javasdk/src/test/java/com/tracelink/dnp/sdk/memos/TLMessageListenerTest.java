package com.tracelink.dnp.sdk.memos;

import com.tracelink.dnp.adminutils.redis.RedissonClientRegistry;
import com.tracelink.dnp.api.context.headers.MemoHeaders;
import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.api.context.rx.DnpContextRx;
import com.tracelink.dnp.api.memos.MemoDispatchListenerRx;
import com.tracelink.dnp.api.models.TLJsonObject;
import com.tracelink.dnp.pojos.headers.internalrequestheaderv2.HeadersInternalRequestHeaderV2;
import com.tracelink.dnp.sdk.context.JavaTestBase;
import com.tracelink.dnp.sdk.context.ModuleContext;
import com.tracelink.dnp.sdk.metrics.MetricRegistry;
import com.tracelink.dnp.sdk.utils.TestUtils;
import com.tracelink.dnp.sdk.utils.Utils;
import com.tracelink.dnp.testutils.UnitTestUtils;
import io.reactivex.Completable;
import io.vertx.micrometer.backends.BackendRegistries;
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

import java.io.Closeable;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;
import java.util.stream.Collectors;

import static com.tracelink.dnp.sdk.memos.MemoConstants.METRIC_MEMO_HANDLE_PREFIX;
import static com.tracelink.dnp.sdk.memos.MemoConstants.METRIC_MEMO_PROCESS_PREFIX;
import static com.tracelink.dnp.sdk.memos.MemoConstants.TOPIC_FIELD_HEADER;
import static com.tracelink.dnp.sdk.memos.MemoConstants.TOPIC_FIELD_PAYLOAD;
import static com.tracelink.dnp.utils.DnpUtils.uuid;
import static org.hamcrest.MatcherAssert.assertThat;
import static org.hamcrest.Matchers.instanceOf;
import static org.hamcrest.Matchers.is;
import static org.hamcrest.Matchers.startsWith;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyString;

//@SuppressWarnings("unchecked")
@PowerMockRunnerDelegate(BlockJUnit4ClassRunner.class)
@PowerMockIgnore({"com.sun.org.apache.xerces.*", "javax.xml.*", "org.xml.*", "javax.management.*", "javax.net.ssl.*"})
@PrepareForTest({RedissonClientRegistry.class, Utils.class})
public class TLMessageListenerTest extends JavaTestBase {

    private static final String TOPIC_NAME = "foo-bar-" + uuid();
    private MetricRegistry metricRegistry;
    private ContextLogger handlerLogger;

    @BeforeClass
    public static void beforeAll() {
        TestUtils.setupMicrometerMetrics();
    }

    @Before
    public void beforeEach() throws Exception {
        super.beforeEach();

        metricRegistry = Mockito.spy(new MetricRegistry(moduleContext));

        handlerLogger = Mockito.spy(UnitTestUtils.createUnitTestLogger(getClass()));
        PowerMockito.mockStatic(Utils.class);
        PowerMockito.when(Utils.createLogger(any(HeadersInternalRequestHeaderV2.class), anyString(), any(ModuleContext.class)))
                .thenReturn(handlerLogger);
    }

    @Test
    public void testOnMessage_ProcessSuccess() throws InterruptedException {
        AtomicReference<MemoHeaders> memoHeadersRef = new AtomicReference<>();
        AtomicReference<TLJsonObject> receivedMemoRef = new AtomicReference<>();
        CountDownLatch countDownLatch = new CountDownLatch(1);
        var listener = createMessageListener(memoHeadersRef, receivedMemoRef, countDownLatch, null);

        // Simulate receiving a message on the topic
        TLJsonObject payload = new TLJsonObject()
                .put("key1", "value1")
                .put("key2", "value2");

        String redisPayload = new TLJsonObject()
                .put(TOPIC_FIELD_HEADER, TLJsonObject.tlMapFrom(header).get())
                .put(TOPIC_FIELD_PAYLOAD, payload)
                .toString();

        listener.onMessage(TOPIC_NAME, redisPayload);

        // Wait for listener to receive the message and assert it matches the expected payload
        boolean await = countDownLatch.await(5, TimeUnit.SECONDS);
        assertThat(await, is(true));
        assertThat(receivedMemoRef.get(), is(payload));
        assertThat(memoHeadersRef.get().memoTopic(), is(TOPIC_NAME));

        // Verify logging
        ArgumentCaptor<String> logMsg = ArgumentCaptor.forClass(String.class);
        ArgumentCaptor<Object> logObj0 = ArgumentCaptor.forClass(Object.class);
        ArgumentCaptor<Object> logObj1 = ArgumentCaptor.forClass(Object.class);

        Mockito.verify(handlerLogger).info(logMsg.capture(), logObj0.capture());
        assertThat(logMsg.getValue(), is("handleMemo enter [{}]"));
        assertThat(logObj0.getValue(), is(TOPIC_NAME));

        Mockito.verify(handlerLogger).info(logMsg.capture(), logObj0.capture(), logObj1.capture());
        assertThat(logMsg.getValue(), is("handleMemo exit [{}] success, took {} ms"));
        assertThat(logObj0.getValue(), is(TOPIC_NAME));
        assertThat(logObj1.getValue(), is(instanceOf(Number.class)));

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
    public void testOnMessage_ProcessException() throws InterruptedException {
        AtomicReference<MemoHeaders> memoHeadersRef = new AtomicReference<>();
        AtomicReference<TLJsonObject> receivedMemoRef = new AtomicReference<>();
        CountDownLatch countDownLatch = new CountDownLatch(1);
        Exception error = new RuntimeException("Expected exception");
        var listener = createMessageListener(memoHeadersRef, receivedMemoRef, countDownLatch, error);

        // Simulate receiving a message on the topic
        TLJsonObject payload = new TLJsonObject()
                .put("key1", "value1")
                .put("key2", "value2");

        String redisPayload = new TLJsonObject()
                .put(TOPIC_FIELD_HEADER, TLJsonObject.tlMapFrom(header).get())
                .put(TOPIC_FIELD_PAYLOAD, payload)
                .toString();

        listener.onMessage(TOPIC_NAME, redisPayload);

        // Wait for listener to receive the message and assert it matches the expected payload
        boolean await = countDownLatch.await(5, TimeUnit.SECONDS);
        assertThat(await, is(true));
        assertThat(receivedMemoRef.get(), is(payload));
        assertThat(memoHeadersRef.get().memoTopic(), is(TOPIC_NAME));

        ArgumentCaptor<String> logMsg = ArgumentCaptor.forClass(String.class);
        ArgumentCaptor<Throwable> logEx = ArgumentCaptor.forClass(Throwable.class);
        Mockito.verify(handlerLogger, Mockito.atLeastOnce()).error(logMsg.capture(), logEx.capture());
        assertThat(logMsg.getValue(), is(startsWith(String.format("handleMemo exit [%s] error, took ", TOPIC_NAME))));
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

    @Test
    public void testOnPatternMessage_ProcessSuccess() throws InterruptedException {
        AtomicReference<MemoHeaders> memoHeadersRef = new AtomicReference<>();
        AtomicReference<TLJsonObject> receivedMemoRef = new AtomicReference<>();
        CountDownLatch countDownLatch = new CountDownLatch(1);
        var listener = createMessageListener(memoHeadersRef, receivedMemoRef, countDownLatch, null);

        // Simulate receiving a message on the topic
        TLJsonObject payload = new TLJsonObject()
                .put("key1", "value1")
                .put("key2", "value2");

        String redisPayload = new TLJsonObject()
                .put(TOPIC_FIELD_HEADER, TLJsonObject.tlMapFrom(header).get())
                .put(TOPIC_FIELD_PAYLOAD, payload)
                .toString();

        listener.onMessage("foo-bar-*", TOPIC_NAME, redisPayload);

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
    public void testClose() throws InterruptedException {
        AtomicReference<MemoHeaders> memoHeadersRef = new AtomicReference<>();
        AtomicReference<TLJsonObject> receivedMemoRef = new AtomicReference<>();
        CountDownLatch countDownLatch = new CountDownLatch(1);
        var listener = createMessageListener(memoHeadersRef, receivedMemoRef, countDownLatch, null);
        listener.close();

        assertThat(countDownLatch.await(1, TimeUnit.MILLISECONDS), is(true));
    }

    private TLMessageListener<TLJsonObject> createMessageListener(
            AtomicReference<MemoHeaders> memoHeadersRef,
            AtomicReference<TLJsonObject> receivedMemoRef,
            CountDownLatch countDownLatch,
            Exception error) {

        var listener = new TestListener(memoHeadersRef, receivedMemoRef, countDownLatch, error);
        return new TLMessageListener<>(dnpContextBuilder, contextLogger, metricRegistry,
                TLJsonObject.class, listener);
    }

    private static class TestListener implements MemoDispatchListenerRx<TLJsonObject>, Closeable {
        private final AtomicReference<MemoHeaders> memoHeadersRef;
        private final AtomicReference<TLJsonObject> receivedMemoRef;
        private final CountDownLatch countDownLatch;
        private final Exception error;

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

        @Override
        public void close() {
            countDownLatch.countDown();
        }
    }
}
