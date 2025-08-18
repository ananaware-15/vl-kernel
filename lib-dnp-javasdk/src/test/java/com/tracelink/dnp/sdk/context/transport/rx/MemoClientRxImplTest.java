package com.tracelink.dnp.sdk.context.transport.rx;

import com.tracelink.dnp.adminutils.redis.RedissonClientProvider;
import com.tracelink.dnp.adminutils.redis.RedissonClientRegistry;
import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.api.context.transport.rx.MemoClientRx;
import com.tracelink.dnp.api.models.TLJsonObject;
import com.tracelink.dnp.pojos.headers.HeaderContextV2;
import com.tracelink.dnp.pojos.headers.internalrequestheaderv2.HeadersInternalRequestHeaderV2;
import com.tracelink.dnp.sdk.context.DnpContextBuilder;
import com.tracelink.dnp.sdk.context.ModuleContext;
import com.tracelink.dnp.sdk.metrics.MetricRegistry;
import com.tracelink.dnp.sdk.utils.InternalHeadersUtils;
import com.tracelink.dnp.sdk.utils.ModuleCollection;
import com.tracelink.dnp.sdk.utils.TestUtils;
import com.tracelink.dnp.testutils.UnitTestUtils;
import io.reactivex.Single;
import org.junit.After;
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
import org.redisson.api.RPatternTopicRx;
import org.redisson.api.RReliableTopicRx;
import org.redisson.api.RedissonRxClient;

import java.util.Map;
import java.util.concurrent.atomic.AtomicReference;

import static com.tracelink.dnp.sdk.context.transport.rx.MemoClientRxImpl.METRIC_MEMO_DISPATCH_PREFIX;
import static com.tracelink.dnp.sdk.context.transport.rx.MemoClientRxImpl.TOPIC_FIELD_HEADER;
import static com.tracelink.dnp.sdk.context.transport.rx.MemoClientRxImpl.TOPIC_FIELD_PAYLOAD;
import static com.tracelink.dnp.utils.DnpUtils.uuid;
import static org.hamcrest.MatcherAssert.assertThat;
import static org.hamcrest.Matchers.instanceOf;
import static org.hamcrest.Matchers.is;
import static org.hamcrest.Matchers.startsWith;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyString;

@RunWith(PowerMockRunner.class)
@PowerMockRunnerDelegate(BlockJUnit4ClassRunner.class)
@PowerMockIgnore({"com.sun.org.apache.xerces.*", "javax.xml.*", "org.xml.*", "javax.management.*", "javax.net.ssl.*"})
@PrepareForTest({RedissonClientRegistry.class})
public class MemoClientRxImplTest {

    private static final String TOPIC_NAME = "foo-bar-" + uuid();
    private RReliableTopicRx reliableTopicRx;
    private RPatternTopicRx patternTopicRx;
    private ContextLogger logger;
    private ModuleContext moduleContext;
    private MetricRegistry metricRegistry;

    @BeforeClass
    public static void beforeAll() {
        TestUtils.setupMicrometerMetrics();
    }

    @Before
    public void beforeEach() {
        reliableTopicRx = Mockito.mock(RReliableTopicRx.class);
        patternTopicRx = Mockito.mock(RPatternTopicRx.class);
        RedissonRxClient redissonRxClient = Mockito.mock(RedissonRxClient.class);
        Mockito.when(redissonRxClient.getReliableTopic(anyString())).thenReturn(reliableTopicRx);
        Mockito.when(redissonRxClient.getPatternTopic(anyString())).thenReturn(patternTopicRx);
        RedissonClientProvider provider = Mockito.mock(RedissonClientProvider.class);
        Mockito.when(provider.getClient()).thenReturn(Single.just(redissonRxClient));
        PowerMockito.mockStatic(RedissonClientRegistry.class);
        PowerMockito.when(RedissonClientRegistry.getProvider()).thenReturn(provider);

        logger = Mockito.spy(UnitTestUtils.createUnitTestLogger(getClass()));
        moduleContext = ModuleContext.builder().withApplicationId(uuid()).withAppName("test").build();
        metricRegistry = Mockito.spy(new MetricRegistry(moduleContext));
        ModuleCollection.addItems(moduleContext, metricRegistry);
    }

    @After
    public void afterEach() {
        ModuleCollection.removeAll(moduleContext);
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
        Mockito.verify(logger).trace(logMsg.capture());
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

    private HeadersInternalRequestHeaderV2 createRequestHeader() {
        return new HeadersInternalRequestHeaderV2()
                .withEventName("foo:foo-bar:v1")
                .withDataspace("default")
                .withLicensePlate("XXYY")
                .withContext(new HeaderContextV2()
                        .withEventId(uuid())
                        .withOwnerId(uuid())
                        .withPublisher(uuid())
                        .withAppName("test")
                        .withAuthzToken("Authz"));
    }

    private MemoClientRx createClient(HeadersInternalRequestHeaderV2 headerV2) {
        var builder = DnpContextBuilder.ofType(DnpContextBuilder.BuilderType.RX)
                .withHeader(headerV2)
                .withLogger(logger)
                .withModuleContext(moduleContext);
        return new MemoClientRxImpl(builder);
    }
}
