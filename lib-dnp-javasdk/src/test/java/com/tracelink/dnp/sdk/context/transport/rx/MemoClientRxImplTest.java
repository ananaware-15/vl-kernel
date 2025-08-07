package com.tracelink.dnp.sdk.context.transport.rx;

import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.api.context.transport.rx.MemoClientRx;
import com.tracelink.dnp.api.models.TLJsonObject;
import com.tracelink.dnp.pojos.headers.HeaderContextV2;
import com.tracelink.dnp.pojos.headers.internalrequestheaderv2.HeadersInternalRequestHeaderV2;
import com.tracelink.dnp.sdk.context.DnpContextBuilder;
import com.tracelink.dnp.sdk.context.ModuleContext;
import com.tracelink.dnp.sdk.metrics.MetricRegistry;
import com.tracelink.dnp.sdk.utils.ModuleCollection;
import com.tracelink.dnp.sdk.utils.TestUtils;
import com.tracelink.dnp.testutils.UnitTestUtils;
import com.tracelink.dnp.testutils.redis.MockRedissonClientProvider;
import org.junit.After;
import org.junit.Before;
import org.junit.BeforeClass;
import org.junit.Test;
import org.mockito.Mockito;
import org.redisson.api.RPatternTopicRx;
import org.redisson.api.RReliableTopicRx;
import org.redisson.api.RedissonRxClient;

import static com.tracelink.dnp.utils.DnpUtils.uuid;
import static org.mockito.ArgumentMatchers.anyString;

public class MemoClientRxImplTest {

    private static final String TOPIC_NAME = "foo.bar";
    private RReliableTopicRx reliableTopicRx;
    private RPatternTopicRx patternTopicRx;
    private ModuleContext moduleContext;
    private ContextLogger logger;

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
        MockRedissonClientProvider.setRedisClient(redissonRxClient);

        logger = Mockito.spy(UnitTestUtils.createUnitTestLogger(getClass()));
        moduleContext = ModuleContext.builder().withApplicationId(uuid()).withAppName("test").build();
        ModuleCollection.addItems(moduleContext, new MetricRegistry(moduleContext));
    }

    @After
    public void afterEach() {
        ModuleCollection.removeAll(moduleContext);
    }

    @Test
    public void testDispatch() {
        var header = createRequestHeader();
        MemoClientRx memoClientRx = createClient(header);
        TLJsonObject payload = new TLJsonObject()
                .put("key1", "value1")
                .put("key2", "value2");

        memoClientRx.dispatch(TOPIC_NAME, payload)
                .test()
                .assertNoErrors();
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
                .withLogger(logger);
        return new MemoClientRxImpl(builder);
    }
}
