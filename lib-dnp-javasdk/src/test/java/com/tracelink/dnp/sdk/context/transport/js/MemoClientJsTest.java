package com.tracelink.dnp.sdk.context.transport.js;

import com.tracelink.dnp.adminutils.redis.RedissonClientProvider;
import com.tracelink.dnp.adminutils.redis.RedissonClientRegistry;
import com.tracelink.dnp.api.models.TLJsonObject;
import com.tracelink.dnp.sdk.context.JsTestBase;
import com.tracelink.dnp.sdk.context.JsTestEntity;
import com.tracelink.dnp.sdk.metrics.MetricRegistry;
import com.tracelink.dnp.sdk.utils.InternalHeadersUtils;
import com.tracelink.dnp.sdk.utils.ModuleCollection;
import com.tracelink.dnp.utils.parser.JsonObject;
import io.reactivex.Single;
import org.junit.Before;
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
import java.util.concurrent.atomic.AtomicReference;

import static com.tracelink.dnp.utils.DnpUtils.uuid;
import static org.hamcrest.MatcherAssert.assertThat;
import static org.hamcrest.Matchers.instanceOf;
import static org.hamcrest.Matchers.is;
import static org.hamcrest.Matchers.startsWith;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyString;

@PowerMockRunnerDelegate(BlockJUnit4ClassRunner.class)
@PowerMockIgnore({"com.sun.org.apache.xerces.*", "javax.xml.*", "org.xml.*", "javax.management.*", "javax.net.ssl.*"})
@PrepareForTest({RedissonClientRegistry.class})
public class MemoClientJsTest extends JsTestBase {

    private static final String SCRIPT_LOCATION = "src/test/resources/js/context/transport/memoClientTest.js";
    private static final String TOPIC_FIELD_HEADER = "header";
    private static final String TOPIC_FIELD_PAYLOAD = "payload";
    private static final String METRIC_MEMO_DISPATCH_PREFIX = "memo.tx.";
    private static final String TOPIC_NAME = "foo-bar-" + uuid();

    private RReliableTopicRx reliableTopicRx;
    private RPatternTopicRx patternTopicRx;
    private JsTestEntity jsEntity;

    public MemoClientJsTest() {
        super(SCRIPT_LOCATION);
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

        jsEntity = createEntity();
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
        asyncExecute("dispatch")
                .flatMap(result -> TLJsonObject.tlFromJson(result).toSingle())
                .map(result -> {
                    assertThat(result.containsKey("id"), is(true));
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

        var expectHeader = TLJsonObject.tlMapFrom(
                InternalHeadersUtils.cloneHeaders(dnpContextBuilder.getHeader()).withEventName(TOPIC_NAME)).get();
        assertThat(publishPayload.getJsonObject(TOPIC_FIELD_HEADER), is(expectHeader));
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

    private Single<String> asyncExecute(String testName) {
        JsonObject testData = new JsonObject()
                .put("test", testName)
                .put("topic", TOPIC_NAME);
        return jsEntity.asyncExecute(testData.toString());
    }
}
