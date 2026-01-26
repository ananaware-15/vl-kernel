package com.tracelink.dnp.sdk.context.transport.rx;

import com.tracelink.dnp.adminutils.redis.RedissonClientProvider;
import com.tracelink.dnp.adminutils.redis.RedissonClientRegistry;
import com.tracelink.dnp.adminutils.redis.TLRedisClient;
import com.tracelink.dnp.adminutils.redis.TLRedisClientProvider;
import com.tracelink.dnp.adminutils.redis.TLRedisClientRegistry;
import com.tracelink.dnp.adminutils.region.RegionUtils;
import com.tracelink.dnp.api.TLObject;
import com.tracelink.dnp.api.context.configuration.ConfigurationClient;
import com.tracelink.dnp.api.context.headers.Headers;
import com.tracelink.dnp.api.context.messages.MPFContext;
import com.tracelink.dnp.api.context.rx.DnpContextRx;
import com.tracelink.dnp.api.context.transport.rx.EventClientRx;
import com.tracelink.dnp.api.context.transport.rx.MemoClientRx;
import com.tracelink.dnp.api.memos.MemoDispatchListenerRx;
import com.tracelink.dnp.api.memos.MemoListenerRx;
import com.tracelink.dnp.api.models.TLJsonObject;
import com.tracelink.dnp.pojos.headers.internalrequestheaderv2.HeadersInternalRequestHeaderV2;
import com.tracelink.dnp.sdk.authzclient.token.TLAuthzTokenClient;
import com.tracelink.dnp.sdk.context.JavaTestBase;
import com.tracelink.dnp.sdk.context.headers.HeadersImpl;
import com.tracelink.dnp.sdk.memos.MemoListenerCollection;
import com.tracelink.dnp.sdk.metrics.MetricRegistry;
import com.tracelink.dnp.sdk.utils.EventUtils;
import com.tracelink.dnp.sdk.utils.ModuleCollection;
import com.tracelink.dnp.sdk.utils.TestUtils;
import io.reactivex.Completable;
import io.reactivex.Single;
import io.vertx.micrometer.backends.BackendRegistries;
import org.apache.commons.lang3.tuple.Pair;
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

import static com.tracelink.dnp.sdk.memos.MemoConstants.METRIC_MEMO_DISPATCH_PREFIX;
import static com.tracelink.dnp.sdk.memos.MemoConstants.TOPIC_FIELD_HEADER;
import static com.tracelink.dnp.sdk.memos.MemoConstants.TOPIC_FIELD_PAYLOAD;
import static com.tracelink.dnp.utils.DnpUtils.uuid;
import static org.hamcrest.MatcherAssert.assertThat;
import static org.hamcrest.Matchers.blankOrNullString;
import static org.hamcrest.Matchers.instanceOf;
import static org.hamcrest.Matchers.is;
import static org.hamcrest.Matchers.not;
import static org.hamcrest.Matchers.notNullValue;
import static org.hamcrest.Matchers.startsWith;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyInt;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.eq;

@SuppressWarnings({"unchecked", "Junit4RunWithInspection"})
@RunWith(PowerMockRunner.class)
@PowerMockRunnerDelegate(BlockJUnit4ClassRunner.class)
@PowerMockIgnore({"com.sun.org.apache.xerces.*", "javax.xml.*", "org.xml.*", "javax.management.*", "javax.net.ssl.*"})
@PrepareForTest({RedissonClientRegistry.class, TLRedisClientRegistry.class, MemoClientRxImpl.class})
public class MemoClientRxImplTest extends JavaTestBase {

    private static final String TOPIC_NAME = "foo-bar-" + uuid();
    private RReliableTopicRx reliableTopicRx;
    private RPatternTopicRx patternTopicRx;
    private MetricRegistry metricRegistry;
    private MemoListenerCollection memoListenerCollection;
    private RegionUtils regionUtils;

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

        TLRedisClient tlRedisClient = Mockito.mock(TLRedisClient.class);
        TLRedisClientProvider tlProvider = Mockito.mock(TLRedisClientProvider.class);
        Mockito.when(tlProvider.getClient()).thenReturn(Single.just(tlRedisClient));
        PowerMockito.mockStatic(TLRedisClientRegistry.class);
        PowerMockito.when(TLRedisClientRegistry.getProvider()).thenReturn(tlProvider);

        regionUtils = Mockito.mock(RegionUtils.class);
        PowerMockito.whenNew(RegionUtils.class).withAnyArguments().thenReturn(regionUtils);

        memoListenerCollection = Mockito.mock(MemoListenerCollection.class);
        Mockito.when(memoListenerCollection.addListener(any(), any(), anyString())).thenReturn(uuid());
        Mockito.when(memoListenerCollection.addListener(any(), any(), anyInt())).thenReturn(uuid());

        metricRegistry = Mockito.spy(new MetricRegistry(moduleContext));
        ModuleCollection.addItems(moduleContext, memoListenerCollection, metricRegistry);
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
                .assertNoErrors()
                .assertValue(1L);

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
        assertThat(publishPayload.getJsonObject(TOPIC_FIELD_PAYLOAD), is(payload));

        ArgumentCaptor<String> metricName = ArgumentCaptor.forClass(String.class);
        ArgumentCaptor<Map<String, String>> metricTags = ArgumentCaptor.forClass(Map.class);
        Mockito.verify(metricRegistry).summary(metricName.capture(), metricTags.capture());
        assertThat(metricName.getValue(), is(METRIC_MEMO_DISPATCH_PREFIX + TOPIC_NAME));

        ArgumentCaptor<String> logMsg = ArgumentCaptor.forClass(String.class);
        Mockito.verify(contextLogger, Mockito.atLeast(1)).trace(logMsg.capture());
        assertThat(logMsg.getValue(), is(startsWith("MemoClient dispatch topic=" + TOPIC_NAME)));
    }

    @Test
    public void testDispatchViaEventClientSuccess() {
        String currentRegion = "testRegion";
        Mockito.when(regionUtils.getTlRegion(any(ConfigurationClient.class))).thenReturn(Single.just(currentRegion));

        String originatingRegion = "originatingRegion";
        var header = createRequestHeader().withOriginatingTLRegion(originatingRegion);
        var pair = createClientAndContext(header);
        MemoClientRx memoClientRx = pair.getLeft();
        DnpContextRx context = pair.getRight();
        TLJsonObject payload = new TLJsonObject()
                .put("key1", "value1")
                .put("key2", "value2");

        memoClientRx.dispatch(TOPIC_NAME, payload)
                .test()
                .assertNoErrors()
                .assertValue(1L);

        Mockito.verify(reliableTopicRx, Mockito.never()).publish(any());

        var events = context.transport().events();
        ArgumentCaptor<TLObject> dataCaptor = ArgumentCaptor.forClass(TLObject.class);
        Mockito.verify(events).send(anyString(), anyString(), dataCaptor.capture(), eq(TLJsonObject.class));
        TLJsonObject receivedPayload = (TLJsonObject) dataCaptor.getValue();
        assertThat(receivedPayload.getString("destinationTLRegion"), is(originatingRegion));
        assertThat(receivedPayload.getString("subscriptionTopicName"), is(TOPIC_NAME));
        String redisMessage = receivedPayload.getString("redisMessage");
        assertThat(redisMessage, is(not(blankOrNullString())));
        TLJsonObject redisMessageObj = TLJsonObject.tlFromJson(redisMessage).get();
        assertThat(redisMessageObj.getJsonObject("header"), is(notNullValue()));
        assertThat(redisMessageObj.getJsonObject("payload"), is(payload));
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
        var listener = Mockito.mock(MemoDispatchListenerRx.class);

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
        var listener = Mockito.mock(MemoDispatchListenerRx.class);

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
        var listener = Mockito.mock(MemoDispatchListenerRx.class);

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
    public void testRemoveListenerSuccess() {
        Mockito.when(memoListenerCollection.removeListener(anyString())).thenReturn(Completable.complete());

        MemoClientRx memoClientRx = createClient(createRequestHeader());
        String listenerId = uuid();
        memoClientRx.removeListener(listenerId)
                .test()
                .assertNoErrors();

        Mockito.verify(memoListenerCollection).removeListener(eq(listenerId));

        ArgumentCaptor<String> logMsg = ArgumentCaptor.forClass(String.class);
        ArgumentCaptor<Object> logArg0 = ArgumentCaptor.forClass(Object.class);
        Mockito.verify(contextLogger).info(logMsg.capture(), logArg0.capture());
        assertThat(logMsg.getValue(), is("MemoClient removed listener [{}]"));
        assertThat(logArg0.getValue(), is(listenerId));
    }

    @Test
    public void testRemoveListenerSuccess_NotFound() {
        Mockito.when(memoListenerCollection.removeListener(anyString())).thenReturn(Completable.error(new IllegalArgumentException("Expected")));

        MemoClientRx memoClientRx = createClient(createRequestHeader());
        String listenerId = uuid();
        memoClientRx.removeListener(listenerId)
                .test()
                .assertError(IllegalArgumentException.class);

        Mockito.verify(memoListenerCollection).removeListener(eq(listenerId));

        ArgumentCaptor<String> logMsg = ArgumentCaptor.forClass(String.class);
        ArgumentCaptor<Throwable> logEx = ArgumentCaptor.forClass(Throwable.class);
        Mockito.verify(contextLogger).error(logMsg.capture(), logEx.capture());
        assertThat(logMsg.getValue(), is("Failed to remove listener ID [" + listenerId + "]"));
        assertThat(logEx.getValue(), is(instanceOf(IllegalArgumentException.class)));
    }

    @Test
    public void testRemoveListenerParameterChecks() {
        MemoClientRx memoClientRx = createClient(createRequestHeader());
        memoClientRx.removeListener("")
                .test()
                .assertError(IllegalArgumentException.class)
                .assertErrorMessage("ListenerId cannot be null or empty");

        memoClientRx.removeListener("");
    }

    @Test
    public void testCopyConstructor() {
        var requestHeader = createRequestHeader();
        MemoClientRx memoClientRx = createClient(requestHeader);

        TLAuthzTokenClient tokenClient = Mockito.mock(TLAuthzTokenClient.class);
        MPFContext mpfContext = Mockito.mock(MPFContext.class);
        Headers headers = new HeadersImpl(moduleContext, requestHeader, tokenClient, mpfContext, contextLogger);
        DnpContextRx context = Mockito.mock(DnpContextRx.class);
        MemoClientRx copyClient = new MemoClientRxImpl(memoClientRx, headers, contextLogger).initialize(context);
        assertThat(copyClient, (is(notNullValue())));
    }

    private MemoClientRx createClient(HeadersInternalRequestHeaderV2 headerV2) {
        return createClientAndContext(headerV2).getLeft();
    }

    private Pair<MemoClientRx, DnpContextRx> createClientAndContext(HeadersInternalRequestHeaderV2 headerV2) {
        ConfigurationClient configurationClient = Mockito.mock(ConfigurationClient.class);
        EventClientRx events = Mockito.mock(EventClientRx.class);
        Mockito.when(events.send(anyString(), anyString(), any(TLObject.class), eq(TLJsonObject.class)))
                .thenAnswer(inv -> Single.just(new TLJsonObject().put("listeners", 1L)));
        TransportClientRxImpl transportClient = Mockito.mock(TransportClientRxImpl.class);
        Mockito.when(transportClient.events()).thenReturn(events);
        DnpContextRx context = Mockito.mock(DnpContextRx.class);
        Mockito.when(context.configuration()).thenReturn(configurationClient);
        Mockito.when(context.transport()).thenReturn(transportClient);
        return Pair.of(new MemoClientRxImpl(dnpContextBuilder.withHeader(headerV2)).initialize(context), context);
    }
}
