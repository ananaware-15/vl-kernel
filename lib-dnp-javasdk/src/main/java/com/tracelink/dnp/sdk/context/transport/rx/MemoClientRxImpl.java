package com.tracelink.dnp.sdk.context.transport.rx;

import com.google.common.annotations.VisibleForTesting;
import com.google.common.collect.Maps;
import com.tracelink.dnp.adminutils.redis.RedissonClientRegistry;
import com.tracelink.dnp.api.TLObject;
import com.tracelink.dnp.api.context.headers.Headers;
import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.api.context.rx.DnpContextRx;
import com.tracelink.dnp.api.context.transport.rx.MemoClientRx;
import com.tracelink.dnp.api.exceptions.BadRequestException;
import com.tracelink.dnp.api.exceptions.InternalServerErrorException;
import com.tracelink.dnp.api.memos.MemoDispatchListenerRx;
import com.tracelink.dnp.api.memos.MemoListenerRx;
import com.tracelink.dnp.api.models.TLJsonObject;
import com.tracelink.dnp.pojos.headers.internalrequestheaderv2.HeadersInternalRequestHeaderV2;
import com.tracelink.dnp.sdk.context.DnpContextBuilder;
import com.tracelink.dnp.sdk.context.headers.HeadersImpl;
import com.tracelink.dnp.sdk.metrics.MetricRegistry;
import com.tracelink.dnp.sdk.utils.InternalHeadersUtils;
import com.tracelink.dnp.sdk.utils.ModuleCollection;
import io.micrometer.core.instrument.Timer;
import io.reactivex.Completable;
import io.reactivex.Single;
import io.reactivex.schedulers.Schedulers;
import org.apache.commons.lang3.StringUtils;
import org.apache.commons.lang3.tuple.Pair;
import org.redisson.api.RPatternTopicRx;
import org.redisson.api.RReliableTopicRx;
import org.redisson.api.RedissonRxClient;
import org.redisson.api.listener.MessageListener;
import org.redisson.api.listener.PatternMessageListener;

import java.util.Map;
import java.util.Objects;

import static com.tracelink.dnp.utils.DnpUtils.uuid;
import static hu.akarnokd.rxjava3.bridge.RxJavaBridge.toV2Completable;
import static hu.akarnokd.rxjava3.bridge.RxJavaBridge.toV2Single;

public class MemoClientRxImpl implements MemoClientRx {

    @VisibleForTesting
    static final String TOPIC_FIELD_HEADER = "header";
    static final String TOPIC_FIELD_PAYLOAD = "payload";
    static final String METRIC_MEMO_DISPATCH_PREFIX = "memo.tx.";
    static final String METRIC_MEMO_PROCESS_PREFIX = "memo.rx.process.";
    static final String METRIC_MEMO_HANDLE_PREFIX = "memo.rx.handle.";

    private static final Map<String, RedisTopicInfo> REDIS_LISTENER_MAP = Maps.newConcurrentMap();
    private final DnpContextBuilder dnpContextBuilder;
    private final HeadersInternalRequestHeaderV2 header;
    private final ContextLogger logger;
    private final MetricRegistry metricRegistry;

    /**
     * Construct MemoClientRxImpl.
     *
     * @param builder - DNP context builder
     */
    public MemoClientRxImpl(DnpContextBuilder builder) {
        this.dnpContextBuilder = builder;
        this.header = builder.getHeader();
        this.logger = builder.getLogger();
        this.metricRegistry = ModuleCollection.getItem(builder.getModuleContext(), MetricRegistry.class);
    }

    /**
     * Construct MemoClientRxImpl.
     *
     * @param client  - Memo client
     * @param headers - Headers
     * @param logger  - Context logger
     */
    public MemoClientRxImpl(MemoClientRx client, Headers headers, ContextLogger logger) {
        this.dnpContextBuilder = ((MemoClientRxImpl) client).dnpContextBuilder;
        this.header = ((HeadersImpl) headers).getRequestHeader();
        this.logger = logger;
        this.metricRegistry = ((MemoClientRxImpl) client).metricRegistry;
    }

    /**
     * Publishes the payload to all listeners on the given topic.
     *
     * @param topic   - Name of the topic
     * @param payload - Data to send
     * @param <T>     - Data type of the payload
     * @return The number of listeners that received the message
     */
    @Override
    public <T extends TLObject> Completable dispatch(String topic, T payload) {
        if (StringUtils.isBlank(topic)) {
            return Completable.error(new IllegalArgumentException("Topic cannot be null or empty"));
        }
        if (payload == null) {
            return Completable.error(new IllegalArgumentException("Payload cannot be null"));
        }

        return RedissonClientRegistry.getProvider().getClient().flatMapCompletable(client -> {
            RReliableTopicRx reliableTopic = client.getReliableTopic(topic);
            var updatedHeader = InternalHeadersUtils.cloneHeaders(header).withEventName(topic);
            TLJsonObject headerJson = TLJsonObject.tlMapFrom(updatedHeader).get();
            TLJsonObject payloadJson = TLJsonObject.tlMapFrom(payload).get();
            var redisPayload = new TLJsonObject()
                    .put(TOPIC_FIELD_HEADER, headerJson)
                    .put(TOPIC_FIELD_PAYLOAD, payloadJson)
                    .toString();

            return toV2Single(reliableTopic.publish(redisPayload))
                    .doOnEvent((count, ex) -> {
                        Map<String, String> tags = Map.of("isSuccess", String.valueOf(Objects.isNull(ex)));
                        String name = METRIC_MEMO_DISPATCH_PREFIX + topic.replaceAll(":", "_");
                        metricRegistry.summary(name, tags).record(redisPayload.length());
                        if (ex == null) {
                            logger.trace(() -> String.format("MemoClient dispatch topic=%s payload_size=%d (rx: %d)",
                                    topic, redisPayload.length(), count));
                        } else {
                            logger.warn(String.format("MemoClient dispatch failed topic=%s payload_size=%d",
                                    topic, redisPayload.length()), ex);
                        }
                    })
                    .ignoreElement();
        });
    }

    /**
     * Subscribe to a topic.
     *
     * @param topic       - Name of the topic
     * @param payloadType - Type of payload to receive
     * @param listener    - Memo listener
     * @param <T>         - Data type of the payload
     * @return Locally unique listener ID
     */
    @Override
    public <T extends TLObject> Single<String> addListener(String topic,
                                                           Class<T> payloadType,
                                                           MemoListenerRx<T> listener) {
        if (StringUtils.isBlank(topic)) {
            return Single.error(new IllegalArgumentException("Topic cannot be null or empty"));
        }
        if (payloadType == null) {
            return Single.error(new IllegalArgumentException("PayloadType cannot be null"));
        }
        if (listener == null) {
            return Single.error(new IllegalArgumentException("Listener cannot be null"));
        }
        if (!(listener instanceof MemoDispatchListenerRx)) {
            return Single.error(new IllegalArgumentException("Unsupported listener type: "
                    + listener.getClass().getName()));
        }

        TLMessageListener<T> messageListener = new TLMessageListener<>(
                dnpContextBuilder, logger, metricRegistry, payloadType, (MemoDispatchListenerRx<T>) listener);

        return RedissonClientRegistry.getProvider().getClient().flatMap(client -> {
            Single<RedisTopicInfo> addListenerChain;
            if (StringUtils.containsAny(topic, "?*[]")) {
                addListenerChain = addPatternTopicListener(client, topic, messageListener);
            } else {
                addListenerChain = addReliableTopicListener(client, topic, messageListener);
            }

            return addListenerChain.map(info -> {
                String cacheId = uuid();
                REDIS_LISTENER_MAP.put(cacheId, info);
                logger.info("MemoClient added listener [{}] on [{}]", cacheId, topic);
                return cacheId;
            });
        });
    }

    /**
     * Remove the topic listener.
     *
     * @param listenerId - Listener ID
     * @return Completable
     */
    @Override
    public Completable removeListener(String listenerId) {
        if (StringUtils.isBlank(listenerId)) {
            return Completable.error(new IllegalArgumentException("Listener ID cannot be null or empty"));
        }

        var info = REDIS_LISTENER_MAP.get(listenerId);
        if (info == null) {
            logger.warn("Attempted to remove listener for non-existent listener ID [{}]", listenerId);
            return Completable.complete();
        }

        return info.close().doOnComplete(() -> REDIS_LISTENER_MAP.remove(listenerId));
    }

    @VisibleForTesting
    Map<String, RedisTopicInfo> getRedisListenerMap() {
        return REDIS_LISTENER_MAP;
    }

    /**
     * Add a listener to a reliable topic.
     *
     * @param client          - Redisson client
     * @param topic           - Topic
     * @param messageListener - Listener
     * @param <T>             Listener memo type
     * @return A RedisTopicInfo
     */
    private <T extends TLObject> Single<RedisTopicInfo> addReliableTopicListener(
            RedissonRxClient client,
            String topic,
            TLMessageListener<T> messageListener) {

        var redisTopic = client.getReliableTopic(topic);
        return toV2Single(redisTopic.addListener(String.class, messageListener))
                .map(id -> new RedisReliableTopicInfo(messageListener, redisTopic, id));
    }

    /**
     * Add a listener to a pattern topic.
     *
     * @param client          - Redisson client
     * @param topic           - Topic
     * @param messageListener - Listener
     * @param <T>             Listener memo type
     * @return A RedisTopicInfo
     */
    private <T extends TLObject> Single<RedisTopicInfo> addPatternTopicListener(
            RedissonRxClient client,
            String topic,
            TLMessageListener<T> messageListener) {

        var redisTopic = client.getPatternTopic(topic);
        return toV2Single(redisTopic.addListener(String.class, messageListener))
                .map(id -> new RedisPatternTopicInfo(messageListener, redisTopic, id));
    }

    @VisibleForTesting
    abstract static class RedisTopicInfo {
        private final TLMessageListener<?> messageListener;

        RedisTopicInfo(TLMessageListener<?> messageListener) {
            this.messageListener = messageListener;
        }

        TLMessageListener<?> getMessageListener() {
            return messageListener;
        }

        abstract Completable close();
    }

    @VisibleForTesting
    static class RedisReliableTopicInfo extends RedisTopicInfo {
        private final RReliableTopicRx reliableTopicRx;
        private final String listenerId;

        RedisReliableTopicInfo(TLMessageListener<?> messageListener,
                               RReliableTopicRx reliableTopicRx,
                               String listenerId) {
            super(messageListener);
            this.reliableTopicRx = reliableTopicRx;
            this.listenerId = listenerId;
        }

        @Override
        Completable close() {
            return toV2Completable(reliableTopicRx.removeListener(listenerId));
        }
    }

    @VisibleForTesting
    static class RedisPatternTopicInfo extends RedisTopicInfo {
        private final RPatternTopicRx patternTopicRx;
        private final int listenerId;

        RedisPatternTopicInfo(TLMessageListener<?> messageListener,
                              RPatternTopicRx patternTopicRx,
                              int listenerId) {
            super(messageListener);
            this.patternTopicRx = patternTopicRx;
            this.listenerId = listenerId;
        }

        @Override
        Completable close() {
            return Completable.fromAction(() -> patternTopicRx.removeListener(listenerId));
        }
    }

    /**
     * A Redisson message listener that calls the application memo listener.
     *
     * @param <T> Memo payload type
     */
    @VisibleForTesting
    static class TLMessageListener<T extends TLObject>
            implements MessageListener<String>, PatternMessageListener<String> {

        private final DnpContextBuilder dnpContextBuilder;
        private final ContextLogger logger;
        private final MetricRegistry metricRegistry;
        private final Class<T> payloadType;
        private final MemoDispatchListenerRx<T> listener;

        TLMessageListener(DnpContextBuilder dnpContextBuilder,
                          ContextLogger logger,
                          MetricRegistry metricRegistry,
                          Class<T> payloadType,
                          MemoDispatchListenerRx<T> listener) {
            this.dnpContextBuilder = dnpContextBuilder;
            this.logger = logger;
            this.metricRegistry = metricRegistry;
            this.payloadType = payloadType;
            this.listener = listener;
        }

        @Override
        public void onMessage(CharSequence channel, String msg) {
            logger.trace("MemoClient onMessage [{}]", channel);
            processMessage(channel.toString(), msg);
        }

        @Override
        public void onMessage(CharSequence pattern, CharSequence channel, String msg) {
            logger.trace("MemoClient onMessage [{}] ({})", channel, pattern);
            processMessage(channel.toString(), msg);
        }

        private void processMessage(String channel, String msg) {
            String metricChannel = channel.replaceAll(":", "_");
            Timer.Sample processSample = Timer.start();
            parseChannelMessage(channel, msg)
                    .flatMapCompletable(pair -> {
                        Timer.Sample handleSample = Timer.start();
                        return createContext(pair.getLeft())
                                .flatMapCompletable(context -> listener.processMemo(context, pair.getRight()))
                                .doOnComplete(() -> logger.debug("MemoClient processed memo [{}]", channel))
                                .doOnError(ex -> logger.error(
                                        "MemoClient listener failed to process memo [" + channel + "]", ex))
                                .doOnEvent(ex -> handleSample.stop(
                                        getTimer(METRIC_MEMO_HANDLE_PREFIX, metricChannel, channel, ex)));
                    })
                    // Use trampoline to ensure messages are processed in order
                    .subscribeOn(Schedulers.trampoline())
                    .doOnEvent(ex -> processSample.stop(
                            getTimer(METRIC_MEMO_PROCESS_PREFIX, metricChannel, channel, ex)))
                    .subscribe();
        }

        private Single<Pair<HeadersInternalRequestHeaderV2, T>> parseChannelMessage(String channel, String msg) {
            return TLJsonObject.tlFromJson(msg).toSingle()
                    .map(obj -> {
                        HeadersInternalRequestHeaderV2 headers = obj.getJsonObject(TOPIC_FIELD_HEADER)
                                .mapTo(HeadersInternalRequestHeaderV2.class)
                                .orElseThrow(ex -> new InternalServerErrorException(
                                        "Error decoding memo headers"));
                        T payload = obj.getJsonObject(TOPIC_FIELD_PAYLOAD)
                                .mapTo(payloadType)
                                .orElseThrow(ex -> new BadRequestException(
                                        "Error decoding decode memo payload"));
                        return Pair.of(headers.withEventName(channel), payload);
                    })
                    .doOnError(ex -> logger.error(
                            "MemoClient failed to decode memo on [" + channel + "]", ex));
        }

        private Single<DnpContextRx> createContext(HeadersInternalRequestHeaderV2 headers) {
            return dnpContextBuilder.clone().withHeader(headers).buildRx().toSingle().map(DnpContextRx.class::cast);
        }

        private Timer getTimer(String prefix, String channelForMetric, String channel, Throwable ex) {
            Map<String, String> tags = Map.of(
                    "topic", channel,
                    "isSuccess", String.valueOf(Objects.isNull(ex)));
            return metricRegistry.timer(prefix + channelForMetric, tags);
        }
    }
}
