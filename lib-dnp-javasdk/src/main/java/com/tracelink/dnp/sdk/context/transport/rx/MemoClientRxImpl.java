package com.tracelink.dnp.sdk.context.transport.rx;

import com.google.common.annotations.VisibleForTesting;
import com.tracelink.dnp.adminutils.redis.RedissonClientRegistry;
import com.tracelink.dnp.api.TLObject;
import com.tracelink.dnp.api.context.headers.Headers;
import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.api.context.transport.rx.MemoClientRx;
import com.tracelink.dnp.api.memos.MemoListenerRx;
import com.tracelink.dnp.api.models.TLJsonObject;
import com.tracelink.dnp.pojos.headers.internalrequestheaderv2.HeadersInternalRequestHeaderV2;
import com.tracelink.dnp.sdk.context.DnpContextBuilder;
import com.tracelink.dnp.sdk.context.headers.HeadersImpl;
import com.tracelink.dnp.sdk.metrics.MetricRegistry;
import com.tracelink.dnp.sdk.utils.InternalHeadersUtils;
import com.tracelink.dnp.sdk.utils.ModuleCollection;
import io.reactivex.Completable;
import io.reactivex.Single;
import org.apache.commons.lang3.StringUtils;
import org.redisson.api.RReliableTopicRx;

import java.util.Map;
import java.util.Objects;

import static hu.akarnokd.rxjava3.bridge.RxJavaBridge.toV2Single;

public class MemoClientRxImpl implements MemoClientRx {

    @VisibleForTesting
    static final String TOPIC_FIELD_HEADER = "header";
    static final String TOPIC_FIELD_PAYLOAD = "payload";
    static final String METRIC_MEMO_DISPATCH_PREFIX = "memo.tx.";

    private final HeadersInternalRequestHeaderV2 header;
    private final ContextLogger logger;
    private final MetricRegistry metricRegistry;

    /**
     * Construct MemoClientRxImpl.
     *
     * @param builder - DNP context builder
     */
    public MemoClientRxImpl(DnpContextBuilder builder) {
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
            throw new IllegalArgumentException("Topic cannot be null or empty");
        }
        if (payloadType == null) {
            throw new IllegalArgumentException("PayloadType cannot be null");
        }
        if (listener == null) {
            throw new IllegalArgumentException("Listener cannot be null");
        }
        return Single.just("");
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
            throw new IllegalArgumentException("Listener ID cannot be null or empty");
        }
        return Completable.complete();
    }
}
