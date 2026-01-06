package com.tracelink.dnp.sdk.context.transport.rx;

import com.tracelink.dnp.adminutils.redis.RedissonClientRegistry;
import com.tracelink.dnp.adminutils.redis.TLRedisClientRegistry;
import com.tracelink.dnp.adminutils.region.RegionUtils;
import com.tracelink.dnp.adminutils.tracing.TLOperation;
import com.tracelink.dnp.api.TLObject;
import com.tracelink.dnp.api.context.headers.Headers;
import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.api.context.rx.DnpContextRx;
import com.tracelink.dnp.api.context.transport.rx.MemoClientRx;
import com.tracelink.dnp.api.memos.MemoDispatchListenerRx;
import com.tracelink.dnp.api.memos.MemoListenerRx;
import com.tracelink.dnp.api.models.TLJsonObject;
import com.tracelink.dnp.pojos.headers.internalrequestheaderv2.HeadersInternalRequestHeaderV2;
import com.tracelink.dnp.sdk.context.DnpContextBuilder;
import com.tracelink.dnp.sdk.context.ModuleContext;
import com.tracelink.dnp.sdk.context.headers.HeadersImpl;
import com.tracelink.dnp.sdk.memos.MemoListenerCollection;
import com.tracelink.dnp.sdk.memos.TLMessageListener;
import com.tracelink.dnp.sdk.metrics.MetricRegistry;
import com.tracelink.dnp.sdk.tracing.impl.TLOpenTelemetryClientVertxImpl;
import com.tracelink.dnp.sdk.tracing.operation.OperationInformation;
import com.tracelink.dnp.sdk.tracing.operation.impl.DispatchMemoOperationInformation;
import com.tracelink.dnp.sdk.utils.EventUtils;
import com.tracelink.dnp.sdk.utils.ModuleCollection;
import com.tracelink.dnp.utils.functional.Try;
import io.reactivex.Completable;
import io.reactivex.Single;
import io.vertx.core.tracing.TracingPolicy;
import org.apache.commons.lang3.StringUtils;
import org.redisson.api.RReliableTopicRx;
import org.redisson.api.RedissonRxClient;

import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.concurrent.atomic.AtomicReference;

import static com.tracelink.dnp.sdk.memos.MemoConstants.METRIC_MEMO_DISPATCH_PREFIX;
import static com.tracelink.dnp.sdk.memos.MemoConstants.TOPIC_FIELD_HEADER;
import static com.tracelink.dnp.sdk.memos.MemoConstants.TOPIC_FIELD_PAYLOAD;
import static hu.akarnokd.rxjava3.bridge.RxJavaBridge.toV2Single;

public class MemoClientRxImpl implements MemoClientRx {

    private static final String CROSS_REGION_EVENT = "forwarding:forward-subscription:v1";
    private static final String CROSS_REGION_APP = "forwarding";

    private final DnpContextBuilder dnpContextBuilder;
    private final HeadersInternalRequestHeaderV2 header;
    private final ModuleContext moduleContext;
    private final ContextLogger logger;
    private final DnpContextRx context;
    private final MetricRegistry metricRegistry;
    private final TLOpenTelemetryClientVertxImpl openTelemetryClient;

    /**
     * Construct MemoClientRxImpl.
     *
     * @param builder - DNP context builder
     * @param context - DNP context
     */
    public MemoClientRxImpl(DnpContextBuilder builder, DnpContextRx context) {
        this.dnpContextBuilder = builder;
        this.header = builder.getHeader();
        this.moduleContext = builder.getModuleContext();
        this.logger = builder.getLogger();
        this.context = context;
        this.metricRegistry = ModuleCollection.getItem(builder.getModuleContext(), MetricRegistry.class);
        this.openTelemetryClient = new TLOpenTelemetryClientVertxImpl(builder.getVertx(), logger);
    }

    /**
     * Construct MemoClientRxImpl.
     *
     * @param client  - Memo client
     * @param headers - Headers
     * @param logger  - Context logger
     * @param context - DNP context
     */
    public MemoClientRxImpl(MemoClientRx client, Headers headers, ContextLogger logger, DnpContextRx context) {
        this.dnpContextBuilder = ((MemoClientRxImpl) client).dnpContextBuilder;
        this.header = ((HeadersImpl) headers).getRequestHeader();
        this.moduleContext = dnpContextBuilder.getModuleContext();
        this.logger = logger;
        this.context = context;
        this.metricRegistry = ((MemoClientRxImpl) client).metricRegistry;
        this.openTelemetryClient = new TLOpenTelemetryClientVertxImpl(dnpContextBuilder.getVertx(), logger);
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

        EventUtils eventUtils = new EventUtils(dnpContextBuilder);
        var updatedHeader = eventUtils.createHeaderV2(header, null, topic);
        updatedHeader.getContext().setAppName(null);    // Will be filled in by receiver

        TLJsonObject headerJson = TLJsonObject.tlMapFrom(updatedHeader).get();
        TLJsonObject payloadJson = TLJsonObject.tlMapFrom(payload).get();

        var operationInformation = buildSpanOperationInfo(topic, updatedHeader, headerJson);
        AtomicReference<TLOperation> operation = new AtomicReference<>();
        initiateSpan(operationInformation)
                .onSuccess(operation::set)
                .onFailure(ex -> logger.warn("Failed to initiate span", ex));

        var redisPayload = new TLJsonObject()
                .put(TOPIC_FIELD_HEADER, headerJson)
                .put(TOPIC_FIELD_PAYLOAD, payloadJson)
                .toString();

        Single<Boolean> dispatchViaRedisSingle;
        String originatingTLRegion = header.getOriginatingTLRegion();
        if (StringUtils.isNotEmpty(originatingTLRegion)) {
            dispatchViaRedisSingle = TLRedisClientRegistry.getProvider().getClient()
                    .flatMap(client -> new RegionUtils(client, logger).getTlRegion(context.configuration()))
                    .map(originatingTLRegion::equalsIgnoreCase);
        } else {
            dispatchViaRedisSingle = Single.just(true);
        }

        return dispatchViaRedisSingle.flatMap(useRedis ->
                        useRedis ? dispatchViaRedis(topic, redisPayload) : dispatchViaEventBus(topic, redisPayload))
                .doOnEvent((count, ex) -> {
                    var op = operation.get();
                    if (op != null) {
                        endSpan(op, operationInformation, ex);
                    }
                })
                .ignoreElement();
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
            Single<String> chain;
            if (StringUtils.containsAny(topic, "?*[]")) {
                chain = addPatternTopicListener(client, topic, messageListener);
            } else {
                chain = addReliableTopicListener(client, topic, messageListener);
            }
            return chain
                    .doOnSuccess(id -> logger.info("MemoClient added listener [{}] on [{}]", id, topic));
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
            return Completable.error(new IllegalArgumentException("ListenerId cannot be null or empty"));
        }

        MemoListenerCollection collection = ModuleCollection.getItem(
                dnpContextBuilder.getModuleContext(), MemoListenerCollection.class);

        return collection.removeListener(listenerId)
                .doOnComplete(() -> logger.info("MemoClient removed listener [{}]", listenerId))
                .doOnError(ex ->
                        logger.error("Failed to remove listener ID [" + listenerId + "]", ex));
    }

    private Single<Long> dispatchViaRedis(String topic, String redisPayload) {
        return RedissonClientRegistry.getProvider().getClient().flatMap(client -> {
            RReliableTopicRx reliableTopic = client.getReliableTopic(topic);
            return toV2Single(reliableTopic.publish(redisPayload))
                    .doOnEvent((count, ex) -> {
                        Map<String, String> tags = Map.of(
                                "topic", topic,
                                "isSuccess", String.valueOf(Objects.isNull(ex)));
                        String name = METRIC_MEMO_DISPATCH_PREFIX + topic.replaceAll(":", "_");
                        metricRegistry.summary(name, tags).record(redisPayload.length());
                        if (ex == null) {
                            logger.trace(() -> String.format("MemoClient dispatch topic=%s payload_size=%d (rx: %d)",
                                    topic, redisPayload.length(), count));
                        } else {
                            logger.warn(String.format("MemoClient dispatch failed topic=%s payload_size=%d",
                                    topic, redisPayload.length()), ex);
                        }
                    });
        });
    }

    private Single<Long> dispatchViaEventBus(String topic, String redisPayload) {
        TLJsonObject event = new TLJsonObject()
                .put("destinationTLRegion", header.getOriginatingTLRegion())
                .put("subscriptionTopicName", topic)
                .put("redisMessage", redisPayload);

        return context.transport().events().send(CROSS_REGION_EVENT, CROSS_REGION_APP, event, TLJsonObject.class)
                .map(resp -> resp.getLong("listeners", 0L));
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
    private <T extends TLObject> Single<String> addReliableTopicListener(
            RedissonRxClient client,
            String topic,
            TLMessageListener<T> messageListener) {

        MemoListenerCollection collection = ModuleCollection.getItem(
                dnpContextBuilder.getModuleContext(), MemoListenerCollection.class);

        var redisTopic = client.getReliableTopic(topic);
        return toV2Single(redisTopic.addListener(String.class, messageListener))
                .map(id -> collection.addListener(messageListener, redisTopic, id));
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
    private <T extends TLObject> Single<String> addPatternTopicListener(
            RedissonRxClient client,
            String topic,
            TLMessageListener<T> messageListener) {

        MemoListenerCollection collection = ModuleCollection.getItem(
                dnpContextBuilder.getModuleContext(), MemoListenerCollection.class);

        var redisTopic = client.getPatternTopic(topic);
        return toV2Single(redisTopic.addListener(String.class, messageListener))
                .map(id -> collection.addListener(messageListener, redisTopic, id));
    }

    private DispatchMemoOperationInformation buildSpanOperationInfo(String topic,
                                                                    HeadersInternalRequestHeaderV2 headers,
                                                                    TLJsonObject headersJson) {
        return new DispatchMemoOperationInformation()
                .withSpanOperationType(OperationInformation.SpanOperationType.DISPATCH_MEMO)
                .withOperationIdentifier(topic)
                .withModuleName(moduleContext.getModuleName())
                .withApplicationName(moduleContext.getApplicationName())
                .withApplicationId(moduleContext.getApplicationId())
                .withDeploymentId(moduleContext.getDeploymentName())
                .withManifestId(moduleContext.getManifestId())
                .withOwnerId(headers.getContext().getOwnerId())
                .withContextualOwnerId(headers.getContextualOwner())
                .withLicensePlate(headers.getLicensePlate())
                .withInternalRequestHeaders(headers)
                .withOutgoingHeaders(headersJson);
    }

    private Try<TLOperation> initiateSpan(DispatchMemoOperationInformation dispatchMemoOperationInformation) {
        TracingPolicy tracingPolicy = Optional.ofNullable(header.getEnableTracing())
                .filter(enable -> enable)
                .map(enable -> TracingPolicy.ALWAYS)
                .orElse(TracingPolicy.PROPAGATE);
        return openTelemetryClient.dispatchMemo(dispatchMemoOperationInformation, tracingPolicy)
                .recover(ex -> {
                    logger.warn("Failed to initiate span. Proceeding with memo dispatch.", ex);
                    return null;
                });
    }

    private void endSpan(TLOperation operation,
                         DispatchMemoOperationInformation dispatchMemoOperationInformation,
                         Throwable exception) {
        openTelemetryClient.endMemoDispatch(operation, dispatchMemoOperationInformation, exception)
                .recover(ex -> {
                    logger.warn("Failed to end span. Proceeding with memo dispatch.", ex);
                    return null;
                });
    }
}
