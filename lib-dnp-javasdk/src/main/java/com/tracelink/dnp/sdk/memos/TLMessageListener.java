package com.tracelink.dnp.sdk.memos;

import com.tracelink.dnp.adminutils.tracing.TLOperation;
import com.tracelink.dnp.api.TLObject;
import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.api.context.rx.DnpContextRx;
import com.tracelink.dnp.api.exceptions.BadRequestException;
import com.tracelink.dnp.api.exceptions.InternalServerErrorException;
import com.tracelink.dnp.api.memos.MemoDispatchListenerRx;
import com.tracelink.dnp.api.models.TLJsonObject;
import com.tracelink.dnp.pojos.headers.internalrequestheaderv2.HeadersInternalRequestHeaderV2;
import com.tracelink.dnp.sdk.context.DnpContextBuilder;
import com.tracelink.dnp.sdk.context.ModuleContext;
import com.tracelink.dnp.sdk.handlers.events.common.DnpIntermediateRequest;
import com.tracelink.dnp.sdk.logging.LogLicensePlate;
import com.tracelink.dnp.sdk.metrics.MetricRegistry;
import com.tracelink.dnp.sdk.tracing.impl.TLOpenTelemetryClientVertxImpl;
import com.tracelink.dnp.sdk.tracing.operation.OperationInformation;
import com.tracelink.dnp.sdk.tracing.operation.impl.ProcessEventOperationInformation;
import com.tracelink.dnp.sdk.tracing.operation.impl.ProcessMemoOperationInformation;
import com.tracelink.dnp.sdk.utils.EventUtils;
import com.tracelink.dnp.sdk.utils.Utils;
import com.tracelink.dnp.utils.DnpUtils;
import com.tracelink.dnp.utils.functional.Try;
import io.micrometer.core.instrument.Timer;
import io.reactivex.Completable;
import io.reactivex.Single;
import io.reactivex.schedulers.Schedulers;
import io.vertx.core.tracing.TracingPolicy;
import org.apache.commons.lang3.tuple.Pair;
import org.redisson.api.listener.MessageListener;
import org.redisson.api.listener.PatternMessageListener;

import java.io.Closeable;
import java.util.Map;
import java.util.Objects;
import java.util.concurrent.atomic.AtomicReference;

import static com.tracelink.dnp.sdk.memos.MemoConstants.METRIC_MEMO_HANDLE_PREFIX;
import static com.tracelink.dnp.sdk.memos.MemoConstants.METRIC_MEMO_PROCESS_PREFIX;
import static com.tracelink.dnp.sdk.memos.MemoConstants.TOPIC_FIELD_HEADER;
import static com.tracelink.dnp.sdk.memos.MemoConstants.TOPIC_FIELD_PAYLOAD;

/**
 * A Redisson message listener that calls the application memo listener.
 *
 * @param <T> Memo payload type
 */
public class TLMessageListener<T extends TLObject>
        implements MessageListener<String>, PatternMessageListener<String> {

    private final DnpContextBuilder dnpContextBuilder;
    private final ModuleContext moduleContext;
    private final ContextLogger logger;
    private final MetricRegistry metricRegistry;
    private final Class<T> payloadType;
    private final MemoDispatchListenerRx<T> listener;
    private final TLOpenTelemetryClientVertxImpl openTelemetryClient;

    /**
     * Construct TLMessageListener.
     *
     * @param dnpContextBuilder - DNP context builder
     * @param logger            - Context logger
     * @param metricRegistry    - Metric registry
     * @param payloadType       - Memo payload type
     * @param listener          - Memo listener
     */
    public TLMessageListener(DnpContextBuilder dnpContextBuilder,
                             ContextLogger logger,
                             MetricRegistry metricRegistry,
                             Class<T> payloadType,
                             MemoDispatchListenerRx<T> listener) {
        this.dnpContextBuilder = dnpContextBuilder;
        this.moduleContext = dnpContextBuilder.getModuleContext();
        this.logger = logger;
        this.metricRegistry = metricRegistry;
        this.payloadType = payloadType;
        this.listener = listener;
        this.openTelemetryClient = new TLOpenTelemetryClientVertxImpl(dnpContextBuilder.getVertx(), logger);
    }

    /**
     * Invoked for every message received on a Redis reliable topic.
     *
     * @param channel - Topic name
     * @param msg     - Message
     */
    @Override
    public void onMessage(CharSequence channel, String msg) {
        logger.trace("MemoClient onMessage [{}]", channel);
        processMessage(channel.toString(), msg);
    }

    /**
     * Invoked for every message received on a Redis pattern topic.
     *
     * @param pattern - Channel pattern
     * @param channel - Topic name
     * @param msg     - Message
     */
    @Override
    public void onMessage(CharSequence pattern, CharSequence channel, String msg) {
        logger.trace("MemoClient onMessage [{}] ({})", channel, pattern);
        processMessage(channel.toString(), msg);
    }

    /**
     * Close the message listener.
     * If the app listener implements Closeable, close it.
     */
    public void close() {
        if (listener instanceof Closeable) {
            Try.run(() -> ((Closeable) listener).close());
        }
    }

    private void processMessage(String channel, String msg) {
        String appName = dnpContextBuilder.getHeader().getContext().getAppName();
        String metricChannel = channel.replaceAll(":", "_");
        Timer.Sample processSample = Timer.start();

        AtomicReference<ProcessMemoOperationInformation> operationInfoRef = new AtomicReference<>();
        AtomicReference<TLOperation> operationRef = new AtomicReference<>();
        String processingId = DnpUtils.uuid();

        parseChannelMessage(channel, msg)
                .doOnSuccess(req -> {
                    var headers = req.getLeft();
                    boolean tracingEnabledForRequest = isTracingEnabledForRequest(headers);
                    if (tracingEnabledForRequest) {
                        operationInfoRef.set(buildSpanOperationInfo(headers, processingId, channel));
                        initiateSpan(operationInfoRef.get(), tracingEnabledForRequest).onSuccess(operationRef::set);
                    }
                })
                .flatMapCompletable(pair ->
                        createContext(pair.getLeft(), appName, channel)
                                .flatMapCompletable(ctx -> handleMemo(ctx, channel, pair.getRight())))
                // Use trampoline to ensure messages are processed in order
                .subscribeOn(Schedulers.trampoline())
                .doOnEvent(ex -> {
                    if (operationRef.get() != null) {
                        endSpan(operationRef.get(), operationInfoRef.get(), ex);
                    }
                    processSample.stop(getTimer(METRIC_MEMO_PROCESS_PREFIX, metricChannel, channel, ex));
                })
                .doOnError(ex -> logger.error("Failed to process memo on [" + channel + "]", ex))
                .subscribe();
    }

    private Single<Pair<HeadersInternalRequestHeaderV2, T>> parseChannelMessage(String channel, String msg) {
        return TLJsonObject.tlFromJson(msg).toSingle()
                .map(obj -> {
                    HeadersInternalRequestHeaderV2 headers = obj.getJsonObject(TOPIC_FIELD_HEADER)
                            .mapTo(HeadersInternalRequestHeaderV2.class)
                            .map(this::appendChildLicensePlate)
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

    private HeadersInternalRequestHeaderV2 appendChildLicensePlate(HeadersInternalRequestHeaderV2 header) {
        LogLicensePlate logLicensePlate = new LogLicensePlate(header.getLicensePlate());
        return header.withLicensePlate(logLicensePlate.generateChildLicensePlate());
    }

    private Single<DnpContextRx> createContext(HeadersInternalRequestHeaderV2 headers,
                                               String appName,
                                               String topic) {
        var newLogger = Utils.createLogger(headers, logger.getName(), dnpContextBuilder.getModuleContext());
        headers = EventUtils.createHeaderV2(headers, appName, topic, newLogger);
        return dnpContextBuilder.clone().withHeader(headers).withLogger(newLogger)
                .buildRx()
                .toSingle()
                .map(DnpContextRx.class::cast)
                .doOnError(ex -> newLogger.error(
                        "Failed to create new DNP context for memo on [" + topic + "]", ex));
    }

    private Completable handleMemo(DnpContextRx context, String topic, T memo) {
        context.log().info("handleMemo enter [{}]", topic);
        String metricTopic = topic.replaceAll(":", "_");

        long startTime = System.currentTimeMillis();
        Timer.Sample sample = Timer.start();
        return listener.processMemo(context, memo)
                .doOnEvent(ex -> sample.stop(getTimer(METRIC_MEMO_HANDLE_PREFIX, metricTopic, topic, ex)))
                .doOnComplete(() -> context.log().info("handleMemo exit [{}] success, took {} ms",
                        topic, (System.currentTimeMillis() - startTime)))
                .doOnError(ex -> {
                    String msg = String.format("handleMemo exit [%s] error, took %d ms",
                            topic, (System.currentTimeMillis() - startTime));
                    context.log().error(msg, ex);
                });
    }

    private Timer getTimer(String prefix, String channelForMetric, String channel, Throwable ex) {
        Map<String, String> tags = Map.of(
                "topic", channel,
                "isSuccess", String.valueOf(Objects.isNull(ex)));
        return metricRegistry.timer(prefix + channelForMetric, tags);
    }

    private boolean isTracingEnabledForRequest(HeadersInternalRequestHeaderV2 headers) {
        // Protect against potential null headers and null enableTracing value
        if (headers == null) {
            return false;
        } else {
            return Boolean.TRUE.equals(headers.getEnableTracing());
        }
    }

    private ProcessMemoOperationInformation buildSpanOperationInfo(HeadersInternalRequestHeaderV2 headers,
                                                                    String processingId,
                                                                    String topic) {
        return new ProcessMemoOperationInformation()
                .withSpanOperationType(OperationInformation.SpanOperationType.PROCESS_MEMO)
                .withEventTopic(topic)
                .withOperationIdentifier(topic)
                .withProcessingIdentifier(processingId)
                .withModuleName(moduleContext.getModuleName())
                .withApplicationName(moduleContext.getApplicationName())
                .withApplicationId(moduleContext.getApplicationId())
                .withDeploymentId(moduleContext.getDeploymentName())
                .withManifestId(moduleContext.getManifestId())
                .withOwnerId(headers.getContext().getOwnerId())
                .withContextualOwnerId(headers.getContextualOwner())
                .withLicensePlate(headers.getLicensePlate())
                .withInternalRequestHeaders(headers);
    }

    private Try<TLOperation> initiateSpan(ProcessMemoOperationInformation processMemoOperationInformation,
                                          boolean enableTracingForRequest) {
        var tracingPolicy = enableTracingForRequest ? TracingPolicy.ALWAYS : TracingPolicy.PROPAGATE;
        return openTelemetryClient.processMemo(processMemoOperationInformation, tracingPolicy)
                .recover(ex -> {
                    logger.warn("Failed to initiate span. Proceeding with memo processing.", ex);
                    return null;
                });
    }

    private Try<Void> endSpan(TLOperation operation,
                              ProcessMemoOperationInformation processMemoOperationInformation,
                              Throwable exception) {
        return openTelemetryClient.endMemoProcessing(operation, processMemoOperationInformation, exception)
                .recover(ex -> {
                    logger.warn("Failed to end span. Proceeding with memo processing.", ex);
                    return null;
                });
    }
}
