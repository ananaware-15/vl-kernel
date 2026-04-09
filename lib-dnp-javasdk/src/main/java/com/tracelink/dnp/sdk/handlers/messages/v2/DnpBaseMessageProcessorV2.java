/*
 * Copyright (C) 2025. TraceLink Inc.
 * All rights reserved.
 * www.tracelink.com
 */

package com.tracelink.dnp.sdk.handlers.messages.v2;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.google.common.collect.Lists;
import com.tracelink.dnp.adminutils.mpf.message.MPFPayloadBase;
import com.tracelink.dnp.adminutils.mpf.message.Message;
import com.tracelink.dnp.adminutils.tracing.LocalOTelContextMap;
import com.tracelink.dnp.adminutils.tracing.TLOperation;
import com.tracelink.dnp.api.TLObject;
import com.tracelink.dnp.api.annotation.TLMessageHandler;
import com.tracelink.dnp.api.configuration.BusinessContextConfiguration;
import com.tracelink.dnp.api.context.TLContext;
import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.api.context.messages.MPFMessageClass;
import com.tracelink.dnp.api.context.rx.DnpContextRx;
import com.tracelink.dnp.api.context.translate.TranslateClient;
import com.tracelink.dnp.api.context.worldview.tldb.S3TypeEnum;
import com.tracelink.dnp.api.exceptions.MPFBadRequestException;
import com.tracelink.dnp.api.exceptions.MPFInternalServerErrorException;
import com.tracelink.dnp.api.messages.v2.handlers.rx.TLMessageHandlerRxV2;
import com.tracelink.dnp.api.messages.v2.payload.CompositeMessage;
import com.tracelink.dnp.api.messages.v2.payload.MPFS3TagFile;
import com.tracelink.dnp.api.messages.v2.payload.SingleMessage;
import com.tracelink.dnp.api.models.TLJsonObject;
import com.tracelink.dnp.pojos.applicationmanager.fetchappmessageinforesponsev6.ActionFetchAppMessageInfoMessagePipelineTypeDef;
import com.tracelink.dnp.pojos.forwarding.outboundmpfmessagev1.ForwardingOutboundMpfMessageV1;
import com.tracelink.dnp.pojos.headers.HeaderContextV2;
import com.tracelink.dnp.pojos.headers.internalrequestheaderv2.HeadersInternalRequestHeaderV2;
import com.tracelink.dnp.polyglot.ApplicationCoordinator;
import com.tracelink.dnp.sdk.MPFContextReqsCarrier;
import com.tracelink.dnp.sdk.appregister.JavaClassScanRecord;
import com.tracelink.dnp.sdk.appregister.MessageScanRecord;
import com.tracelink.dnp.sdk.appregister.ScanRecord;
import com.tracelink.dnp.sdk.context.DnpContextBuilder;
import com.tracelink.dnp.sdk.context.ModuleContext;
import com.tracelink.dnp.sdk.context.headers.CoreHeadersImpl;
import com.tracelink.dnp.sdk.context.js.DnpContextJs;
import com.tracelink.dnp.sdk.context.worldview.common.S3ClientOwner;
import com.tracelink.dnp.sdk.exceptions.MPFIllegalArgumentException;
import com.tracelink.dnp.sdk.handlers.DnpBaseProcessor;
import com.tracelink.dnp.sdk.handlers.messages.MessageHandlerType;
import com.tracelink.dnp.sdk.handlers.messages.TLMessageProcessor;
import com.tracelink.dnp.sdk.logging.LogLicensePlate;
import com.tracelink.dnp.sdk.metrics.DefaultMetricRegistry;
import com.tracelink.dnp.sdk.metrics.MetricRegistry;
import com.tracelink.dnp.sdk.models.GenericTLObject;
import com.tracelink.dnp.sdk.models.moduledef.MessageHandler;
import com.tracelink.dnp.sdk.mpf.consume.TLMessagePipeline;
import com.tracelink.dnp.sdk.mpf.consume.TLMessagePipelineManager;
import com.tracelink.dnp.sdk.mpf.message.v2.MPFIntermediateMessageV2;
import com.tracelink.dnp.sdk.mpf.message.v2.messagewrapper.SingleMessageImpl;
import com.tracelink.dnp.sdk.mpf.utils.EventClientHolder;
import com.tracelink.dnp.sdk.mpf.utils.MPFPayloadScanner;
import com.tracelink.dnp.sdk.mpf.utils.MPFS3Helper;
import com.tracelink.dnp.sdk.mpf.utils.MessageUtils;
import com.tracelink.dnp.sdk.mpf.utils.MultiRegionMessageUtils;
import com.tracelink.dnp.sdk.tracing.impl.TLOpenTelemetryClientVertxImpl;
import com.tracelink.dnp.sdk.tracing.operation.OperationInformation;
import com.tracelink.dnp.sdk.tracing.operation.impl.TraceMessageOperationInformation;
import com.tracelink.dnp.sdk.utils.CallStackUtils;
import com.tracelink.dnp.sdk.utils.EventUtils;
import com.tracelink.dnp.sdk.utils.GlobalConstants;
import com.tracelink.dnp.sdk.utils.InternalHeadersUtils;
import com.tracelink.dnp.sdk.utils.JsonSchemaManager;
import com.tracelink.dnp.sdk.utils.ModuleCollection;
import com.tracelink.dnp.sdk.utils.PojoSchemaUtils;
import com.tracelink.dnp.utils.functional.Try;
import com.tracelink.dnp.utils.parser.Json;
import com.tracelink.wvcache.WVCacheConfigurationSettings;
import com.tracelink.wvcache.wvcache.MemcachedClientDelegate;
import io.micrometer.core.instrument.Timer;
import io.opentelemetry.context.Context;
import io.reactivex.Completable;
import io.reactivex.Observable;
import io.reactivex.Single;
import io.reactivex.schedulers.Schedulers;
import io.vertx.core.impl.ConcurrentHashSet;
import io.vertx.core.tracing.TracingPolicy;
import io.vertx.reactivex.core.Vertx;
import org.apache.commons.collections4.CollectionUtils;
import org.apache.commons.io.FilenameUtils;
import org.apache.commons.lang3.BooleanUtils;
import org.apache.commons.lang3.StringUtils;
import org.apache.commons.lang3.tuple.Pair;

import java.lang.annotation.Annotation;
import java.lang.reflect.ParameterizedType;
import java.util.Arrays;
import java.util.Comparator;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.NoSuchElementException;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;

import static com.tracelink.dnp.sdk.mpf.utils.MessageUtils.ERROR_MESSAGE_PAYLOAD_SCHEMA;
import static com.tracelink.dnp.sdk.mpf.utils.MessageUtils.createLoggerForHandler;
import static com.tracelink.dnp.sdk.mpf.utils.MessageUtils.trimLicensePlateIfNeeded;
import static com.tracelink.dnp.sdk.mpf.utils.MetricUtils.HANDLE_MESSAGE_ERROR_TIMER;
import static com.tracelink.dnp.sdk.mpf.utils.MetricUtils.HANDLE_MESSAGE_SUCCESS_TIMER;
import static com.tracelink.dnp.sdk.mpf.utils.MetricUtils.MESSAGE_CLASS_MISSING_TAG;
import static com.tracelink.dnp.sdk.mpf.utils.MetricUtils.MESSAGE_CLASS_TAG;
import static com.tracelink.dnp.sdk.mpf.utils.MetricUtils.MESSAGE_HANDLER_CODE_TYPE_TAG;
import static com.tracelink.dnp.sdk.mpf.utils.MetricUtils.MESSAGE_HANDLER_EXECUTION_TIME_TIMER;
import static com.tracelink.dnp.sdk.mpf.utils.MetricUtils.MESSAGE_HANDLER_TYPE_TAG;
import static com.tracelink.dnp.sdk.mpf.utils.MetricUtils.MESSAGE_SIZE_TAG;
import static com.tracelink.dnp.sdk.mpf.utils.MetricUtils.POST_PROCESS_LATENCY_TIMER;
import static com.tracelink.dnp.sdk.mpf.utils.MetricUtils.PRE_PROCESS_LATENCY_TIMER;
import static com.tracelink.dnp.sdk.mpf.utils.MetricUtils.getMessageSizeBucket;
import static com.tracelink.dnp.sdk.mpf.utils.MultiRegionMessageUtils.FORWARDING_OUTBOUND_MESSAGE_PAYLOAD_SCHEMA_PREFIX;
import static com.tracelink.dnp.sdk.tracing.utils.TracingUtils.formatLog;
import static com.tracelink.dnp.sdk.utils.GlobalConstants.EXPECTED_TIMEOUT_ERROR_MESSAGE;
import static com.tracelink.dnp.sdk.utils.GlobalConstants.MAX_MESSAGE_PROCESSING_TIME_IN_MINS_DEFAULT;
import static com.tracelink.dnp.utils.DnpUtils.utcNow;
import static com.tracelink.dnp.utils.DnpUtils.uuid;

/**
 * Base class for all V2 message processors
 * Created by itopping 17Dec2021
 */
public abstract class DnpBaseMessageProcessorV2<T> extends DnpBaseProcessor implements TLMessageProcessor {
    public static final String TAG_FILE_S3_KEY_IS_BLANK = "Tag file s3Key is blank";
    public static final String TAG_FILE_S3_TYPE_ENUM_IS_NULL = "Tag file s3TypeEnum is null";
    public static final String DUPLICATE_TAG_FILE_S3_KEYS = "Two or more outgoing message tag files are referencing the"
            + " same file: ";
    protected String messageService;
    protected String messageType;
    protected boolean disableTranslate = false;

    protected final Vertx vertx;
    protected final TLMessageHandlerRxV2 messageHandlerRx;
    protected final Map<WVCacheConfigurationSettings, MemcachedClientDelegate> memcachedClientDelegateMap;
    protected final MessageHandlerType messageHandlerType;
    protected final MessageHandler jsMessageHandlerInfo;
    protected final ApplicationCoordinator coordinator;
    protected final TLOpenTelemetryClientVertxImpl openTelemetryClient;
    private TLMessageHandler tlMessageHandler;

    protected final Timer preProcessingTimer;
    protected final Timer postProcessingTimer;

    protected final DefaultMetricRegistry metricsRegistry;
    protected static final Class<TLMessageProcessor> MESSAGE_HANDLER_TIMER_METRIC_CLASS = TLMessageProcessor.class;
    protected final ObjectMapper mapper;
    private final TLMessagePipelineManager pipelineManager;

    DnpBaseMessageProcessorV2(DnpMessageProcessorV2Builder builder) {
        super(builder.getModuleContext(), builder.getConfig(), builder.getLicensePlate());
        this.vertx = builder.getVertx();
        this.messageHandlerRx = builder.getMessageHandlerRx();
        this.messageHandlerType = builder.getMessageHandlerType();
        this.memcachedClientDelegateMap = builder.getMemcachedClientDelegateMap();
        this.jsMessageHandlerInfo = builder.getJsMessageHandlerInfo();
        this.metricsRegistry = DefaultMetricRegistry.instance(moduleContext);
        this.preProcessingTimer = metricsRegistry.timer(this.getClass().getSuperclass(), PRE_PROCESS_LATENCY_TIMER);
        this.postProcessingTimer = metricsRegistry.timer(this.getClass().getSuperclass(), POST_PROCESS_LATENCY_TIMER);
        this.mapper = Json.IMPL.getMapper();
        this.coordinator = builder.getApplicationCoordinator();
        this.pipelineManager = builder.getPipelineManager();
        this.openTelemetryClient = new TLOpenTelemetryClientVertxImpl(this.vertx, this.defaultLogger);

        setAnnotationInformation(builder.getScanRecord());
    }

    protected long getExecuteTimeout() {
        int maxMessageProcessingTimeInMins = pipelineManager.getMessagePipelines().stream()
                .map(TLMessagePipeline::getConfig)
                .map(ActionFetchAppMessageInfoMessagePipelineTypeDef::getMaxMessageProcessingTimeInMins)
                .filter(Objects::nonNull)
                .max(Comparator.naturalOrder())
                .orElse(0);
        return (long) maxMessageProcessingTimeInMins * 60 * 1000;     // Convert to milliseconds
    }

    protected void logMessage(ContextLogger logger, String messageServiceFromMessage,
                              String messageTypeFromMessage, TLObject payload) {
        setBusinessContextLog(logger, messageTypeFromMessage, payload);
        String logContext = Objects.requireNonNullElse(messageServiceFromMessage, messageService) + ":"
                + messageTypeFromMessage;
        logger.info("handleMessage enter [{}] blocking?={}", logContext, false);
    }

    /**
     * Override since messages can define log configuration at more levels than events can.  Configuration is
     * searched for in the following order:
     * <ol>
     *     <li>messageService:messageType:version</li>
     *     <li>messageService:messageType</li>
     *     <li>messageService:*</li>
     *     <li>messageType:version</li>
     *     <li>messageType</li>
     * </ol>
     */
    @Override
    protected List<BusinessContextConfiguration.Rule> getLogConfig(String messageType) {

        if (StringUtils.isNotBlank(messageService)) {
            // Look for a configuration of form "messageService:messageType:version".
            String topicName = messageService + ":" + messageType;
            List<BusinessContextConfiguration.Rule> rulesForTopicName =
                    businessContextCfg.getOrDefault(topicName, Lists.newArrayList());
            if (CollectionUtils.isNotEmpty(rulesForTopicName)) {
                return rulesForTopicName;
            }

            // Look for a configuration of form "messageService:messageType".
            String nonVersionTopicName = topicName.replaceAll("^(.*)(:v\\d)$", "$1");
            if (! topicName.equals(nonVersionTopicName)) {
                rulesForTopicName = businessContextCfg.getOrDefault(nonVersionTopicName, Lists.newArrayList());
                if (CollectionUtils.isNotEmpty(rulesForTopicName)) {
                    return rulesForTopicName;
                }
            }

            // Look for a configuration of form "messageService:*".
            String messageServiceOnlyTopicName = messageService + ":*";
            rulesForTopicName = businessContextCfg.getOrDefault(messageServiceOnlyTopicName, Lists.newArrayList());
            if (CollectionUtils.isNotEmpty(rulesForTopicName)) {
                return rulesForTopicName;
            }
        }

        // Fallback to the parent which only looks for configuration based on message type.
        return super.getLogConfig(messageType);
    }

    protected abstract <S extends TLObject> Single<T> handleMessage(MPFIntermediateMessageV2 intermediateMessage,
                                                                    S payload);

    protected <S extends TLObject> Single<T> handleMessageBase(MPFIntermediateMessageV2 intermediateMessage,
                                                               S payload) {
        return Single.just(intermediateMessage)
                .doOnSuccess(in -> {
                    ContextLogger logger = in.getContext().log();
                    String messageService = in.getMessage().getMessageService();
                    String messageType = in.getContext().headers().message().messageType();

                    logMessage(logger, messageService, messageType, payload);
                })
                .flatMap(in -> {
                    ContextLogger logger = in.getContext().log();
                    String messageProcessingId = in.getMessage().getMessageProcessingId();
                    logger.addBusinessContext("messageProcessingId", messageProcessingId);

                    long startTime = System.currentTimeMillis();
                    String messageService = in.getMessage().getMessageService();
                    String messageType = in.getContext().headers().message().messageType();
                    AtomicBoolean shouldStopTimer = new AtomicBoolean(true);
                    return Single.fromCallable(Timer::start)
                            .flatMap(sample -> handleMessage(in, payload)
                                    .observeOn(Schedulers.io())
                                    .doOnSuccess(response -> {
                                        stopProcessMessageTimerIfNeeded(sample,
                                                intermediateMessage.getMessage(), shouldStopTimer, false);
                                        logMessageResponse(logger, messageService, messageType, startTime, response);
                                    }).doOnError(ex -> {
                                        stopProcessMessageTimerIfNeeded(sample, intermediateMessage.getMessage(),
                                                shouldStopTimer, true);
                                        logMessageResponse(logger, messageService, messageType, startTime, ex);
                                    })
                                    .doOnDispose(() -> stopProcessMessageTimerIfNeeded(sample,
                                            intermediateMessage.getMessage(), shouldStopTimer, true)));
                });
    }

    /**
     * Builds the operation information needed for the OpenTelemetry span.
     */
    protected TraceMessageOperationInformation buildSpanOperationInfo(
            MPFIntermediateMessageV2 intermediateMessage, String processingId) {

        HeadersInternalRequestHeaderV2 headers = intermediateMessage.getUpdatedHeader();
        String messageService = intermediateMessage.getMessage().getMessageService();
        String messageType = intermediateMessage.getMessage().getMessageType();

        return new TraceMessageOperationInformation()
                .withSpanOperationType(OperationInformation.SpanOperationType.PROCESS_MESSAGE)
                .withOperationIdentifier(messageType)
                .withMsgProcessingIdentifier(processingId)
                .withModuleName(moduleContext.getModuleName())
                .withApplicationName(moduleContext.getApplicationName())
                .withApplicationId(moduleContext.getApplicationId())
                .withDeploymentId(moduleContext.getDeploymentName())
                .withManifestId(moduleContext.getManifestId())
                .withOwnerId(headers != null && headers.getContext() != null ? headers.getContext().getOwnerId() : null)
                .withContextualOwnerId(headers != null ? headers.getContextualOwner() : null)
                .withLicensePlate(headers != null ? headers.getLicensePlate() : null)
                .withMessageService(messageService)
                .withMessageType(messageType)
                .withInternalRequestHeaders(headers);
    }

    protected void handleSpanInitiation(MPFIntermediateMessageV2 message,
                                      AtomicReference<TraceMessageOperationInformation> operationInfoRef,
                                      AtomicReference<TLOperation> operationRef,
                                      AtomicReference<String> licensePlateRef) {
        HeadersInternalRequestHeaderV2 headers = message.getUpdatedHeader();
        // Adding Logger with Headers For testing
        if (headers != null) {
            message.getContext().log().info("MPF Tracing -> inside handleSpanInitiation:"
                            + " enableTracing: {}, traceparent: {}, tracestate: {}, licensePlate: {}",
                    headers.getEnableTracing(), headers.getTraceparent(),
                    headers.getTracestate(), headers.getLicensePlate());
        } else {
            message.getContext().log().warn("MPF Tracing -> inside handleSpanInitiation:"
                    + " Headers object is null!");
        }

        boolean tracingEnabled = headers != null && headers.getEnableTracing();

        if (tracingEnabled) {
            var processingId = message.getMessage().getMessageProcessingId();
            String licensePlate = headers.getLicensePlate();
            licensePlateRef.set(licensePlate);
            TraceMessageOperationInformation info = buildSpanOperationInfo(message, processingId);
            operationInfoRef.set(info);
            initiateSpan(info, tracingEnabled).onSuccess(operation -> {
                operationRef.set(operation);
                // For recording Tracing span of downstream operations with same LP
                if (licensePlate != null && operation != null) {
                    Context otelContext = Context.current().with(operation.span());
                    LocalOTelContextMap.put(licensePlate, otelContext);
                    message.getContext().log().info("MPF Tracing -> inside LocalOTelContextMap.put :"
                                    + " enableTracing: {}, traceparent: {}, tracestate: {},"
                                    + " licensePlate: {}, otelContxt: {}",
                            headers.getEnableTracing(), headers.getTraceparent(),
                            headers.getTracestate(), headers.getLicensePlate(), LocalOTelContextMap.get(licensePlate));
                }
            });
        }
    }

    protected void handleSpanCompletion(Throwable ex,
                                      AtomicReference<TraceMessageOperationInformation> operationInfoRef,
                                      AtomicReference<TLOperation> operationRef,
                                      AtomicReference<String> licensePlateRef) {
        TLOperation operation = operationRef.get();
        if (operation != null) {
            endSpan(operation, operationInfoRef.get(), ex);

            String lp = licensePlateRef.get();
            if (lp != null) {
                defaultLogger.info(formatLog("BaseDeciderProcessor", "handleSpanCompletion",
                        "Removing otel context for processingId: " + licensePlateRef.get()));
                // TODO Rohan to uncomment
                //LocalOTelContextMap.remove(lp);
            }
        }
    }

    protected Try<TLOperation> initiateSpan(TraceMessageOperationInformation operationInfo,
                                            boolean enableTracing) {
        TracingPolicy tracingPolicy = enableTracing ? TracingPolicy.ALWAYS : TracingPolicy.PROPAGATE;
        return openTelemetryClient.processMessage(operationInfo, tracingPolicy)
                .recover(ex -> {
                    defaultLogger.warn("Failed to initiate MPF span. Proceeding with request processing.", ex);
                    return null;
                });
    }

    protected Try<Void> endSpan(TLOperation operation,
                                TraceMessageOperationInformation operationInfo,
                                Throwable exception) {
        return openTelemetryClient.endMessageProcessing(operation, operationInfo, exception)
                .recover(ex -> {
                    defaultLogger.warn("Failed to end MPF span. Proceeding with request processing.", ex);
                    return null;
                });
    }

    /**
     * Stop processMessage timer if it was not already stopped for this processMessage invocation.
     *
     * @param sample          Timer sample to stop
     * @param message         Message whose processing is being timed
     * @param shouldStopTimer True if the timer should be recorded
     * @param isFailure       True if message failed to process successfully. False if message processed successfully
     */
    private void stopProcessMessageTimerIfNeeded(Timer.Sample sample,
                                                 Message message,
                                                 AtomicBoolean shouldStopTimer,
                                                 boolean isFailure) {
        if (shouldStopTimer.getAndSet(false)) {
            String timerName = isFailure ? HANDLE_MESSAGE_ERROR_TIMER : HANDLE_MESSAGE_SUCCESS_TIMER;
            sample.stop(getProcessMessageTimer(message, timerName));
        }
    }

    /**
     * Get the timer for measuring the processing time of the given message.
     *
     * @param message   Message to measure for processing time
     * @param timerName Name to use for processMessage timer
     * @return Timer to track processing time for given message
     */
    @Override
    public Timer getProcessMessageTimer(Message message, String timerName) {
        String bucket = getMessageSizeBucket(message.getTotalMessageSize(), moduleContext, defaultLogger);
        return metricsRegistry.timer(getHandlerClassName(), timerName, Pair.of(MESSAGE_SIZE_TAG, bucket));
    }

    /**
     * Get the class name of the message handler to use for message handler metrics.
     *
     * @return Class name of message handler
     */
    protected String getHandlerClassName() {
        String handlerMetricClassName;
        if (Objects.nonNull(messageHandlerRx)) {
            handlerMetricClassName = messageHandlerRx.getClass().getCanonicalName();
        } else {
            handlerMetricClassName = this.getClass().getCanonicalName();
        }
        return handlerMetricClassName;
    }

    /**
     * Add handler name to timeout exception in case of timeout exception, else return error as is.
     *
     * @param error Error to format if it is a TimeoutException
     * @return Single.error
     */
    protected Single<List<MPFPayloadBase>> formatTimeoutError(Throwable error) {
        if (error instanceof TimeoutException) {
            String handlerName = Objects.nonNull(messageHandlerRx)
                    ? messageHandlerRx.getClass().getSimpleName()
                    : jsMessageHandlerInfo.getHandler();
            return Single.error(new TimeoutException(String.format(EXPECTED_TIMEOUT_ERROR_MESSAGE, handlerName)));
        }
        return Single.error(error);
    }

    protected void logMessageResponse(ContextLogger logger, String messageServiceFromMessage,
                                      String messageTypeFromMessage, long startTime, Object returnObject) {
        setBusinessContextLog(logger, messageTypeFromMessage, returnObject);
        long diff = System.currentTimeMillis() - startTime;
        String logContext = Objects.requireNonNullElse(messageServiceFromMessage, messageService) + ":"
                + messageTypeFromMessage;
        logger.info("handleMessage exit [{}] success, took {} ms", logContext, diff);
    }

    protected void logMessageResponse(ContextLogger logger, String messageServiceFromMessage,
                                      String messageTypeFromMessage, long startTime, Throwable ex) {
        long diff = System.currentTimeMillis() - startTime;
        String logContext = Objects.requireNonNullElse(messageServiceFromMessage, messageService) + ":"
                + messageTypeFromMessage;
        logger.error("handleMessage exit [" + logContext + "] error, took " + diff + " ms", ex);
        logger.clearBusinessContext();
    }

    protected final void initMessageServiceAndType() {
        getAnnotationInformation()
                .onSuccess(annotations -> {
                    this.messageService = annotations.messageService();
                    this.messageType = annotations.messageType();
                    this.disableTranslate = annotations.disableTranslation();
                })
                .orElseThrow(err -> {
                    String errMsg = String.format("Fail to get message handler annotation for %s",
                            this.getClass().getSimpleName());
                    throw new IllegalArgumentException(errMsg, err);
                });
    }

    /**
     * Build the DnpContext for the message processor, using the type of processor passed in.
     *
     * @param type                   Type of message processor. Values are RX and JS
     * @param mpfIntermediateMessage the mpfIntermediateMessage
     * @return Built DNPContext stored in a Maybe
     */
    protected Single<MPFIntermediateMessageV2> buildTlContext(DnpContextBuilder.BuilderType type,
                                                              MPFIntermediateMessageV2 mpfIntermediateMessage) {
        return buildTlContext(type, mpfIntermediateMessage, null);
    }

    /**
     * Build the DnpContext for the message processor, using the type of processor passed in, and an owner for
     * the S3 client (if applicable).
     *
     * @param type                   Type of message processor. Values are RX and JS
     * @param mpfIntermediateMessage the mpfIntermediateMessage
     * @param owner Owner for the S3 client
     * @return Built DNPContext stored in mpfIntermediateMessage
     */
    protected Single<MPFIntermediateMessageV2> buildTlContext(
            DnpContextBuilder.BuilderType type, MPFIntermediateMessageV2 mpfIntermediateMessage, S3ClientOwner owner) {
        if (null != mpfIntermediateMessage.getUpdatedHeader()) {
            mpfIntermediateMessage.getContextLogger().debug(
                    "Message Service and Type: " + mpfIntermediateMessage.getUpdatedHeader().getEventName());
        }

        ApplicationCoordinator coordinator =
                Optional.ofNullable(ModuleCollection.getItem(moduleContext, ApplicationCoordinator.class))
                        .orElseGet(mpfIntermediateMessage.getContextReqs()::getCoordinator);

        var isHandlerDisableLinking = getAnnotationInformation().map(TLMessageHandler::disableLinking).orElse(false);
        DnpContextBuilder builder = DnpContextBuilder.ofType(type)
                .withConfig(moduleConfig)
                .withHeader(mpfIntermediateMessage.getUpdatedHeader())
                .withLogger(mpfIntermediateMessage.getContextLogger())
                .withModuleContext(moduleContext)
                .withVertx(vertx)
                .withVaultKeyLoader(mpfIntermediateMessage.getContextReqs().getVaultKeyLoader())
                .withMemcachedClientDelegateMap(memcachedClientDelegateMap)
                .withMessage(mpfIntermediateMessage.getMessage())
                .withPolicyVerifier(mpfIntermediateMessage.getContextReqs().getPolicyVerifier())
                .withPrefixLookupManager(mpfIntermediateMessage.getContextReqs().getPrefixLookupManager())
                .withApplicationCoordinator(coordinator)
                .withHandlerDisableLinking(isHandlerDisableLinking);
        if (Objects.nonNull(owner)) {
            builder.withS3ClientOwner(owner);
        }
        return builder.build()
                .doOnSuccess(mpfIntermediateMessage::setContext)
                // Throw an error if context is not built
                .switchIfEmpty(Single.error(new MPFInternalServerErrorException("Cannot build Context")))
                .map(context -> mpfIntermediateMessage);
    }

    /**
     * Build the DnpContext for the message processor preCommitHook, using the type of processor passed in.
     *
     * @param type                  Type of message processor. Values are RX and JS
     * @param contextReqsCarrier    MPFContextReqsCarrier
     * @param contextLogger         ContextLogger
     * @return Built DNP Context stored in a Single
     */
    public Single<TLContext> buildTlContextForPreCommitHook(DnpContextBuilder.BuilderType type,
                                                            MPFContextReqsCarrier contextReqsCarrier,
                                                            ContextLogger contextLogger) {

        ApplicationCoordinator coordinator =
                Optional.ofNullable(ModuleCollection.getItem(moduleContext, ApplicationCoordinator.class))
                        .orElseGet(contextReqsCarrier::getCoordinator);

        var isHandlerDisableLinking = getAnnotationInformation().map(TLMessageHandler::disableLinking).orElse(false);
        return DnpContextBuilder.ofType(type)
                .withConfig(moduleConfig)
                .withHeader(createHeadersForPreCommitHook(moduleContext))
                .withLogger(contextLogger)
                .withModuleContext(moduleContext)
                .withVertx(vertx)
                .withVaultKeyLoader(contextReqsCarrier.getVaultKeyLoader())
                .withMemcachedClientDelegateMap(memcachedClientDelegateMap)
                .withPolicyVerifier(contextReqsCarrier.getPolicyVerifier())
                .withPrefixLookupManager(contextReqsCarrier.getPrefixLookupManager())
                .withApplicationCoordinator(coordinator)
                .withHandlerDisableLinking(isHandlerDisableLinking)
                .build()
                // Throw an error if context is not built
                .switchIfEmpty(Single.error(new MPFInternalServerErrorException("Cannot build Context")));
    }

    private HeadersInternalRequestHeaderV2 createHeadersForPreCommitHook(ModuleContext moduleContext) {
        var headerContext = new HeaderContextV2()
                .withAppName(moduleContext.getApplicationName())
                .withOwnerId(GlobalConstants.PROMETHEUS_OWNER_ID)
                .withAuthzToken("");
        return new HeadersInternalRequestHeaderV2()
                .withContext(headerContext)
                .withLicensePlate(defaultLogger.getLicensePlate())
                .withContextualOwner(GlobalConstants.PROMETHEUS_OWNER_ID)
                .withStack(CallStackUtils.buildCallStackStartup(moduleContext, defaultLogger))
                .withDataspace(GlobalConstants.STARTUP_DATASPACE);
    }

    /**
     * Updates headers for an incoming message.
     *
     * @param imMessage Incoming message to update
     * @return Single of IntermediateMessage with updated headers
     */
    protected Single<MPFIntermediateMessageV2> updateHeaders(MPFIntermediateMessageV2 imMessage) {
        HeadersInternalRequestHeaderV2 header = imMessage.getMessage().getContext().getHeaders();
        header.setLicensePlate(new LogLicensePlate(header.getLicensePlate()).generateChildLicensePlate());
        trimLicensePlateIfNeeded(header, moduleContext, defaultLogger);
        HeaderContextV2 context = imMessage.getMessage().getContext().getHeaders().getContext();
        var newHeader = InternalHeadersUtils.cloneHeaders(header)
                .withEventName(String.format("%s:%s", messageService, messageType))
                .withCorrelationId(StringUtils.EMPTY)
                .withFromMethod(StringUtils.EMPTY)
                .withStack(header.getStack())
                .withContext(new HeaderContextV2()
                        .withAuthzToken(context.getAuthzToken())
                        .withEventId(uuid())
                        .withOwnerId(context.getOwnerId())
                        .withAppName(moduleContext.getApplicationName())
                        .withPublisher(uuid())
                        .withTimestamp(utcNow()))
                .withAdditionalProperty(EventUtils.HEADER_MESSAGE_TYPE_KEY, messageType);
        return Single.just(imMessage.withUpdatedHeader(newHeader));
    }

    protected Single<MPFIntermediateMessageV2> populateLogger(MPFIntermediateMessageV2 imMessage) {
        return Single.just(imMessage.withContextLogger(
                createLoggerForHandler(imMessage.getUpdatedHeader(), jsMessageHandlerInfo != null
                                ? jsMessageHandlerInfo.getHandler()
                                : messageHandlerRx != null ? messageHandlerRx.getClass().getCanonicalName()
                                : this.getClass().getCanonicalName(),
                        moduleContext)));
    }

    Single<MPFIntermediateMessageV2> pushMessageToCallStack(MPFIntermediateMessageV2 imMessage) {
        return Single.fromCallable(() -> {
            CallStackUtils.pushMessageToCallStack(moduleContext, imMessage.getContextLogger(), imMessage.getMessage());
            return imMessage;
        });
    }


    /**
     * If the decoded payload of the message has format of the forwarding outbound message and has the presigned
     * S3 message file in it, update it from its URI to presigned url.
     *
     * @param imMessage message that is being validated
     * @param mpfs3Helper Helper for s3 ops
     * @return Single of message with updated presignedS3MessageFile if present.
     */
    protected Single<MPFIntermediateMessageV2> validateAndUpdatePresignedS3MessageFile(
            MPFIntermediateMessageV2 imMessage, MPFS3Helper mpfs3Helper) {
        return Single.fromCallable(() -> imMessage.getDecodedPayload() instanceof ForwardingOutboundMpfMessageV1
                        && ((ForwardingOutboundMpfMessageV1) imMessage.getDecodedPayload()).getData()
                        .getPresignedS3MessageFile() != null)
                .flatMap(isOutboundMessageWithPresignedS3 -> {
                    if (isOutboundMessageWithPresignedS3) {
                        ForwardingOutboundMpfMessageV1 outboundMessagePayload =
                                (ForwardingOutboundMpfMessageV1) imMessage.getDecodedPayload();
                        return mpfs3Helper.generatePresignedUrlTransfer(
                                outboundMessagePayload.getData().getPresignedS3MessageFile()).map(presignedUrl ->
                                imMessage.withDecodedPayload(outboundMessagePayload.withData(outboundMessagePayload
                                        .getData().withPresignedS3MessageFile(presignedUrl))));
                    } else {
                        return Single.just(imMessage);
                    }
                });
    }

    /**
     * Generates pre-signed urls for any non-empty presignedUrl suffixed fields in the incoming message.
     * Incoming error or forwarding messages need nested payloads updated, otherwise updated payload is returned.
     *
     * @param mpfIntermediateMessageV2 Intermediate message with incoming message to generate pre-signed urls for.
     * @param mpfs3Helper              Helper for s3 ops
     * @return Message payload updated with generated pre-signed urls
     */
    protected Single<String> generatePresignedUrlsForIncomingMessagePayload(
            MPFIntermediateMessageV2 mpfIntermediateMessageV2, MPFS3Helper mpfs3Helper) {
        Message incomingMessage = mpfIntermediateMessageV2.getMessage();
        if (incomingMessage.getPayloadSchemaName().startsWith(ERROR_MESSAGE_PAYLOAD_SCHEMA)) {
            return generatePresignedUrlsForErrorMessagePayload(mpfIntermediateMessageV2, incomingMessage, mpfs3Helper);
        } else {
            return generatePresignedUrlsForMessagePayload(mpfIntermediateMessageV2,
                    incomingMessage, mpfs3Helper);
        }
    }

    /**
     * Gets and updates error message initiating payload with presignedUrls.
     *
     * @param mpfIntermediateMessageV2  intermediate message to update
     * @param incomingMessage           incoming message to update
     * @param mpfs3Helper               Helper for s3 ops
     * @return  Single of encoded error message.
     */
    private Single<String> generatePresignedUrlsForErrorMessagePayload(
            MPFIntermediateMessageV2 mpfIntermediateMessageV2, Message incomingMessage, MPFS3Helper mpfs3Helper) {
        return MessageUtils.getNestedPayloadToUpdateForMessage(incomingMessage.getPayload(),
                        incomingMessage.getPayloadSchemaName())
                .flatMap(payloadToUpdateAndSchemaName -> MPFPayloadScanner.getInstance()
                        .getPreSignedUrlFields(new EventClientHolder(mpfIntermediateMessageV2.getContext()),
                                payloadToUpdateAndSchemaName.getRight())
                        .flatMap(urlFields -> mapAndUpdatePayloadWithUrls(payloadToUpdateAndSchemaName.getLeft(),
                                payloadToUpdateAndSchemaName.getRight(), urlFields, false, mpfs3Helper))
                        .flatMap(updatedInnerPayload ->
                                MessageUtils.updateNestedPayloadForMessage(incomingMessage.getPayload(),
                                        incomingMessage.getPayloadSchemaName(), updatedInnerPayload)))
                .doOnError(err -> mpfIntermediateMessageV2.getContextLogger().error("Failed to generate presigned "
                        + "urls for incoming message with id " + incomingMessage.getS3MessageKey(), err));
    }

    /**
     * Gets and updates message payload or forwarding message nested payload with presignedUrls.
     *
     * @param mpfIntermediateMessageV2  intermediate message to update
     * @param incomingMessage           incoming message to update
     * @param mpfs3Helper               Helper for s3 ops
     * @return  Single of encoded forwarding message.
     */
    private Single<String> generatePresignedUrlsForMessagePayload(
            MPFIntermediateMessageV2 mpfIntermediateMessageV2, Message incomingMessage, MPFS3Helper mpfs3Helper) {
        return MessageUtils.getPayloadToUpdateForForwardingMessage(incomingMessage.getPayload(),
                        incomingMessage.getPayloadSchemaName(),
                        mpfIntermediateMessageV2.getContextLogger(), mpfs3Helper)
                .flatMap(payloadToUpdateAndSchemaName -> MPFPayloadScanner.getInstance()
                        .getPreSignedUrlFields(new EventClientHolder(mpfIntermediateMessageV2.getContext()),
                                payloadToUpdateAndSchemaName.getRight())
                        .flatMap(urlFields -> mapAndUpdatePayloadWithUrls(payloadToUpdateAndSchemaName.getLeft(),
                                payloadToUpdateAndSchemaName.getRight(), urlFields,
                                incomingMessage.getPayloadSchemaName()
                                        .startsWith(FORWARDING_OUTBOUND_MESSAGE_PAYLOAD_SCHEMA_PREFIX), mpfs3Helper))
                        .flatMap(updatedInnerPayload -> MessageUtils
                                .getUpdatedPayloadForForwardingMessage(incomingMessage.getPayload(),
                                        incomingMessage.getPayloadSchemaName(), updatedInnerPayload,
                                        mpfIntermediateMessageV2.getContextLogger(), mpfs3Helper)))
                .doOnError(err -> mpfIntermediateMessageV2.getContextLogger().error("Failed to generate presigned "
                        + "urls for incoming message with id " + incomingMessage.getS3MessageKey(), err));
    }

    /**
     * Convert payload into map, and generate pre-signed URLs for fields populated with URIs.
     *
     * @param payloadToUpdate   Payload object to update
     * @param payloadSchemaName Payload Schema Name
     * @param urlFields         List of pre-signed URL fields on the object
     * @param isMultiRegion     Indicate if the message is multi-region
     * @return Single of updated payload String
     */
    private Single<String> mapAndUpdatePayloadWithUrls(GenericTLObject payloadToUpdate, String payloadSchemaName,
                                                       List<String> urlFields, boolean isMultiRegion,
                                                       MPFS3Helper mpfs3Helper) {
        return mpfs3Helper.generatePresignedUrlsFromMPFS3Location(urlFields, payloadToUpdate,
                payloadSchemaName, isMultiRegion);
    }

    protected Single<MPFIntermediateMessageV2> decodeAndValidatePayload(
            MPFIntermediateMessageV2 mpfIntermediateMessage, String payload) {
        return decodePayloadBasedOnHandler(payload, mpfIntermediateMessage, moduleContext)
                .map(mpfIntermediateMessage::withDecodedPayload)
                .flatMap(message -> validateJson(message, payload));
    }

    /**
     * Decodes the incoming message to be processed based on the handler's payload class
     *
     * @param payload                message payload to process
     * @param mpfIntermediateMessage message to process
     * @param moduleContext          module context to use
     * @return single of the decoded TLObject
     */
    Single<TLObject> decodePayloadBasedOnHandler(String payload, MPFIntermediateMessageV2 mpfIntermediateMessage,
                                                 ModuleContext moduleContext) {
        return Single.fromCallable(() -> {
            Class[] classArgs = new Class[2];
            classArgs[0] = DnpContextRx.class;
            classArgs[1] = mpfIntermediateMessage.getMessage().getMessageClass() == MPFMessageClass.COMPOSITE
                    ? CompositeMessage.class
                    : SingleMessage.class;
            Class<?> messagePayloadClazz = (Class<?>) ((ParameterizedType) messageHandlerRx.getClass()
                    .getMethod("processMessage", classArgs).getParameters()[1]
                    .getParameterizedType()).getActualTypeArguments()[0];
            mpfIntermediateMessage.getContextLogger().debug("Decoding message payload to class: {}",
                    messagePayloadClazz.getCanonicalName());
            return messagePayloadClazz;
        }).flatMap(payloadClazz -> {
            if (payloadClazz == TLObject.class) {
                mpfIntermediateMessage.getContextLogger().debug("The message handler is expecting generic"
                        + " TLObject, falling back to decoding based on payload schema.");
                return decodePayload(payload, mpfIntermediateMessage, moduleContext);
            } else if (payloadClazz == TLJsonObject.class) {
                return TLJsonObject.tlFromJson(payload).toSingle();
            }
            return Json.decodeValueRelaxed(payload, payloadClazz).toSingle()
                    .map(TLObject.class::cast);
        }).onErrorResumeNext(ex -> {
            mpfIntermediateMessage.getContextLogger().warn("Failed to decode message payload based on "
                            + "handler's payload class, falling back to decoding based on payload schema",
                    ex);
            return decodePayload(payload, mpfIntermediateMessage, moduleContext);
        });
    }

    /**
     * Decodes incoming messages to be processed.
     *
     * @param payload                message payload to process
     * @param mpfIntermediateMessage message to process
     * @param moduleContext          module context to use
     * @return single of the decoded TLObject
     */
    Single<TLObject> decodePayload(String payload, MPFIntermediateMessageV2 mpfIntermediateMessage,
                                   ModuleContext moduleContext) {
        String payloadSchemaName = mpfIntermediateMessage.getMessage().getPayloadSchemaName();
        return Single.just(payloadSchemaName)
                .map(PojoSchemaUtils::getFullClassName)
                .map(moduleContext.getModuleClassLoader()::loadClass)
                .flatMap(payloadClazz -> Json.decodeValue(payload, payloadClazz).toSingle()
                        .map(TLObject.class::cast)
                        .onErrorResumeNext(ex -> Single.error(new MPFBadRequestException("Payload schema ["
                                + payloadSchemaName + "] doesn't match configured schema", ex))))
                .onErrorResumeNext(ex -> {
                    if (ex instanceof ClassNotFoundException) {
                        mpfIntermediateMessage.getContext().log().info(
                                "Unable to find class for [{}], creating TLJsonObject instead",
                                payloadSchemaName);
                        return TLJsonObject.tlFromJson(payload)
                                .mapException(err ->
                                        new MPFInternalServerErrorException("Failed to load payload class", err))
                                .toSingle();
                    } else {
                        return Single.error(ex);
                    }
                });
    }

    private Single<MPFIntermediateMessageV2> validateJson(MPFIntermediateMessageV2 message, String payload) {
        if (message.getDecodedPayload() instanceof TLJsonObject) {
            // Skip validation
            return Single.just(message);
        } else {
            return JsonSchemaManager.getInstance(moduleContext)
                    .validateJson(vertx, moduleContext.getApplicationName(), payload,
                            FilenameUtils.removeExtension(message.getMessage().getPayloadSchemaName()),
                            message.getContextLogger())
                    .toSingleDefault(message);
        }
    }

    /**
     * Convert the payload of an incoming MPF message to a GenericTLObject.
     * Avoids problems with explicitly casting the payload as a Java object in JS modules.
     *
     * @param mpfIntermediateMessage Incoming intermediate message to set converted payload on
     * @param payload                Payload to convert
     * @return MPFIntermediateMessage with payload in form of GenericTLObject
     */
    protected Single<MPFIntermediateMessageV2> makePayloadForJsHandler(
            MPFIntermediateMessageV2 mpfIntermediateMessage, String payload) {
        return JsonSchemaManager.getInstance(moduleContext)
                .validateJson(vertx, moduleContext.getApplicationName(), payload,
                        FilenameUtils.removeExtension(mpfIntermediateMessage.getMessage().getPayloadSchemaName()),
                        mpfIntermediateMessage.getContextLogger())
                .toSingleDefault(mpfIntermediateMessage
                        .withDecodedPayload(Json.decodeValue(payload, GenericTLObject.class).get()));
    }

    protected Timer createMessageHandlerTimer(MPFIntermediateMessageV2 mpfIntermediateMessage,
                                              String messageHandlerType, String messageHandlerCodeType) {
        MPFMessageClass messageClass = mpfIntermediateMessage.getMessage().getMessageClass();
        return metricsRegistry.timer(MESSAGE_HANDLER_TIMER_METRIC_CLASS, MESSAGE_HANDLER_EXECUTION_TIME_TIMER,
                Arrays.asList(Pair.of(MESSAGE_CLASS_TAG,
                                messageClass != null ? messageClass.name() : MESSAGE_CLASS_MISSING_TAG),
                        Pair.of(MESSAGE_HANDLER_TYPE_TAG, messageHandlerType),
                        Pair.of(MESSAGE_HANDLER_CODE_TYPE_TAG, messageHandlerCodeType)));
    }

    /**
     * Get prefix for message handler
     *
     * @return prefix
     */
    @Override
    public String getPrefix() {
        return moduleContext.getMessageHandlerPrefix();
    }

    @Override
    public String getName() {
        return String.format("%s:%s", messageService, messageType);
    }

    @Override
    public String getMessageService() {
        return messageService;
    }

    public abstract DnpContextBuilder.BuilderType getBuilderType();

    /**
     * Abstract method to get annotations for reactive or nonreactive activity handlers
     *
     * @return Try of TLMessageHandler
     */
    protected Try<TLMessageHandler> getAnnotationInformation() {
        return Try.ofNullable(tlMessageHandler)
                .mapException(ex -> new IllegalArgumentException("No annotation found [TLMessageHandler]"));
    }

    private void setAnnotationInformation(ScanRecord scanRecord) {
        Try.ofNullable(scanRecord)
                .mapTry(MessageScanRecord.class::cast)
                .map(MessageScanRecord::getHandlerInfo)
                .map(this::createTLMessageHandler)
                .recoverWith(ex -> Try.ofNullable(scanRecord)
                        .mapTry(JavaClassScanRecord.class::cast)
                        .map(JavaClassScanRecord::getAnnotatedClass)
                        .map(clazz -> clazz.getAnnotation(TLMessageHandler.class))
                        .filter(Objects::nonNull)
                        .mapException(ex1 -> {
                            if (ex1 instanceof NoSuchElementException) {
                                return new IllegalArgumentException("Invalid message ScanRecord type: "
                                        + scanRecord.getClass().getName());
                            }
                            return ex1;
                        }))
                .onSuccess(this::setTLMessageHandler)
                .onFailure(ex -> defaultLogger.error("Failed to set annotation information [TLMessageHandler]", ex));
    }

    private TLMessageHandler createTLMessageHandler(MessageHandler messageHandler) {
        return new TLMessageHandler() {
            @Override
            public Class<? extends Annotation> annotationType() {
                return TLMessageHandler.class;
            }

            @Override
            public String messageType() {
                return messageHandler.getMessageType();
            }

            @Override
            public boolean disableTranslation() {
                return messageHandler.isDisableTranslation();
            }

            @Override
            public boolean disableLinking() {
                return messageHandler.isDisableLinking();
            }

            @Override
            public String messageService() {
                return messageHandler.getMessageService();
            }

            @Override
            public String[] uses() {
                return new String[0];
            }

            @Override
            public String[] policies() {
                return new String[0];
            }

            @Override
            public String[] enforcementPoints() {
                return messageHandler.getEnforcementPoints();
            }
        };
    }

    private void setTLMessageHandler(TLMessageHandler tlMessageHandler) {
        this.tlMessageHandler = tlMessageHandler;
    }

    /***
     * During processing by the message handler, the application may use lib-admin-utils to change ownership,
     * processNetwork, authZToken, etc. for outbound messages. We need to capture these changes into subsequent
     * requests
     * @param mpfIntermediateMessage MPF intermediate message containing headers and context
     * @return mpfIntermediateMessage
     */
    protected Single<MPFIntermediateMessageV2> updateMessageHeaderInternalFromContext(MPFIntermediateMessageV2
                                                                                              mpfIntermediateMessage) {
        var context = mpfIntermediateMessage.getContext();
        var coreHeaders = (CoreHeadersImpl) context.headers().event();
        HeadersInternalRequestHeaderV2 updatedHeader = mpfIntermediateMessage.getUpdatedHeader();

        if (!StringUtils.equals(updatedHeader.getContextualOwner(), coreHeaders.contextualOwner())) {
            updatedHeader.setContextualOwner(coreHeaders.contextualOwner());
        }
        if (!StringUtils.equals(updatedHeader.getContext().getOwnerId(), coreHeaders.ownerId())) {
            updatedHeader.getContext().setOwnerId(context.headers().event().ownerId());
        }
        if (!StringUtils.equals(updatedHeader.getProcessNetworkId(), coreHeaders.processNetworkId())) {
            updatedHeader.setProcessNetworkId(context.headers().event().processNetworkId());
        }
        if (!StringUtils.equals(updatedHeader.getContext().getAuthzToken(), coreHeaders.getAuthZToken())) {
            updatedHeader.getContext().setAuthzToken(coreHeaders.getAuthZToken());
        }
        return Single.just(mpfIntermediateMessage);
    }

    protected Single<TranslateClient> getTranslateClient(MPFIntermediateMessageV2 mpfIntermediateMessage) {
        return mpfIntermediateMessage.getContext() instanceof DnpContextRx
                ? Single.just(((DnpContextRx) mpfIntermediateMessage.getContext()).translate())
                : Single.just(((DnpContextJs) mpfIntermediateMessage.getContext()).contextRx().translate());
    }

    /**
     * Getter for moduleContext.
     *
     * @return Value of moduleContext
     */
    public ModuleContext getModuleContext() {
        return moduleContext;
    }

    protected <S extends TLObject> SingleMessage<S> buildSingleMessage(MPFIntermediateMessageV2 intermediateMessage,
                                                                       S payload) {
        return new SingleMessageImpl<>(intermediateMessage, payload);
    }

    /**
     * Update any non-blank presigned url fields for the payloads of outgoing messages.
     *
     * @param outgoingMessages Outgoing messages to update
     * @param context          TL Context
     * @param mpfS3Helper      Helper for s3 ops
     * @return Single of outgoing messages with payloads updated for copied presignedUrl MPF s3 locations
     */
    protected Single<List<Message>> updateMessagePayloadsForOutgoingMessages(
            List<Message> outgoingMessages, TLContext context, MPFS3Helper mpfS3Helper) {
        return Observable.fromIterable(outgoingMessages)
                .flatMapSingle(outgoingMessage ->
                        updateMessagePayloadForOutgoingMessage(outgoingMessage, context, mpfS3Helper)).toList();
    }

    /**
     * Update any non-blank presigned url fields for the payload of an outgoing message.
     *
     * @param message       Outgoing message with payload to update.
     * @param context       TL Context
     * @param mpfS3Helper   Helper for s3 ops
     * @return Single of updated message.
     */
    protected Single<Message> updateMessagePayloadForOutgoingMessage(Message message, TLContext context,
                                                                   MPFS3Helper mpfS3Helper) {
        return MessageUtils.getPayloadToUpdateForOutgoingMessage(message)
                .flatMap(payloadToUpdateAndSchemaName -> MPFPayloadScanner.getInstance()
                        .getPreSignedUrlFields(new EventClientHolder(context), payloadToUpdateAndSchemaName.getRight())
                        .flatMap(urlFields -> {
                            context.log().debug(() -> "Found presignedUrl fields " + urlFields + " for "
                                    + "payloadSchemaName " + payloadToUpdateAndSchemaName.getRight());
                            return mpfS3Helper.copyPresignedUrlsToMPFS3Location(urlFields,
                                            payloadToUpdateAndSchemaName.getLeft(),
                                            payloadToUpdateAndSchemaName.getRight(),
                                            message, context.log())
                                    .andThen(Single.defer(() -> Single.just(mapper
                                            .writeValueAsString(payloadToUpdateAndSchemaName.getLeft()))));
                        })).flatMap(updatedPayload -> MessageUtils.getUpdatedPayloadForOutgoingMessage(message,
                                updatedPayload)
                        .map(message::withPayload));
    }

    /**
     * Create forwarding outbound mpf messages for multi-region messages and add them to the outgoing message list.
     *
     * @param outgoingMessages         Outgoing messages
     * @param mpfIntermediateMessageV2 Incoming intermediate message
     * @param mpfS3helper              Helper for s3 ops
     * @return Single list of outgoing messages with outbound message for each multi-region message.
     */
    protected Single<List<Message>> addAllOutgoingOutboundMessages(List<Message> outgoingMessages,
                                                                   MPFIntermediateMessageV2 mpfIntermediateMessageV2,
                                                                   MPFS3Helper mpfS3helper) {
        return createAllOutgoingOutboundMessages(outgoingMessages, mpfIntermediateMessageV2, mpfS3helper)
                .map(outboundMessages -> {
                    outgoingMessages.addAll(outboundMessages);
                    return outgoingMessages;
                });
    }

    /**
     * Create forwarding outbound mpf messages for multi-region messages.
     *
     * @param outgoingMessages         Outgoing messages
     * @param mpfIntermediateMessageV2 Incoming intermediate message
     * @param mpfS3Helper              Helper for s3 ops
     * @return Single list of outgoing outbound messages.
     */
    protected Single<List<Message>> createAllOutgoingOutboundMessages(
            List<Message> outgoingMessages, MPFIntermediateMessageV2 mpfIntermediateMessageV2,
                MPFS3Helper mpfS3Helper) {
        MetricRegistry metricRegistry = ModuleCollection.getItem(moduleContext, MetricRegistry.class);
        return getTranslateClient(mpfIntermediateMessageV2)
                .flatMap(translateClient -> Observable.fromIterable(outgoingMessages)
                        .filter(MultiRegionMessageUtils::isOutgoingMessageMultiRegion)
                        .flatMapSingle(message -> MultiRegionMessageUtils.createOutboundMessage(message,
                                    moduleContext, mpfIntermediateMessageV2.getContextLogger(),
                                    disableTranslate ? Optional.empty() : Optional.of(translateClient),
                                    mpfS3Helper, metricRegistry))
                        .toList())
                .map(outboundMessages -> {
                    mpfIntermediateMessageV2.getContextLogger().debug(() -> "Sending " + outboundMessages.size()
                            + " of " + outboundMessages.size() + " messages cross-region.");
                    return outboundMessages;
                });
    }

    /**
     * Filter out any multi-region messages from the list of outgoing messages.
     *
     * @param outgoingMessages Outgoing messages to filter
     * @return All outgoing messages that will be published to kafka in the current region.
     */
    protected Single<List<MPFPayloadBase>> filterOutMultiRegionMessages(List<Message> outgoingMessages) {
        return Observable.fromIterable(outgoingMessages)
                .filter(message -> !MultiRegionMessageUtils.isOutgoingMessageMultiRegion(message))
                .map(message -> (MPFPayloadBase) message)
                .toList();
    }

    /**
     * Get the value in MS to set for handler timeout.
     *
     * @return Configured MaxMessageProcessingTimeInMins converted to MS.
     */
    protected long getHandlerExecutionTimeout() {
        int maxMessageProcessingTimeInMins = pipelineManager.getMessagePipelines().stream()
                .map(TLMessagePipeline::getConfig)
                .map(config -> {
                    if (BooleanUtils.isTrue(config.getIsParallelConsumerEnabled())
                            && Objects.nonNull(config.getParallelConsumer())) {
                        return config.getParallelConsumer().getMaxMessageProcessingTimeInMins();
                    }
                    return config.getMaxMessageProcessingTimeInMins();
                })
                .filter(Objects::nonNull)
                .max(Comparator.naturalOrder())
                .orElse(MAX_MESSAGE_PROCESSING_TIME_IN_MINS_DEFAULT);
        return (long) maxMessageProcessingTimeInMins * 60 * 1000;     // Convert to milliseconds
    }

    @Override
    public Completable preCommitHook(DnpContextRx dnpContextRx,
                                     List<Pair<String, String>> messageProcessingIdTypePairs) {
        return messageHandlerRx.preCommitHook(dnpContextRx, messageProcessingIdTypePairs);
    }

    /**
     * Set the callstack back to its original value.
     *
     * @param message           Intermediate Message
     * @param originalCallStack Original Call stack
     * @return Intermediate Message
     */
    protected static Single<MPFIntermediateMessageV2> setCallStackToOriginal(MPFIntermediateMessageV2 message,
                                                                      Map<String, Object> originalCallStack) {
        return Single.fromCallable(() -> {
            message.getMessage().getContext().getHeaders().setStack(new HashMap<>(originalCallStack));
            return message;
        });
    }

    /**
     * Get a new Map containing the original call stack or just an empty stack if the existing one is null.
     *
     * @param existingStack Existing stack
     * @return new HashMap of the existing stack
     */
    protected Map<String, Object> getOriginalCallStack(Map<String, Object> existingStack) {
        return Objects.nonNull(existingStack)
                ? new HashMap<>(existingStack)
                : new HashMap<>();
    }

    /**
     * Validate the MPFS3TagFiles on outgoing messages.
     *
     * @param outgoingMessages List of outgoing messages
     */
    protected void validateTagFiles(List<Message> outgoingMessages) throws MPFIllegalArgumentException {
        Set<Pair<String, S3TypeEnum>> tagFileKeys = new ConcurrentHashSet<>();
        for (Message message : outgoingMessages) {
            if (Objects.nonNull(message.getMpfS3TagFile())) {
                MPFS3TagFile tagFile = message.getMpfS3TagFile();
                if (StringUtils.isBlank(tagFile.getS3Key())) {
                    throw new MPFIllegalArgumentException(TAG_FILE_S3_KEY_IS_BLANK);
                } else if (Objects.isNull(tagFile.getS3TypeEnum())) {
                    throw new MPFIllegalArgumentException(TAG_FILE_S3_TYPE_ENUM_IS_NULL);
                } else if (tagFileKeys.contains(Pair.of(tagFile.getS3Key(), tagFile.getS3TypeEnum()))) {
                    throw new MPFIllegalArgumentException(DUPLICATE_TAG_FILE_S3_KEYS + tagFile.getS3Key());
                }
                tagFileKeys.add(Pair.of(tagFile.getS3Key(), tagFile.getS3TypeEnum()));
            }
        }
    }
}
