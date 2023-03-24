/*
 * Copyright (C) 2023. TraceLink Inc.
 * All rights reserved.
 * www.tracelink.com
 */

package com.tracelink.dnp.sdk.handlers.messages.v2;

import com.fasterxml.jackson.core.type.TypeReference;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.tracelink.dnp.api.TLObject;
import com.tracelink.dnp.api.annotation.TLMessageHandler;
import com.tracelink.dnp.api.context.TLContext;
import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.api.context.messages.MPFMessageClass;
import com.tracelink.dnp.api.context.metric.MetricClient;
import com.tracelink.dnp.api.context.rx.DnpContextRx;
import com.tracelink.dnp.api.context.translate.TranslateClient;
import com.tracelink.dnp.api.context.transport.rx.EventClientRx;
import com.tracelink.dnp.api.exceptions.MPFBadRequestException;
import com.tracelink.dnp.api.exceptions.MPFInternalServerErrorException;
import com.tracelink.dnp.api.messages.v2.handlers.rx.TLMessageHandlerRxV2;
import com.tracelink.dnp.api.messages.v2.payload.SingleMessage;
import com.tracelink.dnp.api.models.TLJsonObject;
import com.tracelink.dnp.pojos.forwarding.outboundmpfmessagev1.ForwardingOutboundMpfMessageV1;
import com.tracelink.dnp.pojos.headers.HeaderContextV2;
import com.tracelink.dnp.pojos.headers.internalrequestheaderv2.HeadersInternalRequestHeaderV2;
import com.tracelink.dnp.sdk.MPFContextReqsCarrier;
import com.tracelink.dnp.sdk.appregister.JavaClassScanRecord;
import com.tracelink.dnp.sdk.appregister.MessageScanRecord;
import com.tracelink.dnp.sdk.appregister.ScanRecord;
import com.tracelink.dnp.sdk.context.DnpContextBuilder;
import com.tracelink.dnp.sdk.context.ModuleContext;
import com.tracelink.dnp.sdk.context.headers.CoreHeadersImpl;
import com.tracelink.dnp.sdk.context.js.DnpContextJs;

import com.tracelink.dnp.sdk.graal.GraalContext;
import com.tracelink.dnp.sdk.handlers.DnpBaseProcessor;
import com.tracelink.dnp.sdk.handlers.messages.MessageHandlerType;
import com.tracelink.dnp.sdk.handlers.messages.TLMessageProcessor;
import com.tracelink.dnp.sdk.logging.LogLicensePlate;
import com.tracelink.dnp.sdk.metrics.DefaultMetricRegistry;
import com.tracelink.dnp.sdk.models.GenericTLObject;
import com.tracelink.dnp.sdk.models.moduledef.MessageHandler;
import com.tracelink.dnp.sdk.mpf.message.MPFPayloadBase;
import com.tracelink.dnp.sdk.mpf.message.v1.MessageInternal;
import com.tracelink.dnp.sdk.mpf.message.v2.MPFIntermediateMessageV2;
import com.tracelink.dnp.sdk.mpf.message.v2.Message;
import com.tracelink.dnp.sdk.mpf.message.v2.messagewrapper.SingleMessageImpl;
import com.tracelink.dnp.sdk.mpf.utils.MPFPayloadScanner;
import com.tracelink.dnp.sdk.mpf.utils.MPFS3Client;
import com.tracelink.dnp.sdk.mpf.utils.MPFS3Helper;
import com.tracelink.dnp.sdk.mpf.utils.MessageUtils;
import com.tracelink.dnp.sdk.mpf.utils.NotificationMessageUtils;
import com.tracelink.dnp.sdk.mpf.utils.RequestMessageUtils;
import com.tracelink.dnp.sdk.pool.GenericReferencedObjectPool;
import com.tracelink.dnp.sdk.utils.CallStackUtils;
import com.tracelink.dnp.sdk.utils.EventUtils;
import com.tracelink.dnp.sdk.utils.GlobalConstants;
import com.tracelink.dnp.sdk.utils.JsonSchemaManager;
import com.tracelink.dnp.sdk.utils.PojoSchemaUtils;
import com.tracelink.dnp.sdk.utils.Utils;
import com.tracelink.dnp.utils.functional.Try;
import com.tracelink.dnp.utils.parser.Json;
import com.tracelink.dnp.utils.parser.JsonObject;
import com.tracelink.wvcache.WVCacheConfigurationSettings;
import com.tracelink.wvcache.wvcache.MemcachedClientDelegate;
import io.micrometer.core.instrument.Timer;
import io.reactivex.Completable;
import io.reactivex.Observable;
import io.reactivex.Single;
import io.vertx.reactivex.core.Vertx;
import org.apache.commons.collections4.MapUtils;
import org.apache.commons.io.FilenameUtils;
import org.apache.commons.lang3.StringUtils;
import org.apache.commons.lang3.tuple.Pair;

import java.lang.annotation.Annotation;
import java.net.URISyntaxException;
import java.util.Arrays;
import java.util.List;
import java.util.Map;
import java.util.NoSuchElementException;
import java.util.Objects;
import java.util.Optional;
import java.util.function.Function;

import static com.tracelink.dnp.sdk.mpf.utils.MessageUtils.KAFKA_STORAGE_PAYLOAD_SIZE_KEY;
import static com.tracelink.dnp.sdk.mpf.utils.MessageUtils.createLoggerForHandler;
import static com.tracelink.dnp.sdk.mpf.utils.MessageUtils.createOutboundPayloadWithEncodedMessage;
import static com.tracelink.dnp.sdk.mpf.utils.MessageUtils.createOutboundPayloadWithMessageFile;
import static com.tracelink.dnp.utils.DnpUtils.utcNow;
import static com.tracelink.dnp.utils.DnpUtils.uuid;

/**
 * Base class for all V2 message processors
 * Created by itopping 17Dec2021
 */
public abstract class DnpBaseMessageProcessorV2<T> extends DnpBaseProcessor implements TLMessageProcessor {
    protected String messageService;
    protected String messageType;
    protected boolean disableTranslate = false;
    protected ContextLogger defaultLogger;

    protected final Vertx vertx;
    protected final JsonObject moduleConfig;
    protected final ModuleContext moduleContext;
    protected final MPFS3Helper mpfS3Helper;
    protected final MPFS3Client mpfS3Client;
    protected final TLMessageHandlerRxV2 messageHandlerRx;
    protected final Map<WVCacheConfigurationSettings, MemcachedClientDelegate> memcachedClientDelegateMap;
    protected final MessageHandlerType messageHandlerType;
    protected final MessageHandler jsMessageHandlerInfo;
    protected final Function<String, GenericReferencedObjectPool<GraalContext>> jsContextPoolSupplier;
    private TLMessageHandler tlMessageHandler;

    protected final Timer preProcessingTimer;
    protected final Timer postProcessingTimer;

    protected final MetricClient metricsRegistry;
    private static final String MESSAGE_HANDLER_TIMER_METRIC_NAME = "message.handler.execution.time";
    private static final String MESSAGE_CLASS_TIMER_TAG_KEY = "message.class";
    private static final String MESSAGE_CLASS_TIMER_MISSING_TAG_VALUE = "-";
    private static final String MESSAGE_HANDLER_TYPE_TIMER_TAG_KEY = "message.handler.type";
    private static final String MESSAGE_HANDLER_CODE_TYPE_TIMER_TAG_KEY = "message.handler.code.type";
    protected static final String MESSAGE_HANDLER_CODE_TYPE_JS_TIMER_TAG_VALUE = "js";
    protected static final String MESSAGE_HANDLER_CODE_TYPE_RX_TIMER_TAG_VALUE = "rx";
    protected static final Class<TLMessageProcessor> MESSAGE_HANDLER_TIMER_METRIC_CLASS = TLMessageProcessor.class;
    protected final ObjectMapper mapper;

    DnpBaseMessageProcessorV2(DnpMessageProcessorV2Builder builder) {
        this.vertx = builder.getVertx();
        this.moduleConfig = builder.getConfig();
        this.moduleContext = builder.getModuleContext();
        this.defaultLogger = createStartupLogger(builder.getLicensePlate());
        this.mpfS3Helper = new MPFS3Helper(defaultLogger, moduleContext, vertx);
        this.mpfS3Client = new MPFS3Client(builder.getPipelineManager());
        this.messageHandlerRx = builder.getMessageHandlerRx();
        this.messageHandlerType = builder.getMessageHandlerType();
        this.memcachedClientDelegateMap = builder.getMemcachedClientDelegateMap();
        this.jsMessageHandlerInfo = builder.getJsMessageHandlerInfo();
        this.jsContextPoolSupplier = builder.getJsContextPoolSupplier();
        this.metricsRegistry = DefaultMetricRegistry.instance(moduleContext);
        this.preProcessingTimer = metricsRegistry.timer(this.getClass().getSuperclass(), "preprocess.latency");
        this.postProcessingTimer = metricsRegistry.timer(this.getClass().getSuperclass(), "postprocess.latency");
        this.businessContextCfg = parseBusinessContextConfiguration(moduleConfig);
        this.mapper = new ObjectMapper();

        setAnnotationInformation(builder.getScanRecord());
    }

    protected void logMessage(ContextLogger logger, String messageType, TLObject payload) {
        setBusinessContextLog(logger, messageType, payload);
        logger.info("handleMessage enter [{}] blocking?={}", messageType, false);
    }

    protected abstract <S extends TLObject> Single<T> handleMessage(MPFIntermediateMessageV2 intermediateMessage,
                                                                    S payload);

    protected <S extends TLObject> Single<T> handleMessageBase(MPFIntermediateMessageV2 intermediateMessage,
                                                               S payload) {
        return Single.just(intermediateMessage)
                .doOnSuccess(in -> {
                    ContextLogger logger = intermediateMessage.getContext().log();
                    String messageType = intermediateMessage.getContext().headers().message().messageType();
                    logMessage(logger, messageType, payload);
                })
                .flatMap(in -> {
                    ContextLogger logger = intermediateMessage.getContext().log();
                    String messageProcessingId = intermediateMessage.getMessage().getMessageProcessingId();
                    logger.addBusinessContext("messageProcessingId", messageProcessingId);

                    long startTime = System.currentTimeMillis();
                    return handleMessage(intermediateMessage, payload)
                            .doOnSuccess(ign -> {
                                String messageType = intermediateMessage.getContext().headers().message().messageType();
                                logMessageResponse(logger, messageType, startTime);
                            })
                            .doOnError(ex -> {
                                String messageType = intermediateMessage.getContext().headers().message().messageType();
                                logMessageResponse(logger, messageType, startTime, ex);
                            });
                });
    }

    protected void logMessageResponse(ContextLogger logger, String messageType, long startTime) {
        long diff = System.currentTimeMillis() - startTime;
        logger.info("handleMessage exit [{}] success, took {} ms", messageType, diff);
    }

    protected void logMessageResponse(ContextLogger logger, String messageType, long startTime, Throwable ex) {
        long diff = System.currentTimeMillis() - startTime;
        logger.error("handleMessage exit [" + messageType + "] error, took " + diff + " ms", ex);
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
        if (null != mpfIntermediateMessage.getUpdatedHeader()) {
            mpfIntermediateMessage.getContextLogger().debug(
                    "Message Service and Type: " + mpfIntermediateMessage.getUpdatedHeader().getEventName());
        }

        var isHandlerDisableLinking = getAnnotationInformation().map(TLMessageHandler::disableLinking).orElse(false);
        return DnpContextBuilder.ofType(type)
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
                .withJsContextPoolSupplier(mpfIntermediateMessage.getContextReqs().getPoolSupplier())
                .withHandlerDisableLinking(isHandlerDisableLinking)
                .build()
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

        var isHandlerDisableLinking = getAnnotationInformation().map(TLMessageHandler::disableLinking).orElse(false);
        return DnpContextBuilder.ofType(type)
                .withConfig(moduleConfig)
                .withHeader(createHeadersForPreCommitHook(moduleContext, contextLogger))
                .withLogger(contextLogger)
                .withModuleContext(moduleContext)
                .withVertx(vertx)
                .withVaultKeyLoader(contextReqsCarrier.getVaultKeyLoader())
                .withMemcachedClientDelegateMap(memcachedClientDelegateMap)
                .withPolicyVerifier(contextReqsCarrier.getPolicyVerifier())
                .withPrefixLookupManager(contextReqsCarrier.getPrefixLookupManager())
                .withJsContextPoolSupplier(contextReqsCarrier.getPoolSupplier())
                .withHandlerDisableLinking(isHandlerDisableLinking)
                .build()
                // Throw an error if context is not built
                .switchIfEmpty(Single.error(new MPFInternalServerErrorException("Cannot build Context")));
    }

    private HeadersInternalRequestHeaderV2 createHeadersForPreCommitHook(ModuleContext moduleContext,
                                                                 ContextLogger contextLogger) {
        var headerContext = new HeaderContextV2()
                .withAppName(moduleContext.getAppName())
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
    Single<MPFIntermediateMessageV2> updateHeaders(MPFIntermediateMessageV2 imMessage) {
        HeadersInternalRequestHeaderV2 header = imMessage.getMessage().getContext().getHeaders();
        HeaderContextV2 context = imMessage.getMessage().getContext().getHeaders().getContext();

        return Single.just(imMessage.withUpdatedHeader(new HeadersInternalRequestHeaderV2()
                .withEventName(String.format("%s:%s", messageService, messageType))
                .withCorrelationId(StringUtils.EMPTY)
                .withLicensePlate(new LogLicensePlate(header.getLicensePlate()).generateChildLicensePlate())
                .withLocalizationCode(header.getLocalizationCode())
                .withDataspace(header.getDataspace())
                .withFromMethod(StringUtils.EMPTY)
                .withStack(header.getStack())
                .withSpanId(header.getSpanId())
                .withTraceId(header.getTraceId())
                .withContextualOwner(header.getContextualOwner())
                .withProcessNetworkId(header.getProcessNetworkId())
                .withPartnerNetworkNodeId(header.getPartnerNetworkNodeId())
                .withBusinessObjectTypeId(header.getBusinessObjectTypeId())
                .withContext(new HeaderContextV2()
                        .withAuthzToken(context.getAuthzToken())
                        .withEventId(uuid())
                        .withOwnerId(context.getOwnerId())
                        .withAppName(moduleContext.getAppName())
                        .withPublisher(uuid())
                        .withTimestamp(utcNow()))
                .withIsMock(false)
                .withAdditionalProperty(EventUtils.HEADER_MESSAGE_TYPE_KEY, messageType)));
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
     * @return message with updated presignedS3MessageFile if present.
     * @throws URISyntaxException if present presignedS3MessageFile URI is invalid.
     */
    protected MPFIntermediateMessageV2 validateAndUpdatePresignedS3MessageFile(
            MPFIntermediateMessageV2 imMessage) throws URISyntaxException {
        boolean isOutboundMessageWithPresignedS3 =
                imMessage.getDecodedPayload() instanceof ForwardingOutboundMpfMessageV1
                        && ((ForwardingOutboundMpfMessageV1) imMessage.getDecodedPayload())
                                .getData().getPresignedS3MessageFile() != null;
        if (isOutboundMessageWithPresignedS3) {
            ForwardingOutboundMpfMessageV1 outboundMessagePayload =
                    (ForwardingOutboundMpfMessageV1) imMessage.getDecodedPayload();
            return imMessage.withDecodedPayload(
                    outboundMessagePayload.withData(
                            outboundMessagePayload.getData().withPresignedS3MessageFile(
                                    mpfS3Client.generatePresignedUrlTransfer(
                                            outboundMessagePayload.getData().getPresignedS3MessageFile()
                                    )
                            )
                    )
            );
        } else {
            return imMessage;
        }
    }

    /**
     * Generates pre-signed urls for any non-empty presignedUrl suffixed fields in the incoming message.
     *
     * @param mpfIntermediateMessageV2 Intermediate message with incoming message to generate pre-signed urls for.
     * @return Message payload updated with generated pre-signed urls
     */
    protected Single<String> generatePresignedUrlsForIncomingMessagePayload(
            MPFIntermediateMessageV2 mpfIntermediateMessageV2) {
        Message incomingMessage = mpfIntermediateMessageV2.getMessage();
        return MessageUtils.getPayloadToUpdateForIncomingMessage(incomingMessage.getPayload(),
                        incomingMessage.getPayloadSchemaName())
                .flatMap(payloadToUpdateAndSchemaName -> MPFPayloadScanner.getInstance()
                        .getPreSignedUrlFields(getEventClient(mpfIntermediateMessageV2.getContext()),
                                payloadToUpdateAndSchemaName.getRight())
                        .flatMap(urlFields -> mapAndUpdatePayloadWithUrls(payloadToUpdateAndSchemaName.getLeft(),
                                payloadToUpdateAndSchemaName.getRight(), urlFields))
                        .flatMap(updatedInnerPayload ->
                                MessageUtils.getUpdatedPayloadForIncomingMessage(incomingMessage.getPayload(),
                                        incomingMessage.getPayloadSchemaName(), updatedInnerPayload)))
                .doOnError(err -> mpfIntermediateMessageV2.getContextLogger().error("Failed to generate presigned "
                        + "urls for incoming message with id " + incomingMessage.getS3MessageKey(), err));
    }

    /**
     * Get Rx Event Client from the context.
     *
     * @param context TLContext
     * @return Event Client Rx
     */
    private EventClientRx getEventClient(TLContext context) {
        return context instanceof DnpContextRx
                ? ((DnpContextRx) context).transport().events()
                : ((DnpContextJs) context).contextRx().transport().events();
    }

    /**
     * Convert payload into map, and generate pre-signed URLs for fields populated with URIs.
     *
     * @param payloadToUpdate   Payload object to update
     * @param payloadSchemaName Payload Schema Name
     * @param urlFields         List of pre-signed URL fields on the object
     * @return Single of updated payload String
     */
    private Single<String> mapAndUpdatePayloadWithUrls(GenericTLObject payloadToUpdate, String payloadSchemaName,
                                                       List<String> urlFields) {
        Map<String, Object> payload = mapper.convertValue(payloadToUpdate, new TypeReference<>() {});
        return mpfS3Helper.generatePresignedUrlsFromMPFS3Location(urlFields, payload, payloadSchemaName, mpfS3Client);
    }

    protected Single<MPFIntermediateMessageV2> decodeAndValidatePayload(
            MPFIntermediateMessageV2 mpfIntermediateMessage, String payload) {
        return decodePayload(payload, mpfIntermediateMessage, moduleContext)
                .map(mpfIntermediateMessage::withDecodedPayload)
                .flatMap(message -> validateJson(message, payload));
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
                        mpfIntermediateMessage.getContextLogger().info(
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
                    .validateJson(vertx, moduleContext.getAppName(), payload,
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
                .validateJson(vertx, moduleContext.getAppName(), payload,
                        FilenameUtils.removeExtension(mpfIntermediateMessage.getMessage().getPayloadSchemaName()),
                        mpfIntermediateMessage.getContextLogger())
                .toSingleDefault(mpfIntermediateMessage
                        .withDecodedPayload(Json.decodeValue(payload, GenericTLObject.class).get()));
    }

    protected Timer createMessageHandlerTimer(MPFIntermediateMessageV2 mpfIntermediateMessage,
                                              String messageHandlerType, String messageHandlerCodeType) {
        MPFMessageClass messageClass = mpfIntermediateMessage.getMessage().getMessageClass();
        return metricsRegistry.timer(MESSAGE_HANDLER_TIMER_METRIC_CLASS, MESSAGE_HANDLER_TIMER_METRIC_NAME,
                Arrays.asList(Pair.of(MESSAGE_CLASS_TIMER_TAG_KEY,
                                messageClass != null ? messageClass.name() : MESSAGE_CLASS_TIMER_MISSING_TAG_VALUE),
                        Pair.of(MESSAGE_HANDLER_TYPE_TIMER_TAG_KEY, messageHandlerType),
                        Pair.of(MESSAGE_HANDLER_CODE_TYPE_TIMER_TAG_KEY, messageHandlerCodeType)));
    }

    /**
     * Get prefix for message handler
     *
     * @return prefix
     */
    @Override
    public String getPrefix() {
        return moduleContext.getPrefix();
    }

    @Override
    public String getName() {
        return String.format("%s:%s", messageService, messageType);
    }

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
                : Single.just(((DnpContextJs) mpfIntermediateMessage.getContext()).translate());
    }

    private ContextLogger createStartupLogger(String licensePlate) {
        return Utils.createStartUpLogger(this.getClass(), licensePlate, moduleContext);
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
     * Validates an incoming message is not a V1 message.
     * Throws a graceful error that explains the problem if it is V1.
     *
     * @param message generic incoming MPF payload
     * @return Incoming payload
     */
    public Completable validateIntermediateMessage(MPFPayloadBase message) {
        return message instanceof MessageInternal
                ? Completable.error(new MPFBadRequestException("V2 Message handler invoked with a non-V2 message."
                + " Message handler FQN is " + getFQN()
                + ", incoming message type is " + ((MessageInternal) message).getMpfHeaderInternal()
                .getInputMessageType()))
                : Completable.complete();
    }

    /**
     * Update any non-blank presigned url fields for the payloads of outgoing messages.
     *
     * @param outgoingMessages Outgoing messages to update
     * @param context          TL Context
     * @return Single of outgoing messages with payloads updated for copied presignedUrl MPF s3 locations
     */
    protected Single<List<Message>> updateMessagePayloadsForOutgoingMessages(
            List<MPFPayloadBase> outgoingMessages, TLContext context) {
        return Observable.fromIterable(outgoingMessages)
                .flatMapSingle(outgoingMessage ->
                        updateMessagePayloadForOutgoingMessage((Message) outgoingMessage, context)).toList();
    }

    /**
     * Update any non-blank presigned url fields for the payload of an outgoing message.
     *
     * @param message Outgoing message with payload to update.
     * @param context          TL Context
     * @return Single of updated message.
     */
    private Single<Message> updateMessagePayloadForOutgoingMessage(Message message, TLContext context) {
        return MessageUtils.getPayloadToUpdateForOutgoingMessage(message)
                .flatMap(payloadToUpdateAndSchemaName -> MPFPayloadScanner.getInstance()
                        .getPreSignedUrlFields(getEventClient(context), payloadToUpdateAndSchemaName.getRight())
                        .flatMap(urlFields -> {
                            context.log().debug(() -> "Found presignedUrl fields " + urlFields + " for "
                                    + "payloadSchemaName " + payloadToUpdateAndSchemaName.getRight());
                            Map<String, Object> payloadMap = mapper.convertValue(payloadToUpdateAndSchemaName.getLeft(),
                                            new TypeReference<>() {});
                            return mpfS3Helper.copyPresignedUrlsToMPFS3Location(urlFields,
                                    payloadMap,
                                    payloadToUpdateAndSchemaName.getRight(),
                                    message.getS3MessageKey(),
                                    message.getContext().getPublishingOwnerId(),
                                    message.getMessageClass().isResponse
                                            || message.getMessageClass().equals(MPFMessageClass.ERROR_RESPONSE),
                                    mpfS3Client, context.log())
                                    .andThen(Single.defer(() -> Single.just(mapper.writeValueAsString(payloadMap))));
                        })).flatMap(updatedPayload -> MessageUtils.getUpdatedPayloadForOutgoingMessage(message,
                                updatedPayload)
                        .map(message::withPayload)
                        .toSingle());
    }

    /**
     * If message TL region fields are not already populated, default to the processed message's destination region
     *
     * @param outgoingMessage          Outgoing message to set originatingRegion on.
     * @param processedMessageTLRegion Destination region of processed message.
     * @return Updated message
     */
    private Message setMessageTLRegionsIfNeeded(Message outgoingMessage, String processedMessageTLRegion) {
        if (StringUtils.isBlank(outgoingMessage.getOriginatingTLRegion())) {
            outgoingMessage.setOriginatingTLRegion(processedMessageTLRegion);
        }
        if (StringUtils.isBlank(outgoingMessage.getDestinationTLRegion())) {
            outgoingMessage.setDestinationTLRegion(processedMessageTLRegion);
        }
        return outgoingMessage;
    }

    /**
     * Create forwarding outbound mpf messages for multi-region messages and add them to the outgoing message list.
     *
     * @param outgoingMessages         Outgoing messages
     * @param mpfIntermediateMessageV2 Incoming intermediate message
     * @return Single list of outgoing messages with outbound message for each multi-region message.
     */
    protected Single<List<Message>> addAllOutgoingOutboundMessages(List<Message> outgoingMessages,
                                                                   MPFIntermediateMessageV2 mpfIntermediateMessageV2) {
        return getTranslateClient(mpfIntermediateMessageV2)
                .flatMap(translateClient -> Observable.fromIterable(outgoingMessages)
                        .map(message -> setMessageTLRegionsIfNeeded(message,
                                mpfIntermediateMessageV2.getMessage().getDestinationTLRegion()))
                        .filter(MessageUtils::isOutgoingMessageMultiRegion)
                        .flatMapSingle(message -> createOutboundMessage(message,
                                mpfIntermediateMessageV2.getContextLogger(),
                                disableTranslate ? Optional.empty() : Optional.of(translateClient)))
                        .toList())
                .map(outboundMessages -> {
                    mpfIntermediateMessageV2.getContextLogger().debug(() -> "Sending " + outboundMessages.size()
                            + " of " + outboundMessages.size() + " messages cross-region.");
                    outgoingMessages.addAll(outboundMessages);
                    return outgoingMessages;
                });
    }

    /**
     * Create forwarding outbound message for the given multi-region message
     *
     * @param multiRegionMessage Outgoing message being sent cross-region
     * @param logger             Logger to create message with
     * @param translateClient    Translate client to create message with
     * @return Forwarding outbound message wrapping the given multi-region message
     */
    private Single<Message> createOutboundMessage(Message multiRegionMessage, ContextLogger logger,
                                                  Optional<TranslateClient> translateClient) {
        return saveMessageAndCreateOutboundPayload(multiRegionMessage)
                .flatMap(outboundMessagePayload -> multiRegionMessage.getMessageClass() == MPFMessageClass.FACT
                        ? NotificationMessageUtils.createOutboundMpfFactMessage(outboundMessagePayload,
                        multiRegionMessage.getContext().getHeaders(), logger, translateClient)
                        : RequestMessageUtils.createOutboundMpfRequestMessage(multiRegionMessage,
                        outboundMessagePayload, logger, translateClient))
                .map(outboundMessage ->
                        setMessageTLRegionsIfNeeded(outboundMessage, multiRegionMessage.getOriginatingTLRegion()));
    }

    /**
     * Save the multi-region message to s3 and create the outbound message payload for that message.
     * If message size is smaller than kafkaStoragePayloadSize will save to static s3 bucket and use appS3Message
     * If message size is larger than kafkaStoragePayloadSize will save to static and transfer s3 buckets and use URI.
     *
     * @param multiRegionMessage Multi-region message to save
     * @return Forwarding outbound message payload containing either the message itself or the URI for its message file
     */
    private Single<ForwardingOutboundMpfMessageV1> saveMessageAndCreateOutboundPayload(Message multiRegionMessage) {
        return mpfS3Helper.saveMPFMessageToS3(multiRegionMessage, multiRegionMessage.determineS3MessageKey(),
                        mpfS3Client)
                .flatMap(ign -> Json.encode(multiRegionMessage).toSingle())
                // TODO TL-1282 Access kafkaStoragePayloadSize from deployment mpf config instead of app config
                .flatMap(encodedMessage -> encodedMessage.length() < MapUtils.getInteger(moduleContext.getConfigMap(),
                        KAFKA_STORAGE_PAYLOAD_SIZE_KEY, MessageUtils.MAX_PAYLOAD_SIZE_KAFKA_STORAGE_DEFAULT)
                        ? Single.just(createOutboundPayloadWithEncodedMessage(encodedMessage,
                        multiRegionMessage.getDestinationTLRegion()))
                        : mpfS3Helper.saveMPFMessageToTransferS3(multiRegionMessage, mpfS3Client)
                        .map(transferS3Key -> createOutboundPayloadWithMessageFile(transferS3Key,
                                multiRegionMessage.getDestinationTLRegion())));
    }

    /**
     * Filter out any multi-region messages from the list of outgoing messages.
     *
     * @param outgoingMessages Outgoing messages to filter
     * @return All outgoing messages that will be published to kafka in the current region.
     */
    protected Single<List<MPFPayloadBase>> filterOutMultiRegionMessages(List<Message> outgoingMessages) {
        return Observable.fromIterable(outgoingMessages)
                .filter(message -> !MessageUtils.isOutgoingMessageMultiRegion(message))
                .map(message -> (MPFPayloadBase) message)
                .toList();
    }

    @Override
    public Completable preCommitHook(DnpContextRx dnpContextRx,
                                     List<Pair<String, String>> messageProcessingIdTypePairs) {
        return messageHandlerRx.preCommitHook(dnpContextRx, messageProcessingIdTypePairs);
    }
}
