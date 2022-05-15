/*
 * Copyright (C) 2022. TraceLink Inc.
 * All rights reserved.
 * www.tracelink.com
 */

package com.tracelink.dnp.sdk.handlers.messages.v2;

import com.tracelink.dnp.api.TLObject;
import com.tracelink.dnp.api.annotation.TLMessageHandler;
import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.api.context.messages.MPFMessageClass;
import com.tracelink.dnp.api.context.metric.MetricClient;
import com.tracelink.dnp.api.context.rx.DnpContextRx;
import com.tracelink.dnp.api.context.translate.TranslateClient;
import com.tracelink.dnp.api.exceptions.MPFBadRequestException;
import com.tracelink.dnp.api.exceptions.MPFInternalServerErrorException;
import com.tracelink.dnp.api.messages.v2.handlers.rx.TLMessageHandlerRxV2;
import com.tracelink.dnp.api.messages.v2.payload.SingleMessage;
import com.tracelink.dnp.pojos.headers.HeaderContextV2;
import com.tracelink.dnp.pojos.headers.internalrequestheaderv2.HeadersInternalRequestHeaderV2;
import com.tracelink.dnp.sdk.appregister.JavaClassScanRecord;
import com.tracelink.dnp.sdk.appregister.MessageScanRecord;
import com.tracelink.dnp.sdk.appregister.ScanRecord;
import com.tracelink.dnp.sdk.context.DnpContextBuilder;
import com.tracelink.dnp.sdk.context.ModuleContext;
import com.tracelink.dnp.sdk.context.js.DnpContextJs;
import com.tracelink.dnp.sdk.graal.GraalContext;
import com.tracelink.dnp.sdk.handlers.messages.MessageHandlerType;
import com.tracelink.dnp.sdk.handlers.messages.TLMessageProcessor;
import com.tracelink.dnp.sdk.logging.LogLicensePlate;
import com.tracelink.dnp.sdk.metrics.DefaultMetricRegistry;
import com.tracelink.dnp.sdk.models.GenericTLObject;
import com.tracelink.dnp.sdk.models.moduledef.MessageHandler;
import com.tracelink.dnp.sdk.mpf.message.DNPMessageHeaderInternal;
import com.tracelink.dnp.sdk.mpf.message.MPFPayloadBase;
import com.tracelink.dnp.sdk.mpf.message.v1.MessageInternal;
import com.tracelink.dnp.sdk.mpf.message.v2.MPFIntermediateMessageV2;
import com.tracelink.dnp.sdk.mpf.message.v2.Message;
import com.tracelink.dnp.sdk.mpf.message.v2.messagewrapper.SingleMessageImpl;
import com.tracelink.dnp.sdk.mpf.message.v2.s3details.MessageHistoryEntry;
import com.tracelink.dnp.sdk.mpf.message.v2.s3details.childlist.MessageChildListEntry;
import com.tracelink.dnp.sdk.mpf.utils.MPFS3Client;
import com.tracelink.dnp.sdk.mpf.utils.MPFS3Helper;
import com.tracelink.dnp.sdk.mpf.utils.MessageUtils;
import com.tracelink.dnp.sdk.pool.GenericReferencedObjectPool;
import com.tracelink.dnp.sdk.utils.CallStackUtils;
import com.tracelink.dnp.sdk.utils.EventUtils;
import com.tracelink.dnp.sdk.utils.JsonSchemaManager;
import com.tracelink.dnp.sdk.utils.PojoSchemaUtils;
import com.tracelink.dnp.sdk.utils.Utils;
import com.tracelink.dnp.utils.functional.Try;
import com.tracelink.dnp.utils.parser.Json;
import com.tracelink.dnp.utils.parser.JsonObject;
import io.micrometer.core.instrument.Timer;
import io.reactivex.Completable;
import io.reactivex.Single;
import io.vertx.reactivex.core.Vertx;
import org.apache.commons.io.FilenameUtils;
import org.apache.commons.lang3.StringUtils;
import org.apache.commons.lang3.tuple.Pair;

import java.io.FileNotFoundException;
import java.lang.annotation.Annotation;
import java.util.Arrays;
import java.util.List;
import java.util.NoSuchElementException;
import java.util.Objects;
import java.util.concurrent.ConcurrentHashMap;
import java.util.function.Function;
import java.util.stream.Collectors;

import static com.tracelink.dnp.api.context.messages.MPFMessageClass.ACTIVITY_RESPONSE;
import static com.tracelink.dnp.sdk.mpf.utils.MessageUtils.createLoggerForHandler;
import static com.tracelink.dnp.utils.DnpUtils.utcNow;
import static com.tracelink.dnp.utils.DnpUtils.uuid;

/**
 * Base class for all V2 message processors
 * Created by itopping 17Dec2021
 */
public abstract class DnpBaseMessageProcessorV2 implements TLMessageProcessor {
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

    DnpBaseMessageProcessorV2(DnpMessageProcessorV2Builder builder) {
        this.vertx = builder.getVertx();
        this.moduleConfig = builder.getConfig();
        this.moduleContext = builder.getModuleContext();
        this.defaultLogger = createStartupLogger(builder.getLicensePlate());
        this.mpfS3Helper = new MPFS3Helper(defaultLogger, moduleContext, vertx);
        this.mpfS3Client = new MPFS3Client(defaultLogger, moduleContext);
        this.messageHandlerRx = builder.getMessageHandlerRx();
        this.messageHandlerType = builder.getMessageHandlerType();
        this.jsMessageHandlerInfo = builder.getJsMessageHandlerInfo();
        this.jsContextPoolSupplier = builder.getJsContextPoolSupplier();
        this.metricsRegistry = DefaultMetricRegistry.instance(moduleContext);
        this.preProcessingTimer = metricsRegistry.timer(this.getClass().getSuperclass(), "preprocess.latency");
        this.postProcessingTimer = metricsRegistry.timer(this.getClass().getSuperclass(), "postprocess.latency");

        setAnnotationInformation(builder.getScanRecord());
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

        return DnpContextBuilder.ofType(type)
                .withConfig(moduleConfig)
                .withHeader(mpfIntermediateMessage.getUpdatedHeader())
                .withLogger(mpfIntermediateMessage.getContextLogger())
                .withModuleContext(moduleContext)
                .withVertx(vertx)
                .withVaultKeyLoader(mpfIntermediateMessage.getContextReqs().getVaultKeyLoader())
                //TODO(TLNK-22453) use MemcachedClientDelegateMap from TLApplicationVerticle to support memcache client
                .withMemcachedClientDelegateMap(new ConcurrentHashMap<>())
                .withMessage(mpfIntermediateMessage.getMessage())
                .withPolicyVerifier(mpfIntermediateMessage.getContextReqs().getPolicyVerifier())
                .withPrefixLookupManager(mpfIntermediateMessage.getContextReqs().getPrefixLookupManager())
                .withJsContextPoolSupplier(mpfIntermediateMessage.getContextReqs().getPoolSupplier())
                .build()
                .doOnSuccess(mpfIntermediateMessage::setContext)
                // Throw an error if context is not built
                .switchIfEmpty(Single.error(new MPFInternalServerErrorException("Cannot build Context")))
                .map(context -> mpfIntermediateMessage);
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

    Single<MPFIntermediateMessageV2> populateLogger(MPFIntermediateMessageV2 imMessage) {
        return Single.just(imMessage.withContextLogger(
                createLoggerForHandler(imMessage.getUpdatedHeader(), this.getClass().getSimpleName(), moduleContext)));
    }

    Single<MPFIntermediateMessageV2> pushMessageToCallStack(MPFIntermediateMessageV2 imMessage) {
        return Single.fromCallable(() -> {
            CallStackUtils.pushMessageToCallStack(moduleContext, imMessage.getContextLogger(), imMessage.getMessage());
            return imMessage;
        });
    }

    Single<MPFIntermediateMessageV2> decodeAndValidatePayload(MPFIntermediateMessageV2 mpfIntermediateMessage) {
        return decodePayload(mpfIntermediateMessage, moduleContext)
                .map(mpfIntermediateMessage::withDecodedPayload)
                .flatMap(message -> JsonSchemaManager.getInstance(moduleContext)
                        .validateJson(vertx, moduleContext.getAppName(), message.getMessage().getPayload(),
                                FilenameUtils.removeExtension(
                                        mpfIntermediateMessage.getMessage().getPayloadSchemaName()), this.defaultLogger)
                        .toSingleDefault(message));
    }

    /**
     * Decodes incoming messages to be processed.
     *
     * @param mpfIntermediateMessage message to process
     * @param moduleContext          module context to use
     * @return single of the decoded tlobject
     */
    Single<TLObject> decodePayload(MPFIntermediateMessageV2 mpfIntermediateMessage, ModuleContext moduleContext) {
        return Single.fromCallable(() -> mpfIntermediateMessage.getMessage().getPayloadSchemaName())
                .map(PojoSchemaUtils::getFullClassName)
                .map(moduleContext.getModuleClassLoader()::loadClass)
                .onErrorResumeNext(err ->
                        Single.error(new MPFInternalServerErrorException("Failed to load payload class", err)))
                .flatMap(payloadClazz -> Json.decodeValue(mpfIntermediateMessage.getMessage().getPayload(),
                        payloadClazz).toSingle())
                .map(TLObject.class::cast)
                .onErrorResumeNext(err ->
                        Single.error(new MPFBadRequestException("Payload schema doesn't match configured schema", err))
                );
    }

    /**
     * Convert the payload of an incoming MPF message to a GenericTLObject.
     * Avoids problems with explicitly casting the payload as a Java object in JS modules.
     *
     * @param mpfIntermediateMessage Incoming intermediate message with payload
     * @return MPFIntermediateMessage with payload in form of GenericTLObject
     */
    protected Single<MPFIntermediateMessageV2> makePayloadForJsHandler(
            MPFIntermediateMessageV2 mpfIntermediateMessage) {
        return JsonSchemaManager.getInstance(moduleContext)
                .validateJson(vertx, moduleContext.getAppName(), mpfIntermediateMessage.getMessage().getPayload(),
                        FilenameUtils.removeExtension(mpfIntermediateMessage.getMessage().getPayloadSchemaName()),
                        this.defaultLogger)
                .toSingleDefault(mpfIntermediateMessage
                        .withDecodedPayload(Json.decodeValue(mpfIntermediateMessage.getMessage().getPayload(),
                                GenericTLObject.class).get()));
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

    protected <T extends TLObject> SingleMessage<T> buildSingleMessage(MPFIntermediateMessageV2 intermediateMessage,
                                                                       T payload) {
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
     * For the current message, it fetches the existing childList and adds more outgoing requests.
     * @return
     */
    public Completable updateChildListInS3(MPFIntermediateMessageV2 currentMessage, List<MPFPayloadBase> childRequests) {
        DNPMessageHeaderInternal dnpMessageHeaderInternal = MessageUtils.createDNPMessageHeader(
                currentMessage.getMessage().getContext().getHeaders());
        return mpfS3Helper.getMPFMessageFromS3(currentMessage.getMessage().getS3MessageFile(), dnpMessageHeaderInternal,
                currentMessage.getMessage().getMessageProcessingStartedTime() ,mpfS3Client)
                .map(responseString -> Json.decodeValue(responseString, Message.class)
                    .map(decodedValue -> {
                        decodedValue.setS3MessageFile(currentMessage.getMessage().getS3MessageFile());
                        return decodedValue;
                    }))
                .flatMap(message ->  updateChildList(message.orElseThrow(ex ->
                        new FileNotFoundException("S3 file not found")), currentMessage, childRequests))
                .flatMap(message -> mpfS3Helper.saveMPFMessageToS3(Json.encode(message).get(), dnpMessageHeaderInternal,
                        message.getMessageProcessingId(), message.getMessageProcessingStartedTime(), mpfS3Client)).ignoreElement();

    }


    public static Single<Message> updateChildList(Message message, MPFIntermediateMessageV2 currentMessage, List<MPFPayloadBase> children) {
        List<MessageChildListEntry> messageHistoryEntries = children.stream().map(childMessage ->
            MessageChildListEntry.convertToChildListEntry((Message)childMessage)).collect(Collectors.toList());
        message.getS3Details().getChildList().addAll(messageHistoryEntries);
        message.getS3Details().withSubscribingAppDetails(currentMessage.getMessage().getS3Details().getSubscribingApps().get(0));
        return Single.just(message);
    }


    public Single<Message> getMessageWithUpdatedHistory(String parentMessageProcessingId,
                                                            long parentMessageProcessingStartedTime, MPFIntermediateMessageV2 mpfIntermediateMessage) {
        DNPMessageHeaderInternal dnpMessageHeaderInternal = MessageUtils.createDNPMessageHeader(
            mpfIntermediateMessage.getMessage().getContext().getHeaders());
        Single<String> parentS3File = mpfS3Helper.getMPFMessageFromS3(parentMessageProcessingId, dnpMessageHeaderInternal,
            parentMessageProcessingStartedTime, mpfS3Client);
            //If activity request sent response, then simply copy over the childList to history as the response is coming from a terminal state
            if (mpfIntermediateMessage.getMessage().getMessageClass().equals(ACTIVITY_RESPONSE)) {
                return parentS3File.map(message -> {
                    Message parentS3 = Json.decodeValue(message, Message.class).orElseThrow(ex ->
                        new FileNotFoundException("S3 file not found"));
                    List<MessageChildListEntry> childList = parentS3.getS3Details().getChildList().stream().filter(child ->
                        mpfIntermediateMessage.getMessage().getMessageProcessingId().equals(child.getMessageProcessingId()))
                        .collect(Collectors.toList());
                    if(childList.isEmpty()) {
                        defaultLogger.warn("No matching child found in child list with messageProcessingId: {}",
                                mpfIntermediateMessage.getMessage().getMessageProcessingId());
                    } else if(childList.size() > 1) {
                        defaultLogger.warn("Duplicate child entries found in child list with messageProcessingId: {}",
                            mpfIntermediateMessage.getMessage().getMessageProcessingId());
                    }
                    List<MessageHistoryEntry> currentHistory = parentS3.getS3Details().getHistory();
                    currentHistory.add(MessageHistoryEntry.convertToHistoryEntry(childList.get(0)));
                    parentS3.getS3Details().withHistory(currentHistory);
                    return parentS3;
                });
            } else {
                Single<String> childS3File = mpfS3Helper.getMPFMessageFromS3(
                    mpfIntermediateMessage.getMessage().getMessageProcessingId(), dnpMessageHeaderInternal,
                    mpfIntermediateMessage.getMessage().getMessageProcessingStartedTime(), mpfS3Client);
                return parentS3File.zipWith(childS3File, (parent, child) -> {
                    Message parentS3 = Json.decodeValue(parent, Message.class).orElseThrow(ex ->
                        new FileNotFoundException("S3 file not found for parent message processing id"));
                    Message childS3 = Json.decodeValue(child, Message.class).orElseThrow(ex ->
                        new FileNotFoundException("S3 file not found for message processing id {}" +
                            mpfIntermediateMessage.getMessage().getMessageProcessingId()));

                    //find the matching child, convert it to a history entry
                    List<MessageChildListEntry> childList = parentS3.getS3Details().getChildList().stream().filter(childListEntry ->
                        mpfIntermediateMessage.getMessage().getMessageProcessingId().equals(childListEntry.getMessageProcessingId()))
                        .collect(Collectors.toList());
                    if(childList.isEmpty()) {
                        defaultLogger.warn("No matching child found in child list with messageProcessingId: {}",
                            mpfIntermediateMessage.getMessage().getMessageProcessingId());
                    } else if(childList.size() > 1) {
                        defaultLogger.warn("Duplicate child entries found in child list with messageProcessingId: {}",
                            mpfIntermediateMessage.getMessage().getMessageProcessingId());
                    }
                    List<MessageHistoryEntry> childHistory = childS3.getS3Details().getHistory();
                    MessageHistoryEntry childHistoryEntry =  MessageHistoryEntry.convertToHistoryEntry(childList.get(0));
                    childHistoryEntry.withChildHistoryList(childHistory);
                    parentS3.getS3Details().getHistory().add(childHistoryEntry);
                    return parentS3;
                });
            }
    }


    private Single<Message> updateHistoryFromActivity(Message message, MPFIntermediateMessageV2 currentMessage) {
        List<MessageChildListEntry> childList = message.getS3Details().getChildList().stream().filter(
            childEntry -> childEntry.getMessageProcessingId().equals(currentMessage.getMessage().getMessageProcessingId())
        ).collect(Collectors.toList());
        if(childList.isEmpty()) {
            defaultLogger.warn("No matching child found with the id {} to update history",
                    currentMessage.getMessage().getMessageProcessingId());
        } else {
            List<MessageHistoryEntry> currentHistory = message.getS3Details().getHistory();
            currentHistory.add(new MessageHistoryEntry().convertToHistoryEntry(childList.get(0)));
            message.getS3Details().withHistory(currentHistory);
        }
        return Single.just(message);
    }
}
