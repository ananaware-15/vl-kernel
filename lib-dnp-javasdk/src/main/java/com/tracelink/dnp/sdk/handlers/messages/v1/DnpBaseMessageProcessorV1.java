package com.tracelink.dnp.sdk.handlers.messages.v1;

import com.tracelink.dnp.api.TLObject;
import com.tracelink.dnp.api.annotation.TLMessageHandler;
import com.tracelink.dnp.api.configuration.AwsClientConfiguration;
import com.tracelink.dnp.api.context.DnpContext;
import com.tracelink.dnp.api.context.TLContext;
import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.api.context.messages.MPFContext;
import com.tracelink.dnp.api.context.messages.MPFMessageClass;
import com.tracelink.dnp.api.context.metric.MetricClient;
import com.tracelink.dnp.api.context.rx.DnpContextRx;
import com.tracelink.dnp.api.context.translate.TranslateClient;
import com.tracelink.dnp.api.exceptions.MPFBadRequestException;
import com.tracelink.dnp.api.exceptions.MPFInternalServerErrorException;
import com.tracelink.dnp.api.handlers.messages.TLActivityMessageHandler;
import com.tracelink.dnp.api.handlers.messages.TLDeciderMessageHandler;
import com.tracelink.dnp.api.handlers.messages.TLNotificationMessageHandler;
import com.tracelink.dnp.api.handlers.messages.rx.TLActivityMessageHandlerRx;
import com.tracelink.dnp.api.handlers.messages.rx.TLDeciderMessageHandlerRx;
import com.tracelink.dnp.api.handlers.messages.rx.TLNotificationMessageHandlerRx;
import com.tracelink.dnp.pojos.headers.internalrequestheaderv2.HeadersInternalRequestHeaderV2;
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
import com.tracelink.dnp.sdk.handlers.messages.v1.nonrx.DnpActivityProcessorNonRxV1;
import com.tracelink.dnp.sdk.handlers.messages.v1.nonrx.DnpDeciderProcessorNonRxV1;
import com.tracelink.dnp.sdk.handlers.messages.v1.nonrx.DnpNotificationProcessorNonRxV1;
import com.tracelink.dnp.sdk.logging.LogLicensePlate;
import com.tracelink.dnp.sdk.metrics.DefaultMetricRegistry;
import com.tracelink.dnp.sdk.models.GenericTLObject;
import com.tracelink.dnp.sdk.models.moduledef.MessageHandler;
import com.tracelink.dnp.sdk.mpf.message.DNPMessageHeaderInternal;
import com.tracelink.dnp.sdk.mpf.message.MPFPayloadBase;
import com.tracelink.dnp.sdk.mpf.message.v1.MPFContextJs;
import com.tracelink.dnp.sdk.mpf.message.v1.MPFHeaderInternal;
import com.tracelink.dnp.sdk.mpf.message.v1.MPFIntermediateMessageV1;
import com.tracelink.dnp.sdk.mpf.message.v2.Message;
import com.tracelink.dnp.sdk.mpf.utils.MessageUtils;
import com.tracelink.dnp.sdk.pool.GenericReferencedObjectPool;
import com.tracelink.dnp.sdk.utils.CallStackUtils;
import com.tracelink.dnp.sdk.utils.JsonSchemaManager;
import com.tracelink.dnp.sdk.utils.Utils;
import com.tracelink.dnp.utils.functional.Try;
import com.tracelink.dnp.utils.parser.JsonObject;
import com.tracelink.wvcache.WVCacheConfigurationSettings;
import com.tracelink.wvcache.wvcache.MemcachedClientDelegate;
import io.micrometer.core.instrument.Timer;
import io.reactivex.Completable;
import io.reactivex.Single;
import io.vertx.reactivex.core.Vertx;
import org.apache.commons.io.FilenameUtils;
import org.apache.commons.lang3.StringUtils;
import org.apache.commons.lang3.tuple.Pair;
import org.apache.commons.lang3.tuple.Triple;

import java.lang.annotation.Annotation;
import java.util.Arrays;
import java.util.List;
import java.util.Map;
import java.util.NoSuchElementException;
import java.util.Objects;
import java.util.function.Function;

import static com.tracelink.dnp.sdk.mpf.utils.MessageUtils.createLoggerForHandler;
import static com.tracelink.dnp.sdk.utils.GlobalConstants.PAYLOAD_KEY;


public abstract class DnpBaseMessageProcessorV1<T> extends DnpBaseProcessor implements TLMessageProcessor {
    protected String messageService;
    protected String messageType;
    protected boolean disableTranslation = false;

    protected final Vertx vertx;
    protected final JsonObject moduleConfig;
    protected final ModuleContext moduleContext;
    protected final TLDeciderMessageHandler deciderMessageHandler;
    protected final TLDeciderMessageHandlerRx deciderMessageHandlerRx;
    protected final TLActivityMessageHandler activityMessageHandler;
    protected final TLActivityMessageHandlerRx activityMessageHandlerRx;
    protected final TLNotificationMessageHandler notificationMessageHandler;
    protected final TLNotificationMessageHandlerRx notificationMessageHandlerRx;
    protected final Map<WVCacheConfigurationSettings, MemcachedClientDelegate> memcachedClientDelegateMap;
    protected final MessageHandlerType messageHandlerType;
    protected final MessageHandler jsMessageHandlerInfo;
    protected final Function<String, GenericReferencedObjectPool<GraalContext>> jsContextPoolSupplier;
    private TLMessageHandler tlMessageHandler;

    protected final Timer preProcessingTimer;
    protected final Timer postProcessingTimer;
    protected final Timer buildContext;

    protected final MetricClient metricsRegistry;
    private static final String MESSAGE_HANDLER_TIMER_METRIC_NAME = "message.handler.execution.time";
    private static final String MESSAGE_CLASS_TIMER_TAG_KEY = "message.class";
    private static final String MESSAGE_CLASS_TIMER_MISSING_TAG_VALUE = "-";
    private static final String MESSAGE_HANDLER_TYPE_TIMER_TAG_KEY = "message.handler.type";
    private static final String MESSAGE_HANDLER_CODE_TYPE_TIMER_TAG_KEY = "message.handler.code.type";
    protected static final String MESSAGE_HANDLER_CODE_TYPE_JS_TIMER_TAG_VALUE = "js";
    protected static final String MESSAGE_HANDLER_CODE_TYPE_RX_TIMER_TAG_VALUE = "rx";
    protected static final String MESSAGE_HANDLER_CODE_TYPE_NON_RX_TIMER_TAG_VALUE = "non.rx";
    protected static final Class<TLMessageProcessor> MESSAGE_HANDLER_TIMER_METRIC_CLASS = TLMessageProcessor.class;

    DnpBaseMessageProcessorV1(DnpMessageProcessorV1Builder builder) {
        this.vertx = builder.getVertx();
        this.moduleConfig = builder.getConfig();
        this.moduleContext = builder.getModuleContext();
        this.defaultLogger = createStartupLogger(builder.getLicensePlate());
        this.deciderMessageHandler = builder.getDeciderMessageHandler();
        this.activityMessageHandler = builder.getActivityMessageHandler();
        this.notificationMessageHandler = builder.getNotificationMessageHandler();
        this.activityMessageHandlerRx = builder.getActivityMessageHandlerRx();
        this.deciderMessageHandlerRx = builder.getDeciderMessageHandlerRx();
        this.notificationMessageHandlerRx = builder.getNotificationMessageHandlerRx();
        this.memcachedClientDelegateMap = builder.getMemcachedClientDelegateMap();
        this.messageHandlerType = builder.getMessageHandlerType();
        this.jsMessageHandlerInfo = builder.getJsMessageHandlerInfo();
        this.jsContextPoolSupplier = builder.getJsContextPoolSupplier();
        this.metricsRegistry = DefaultMetricRegistry.instance(moduleContext);
        this.preProcessingTimer = metricsRegistry.timer(this.getClass().getSuperclass(), "preprocess.latency");
        this.postProcessingTimer = metricsRegistry.timer(this.getClass().getSuperclass(), "postprocess.latency");
        this.buildContext = metricsRegistry.timer(DnpBaseMessageProcessorV1.class, "build.context.latency");
        this.businessContextCfg = parseBusinessContextConfiguration(moduleConfig);

        setAnnotationInformation(builder.getScanRecord());
    }

    protected void logMessage(ContextLogger logger, String messageType, TLObject payload) {
        setBusinessContextLog(logger, messageType, payload);
        boolean isBlocking = (this instanceof DnpActivityProcessorNonRxV1)
                    || (this instanceof DnpDeciderProcessorNonRxV1)
                    || (this instanceof DnpNotificationProcessorNonRxV1);
        logger.info("handleMessage enter [{}] blocking?={}", messageType, isBlocking);
    }

    protected abstract Single<T> handleMessage(MPFIntermediateMessageV1 intermediateMessage);

    protected Single<T> handleMessageBase(MPFIntermediateMessageV1 intermediateMessage) {
        return Single.just(intermediateMessage)
                    .doOnSuccess(in -> {
                        ContextLogger logger = intermediateMessage.getContext().log();
                        String messageType = intermediateMessage.getMpfContext().inputMessageType();
                        TLObject payload = intermediateMessage.getPayload();
                        logMessage(logger, messageType, payload);
                    })
                    .flatMap(in -> {
                        long startTime = System.currentTimeMillis();
                        return handleMessage(intermediateMessage)
                                    .doOnSuccess(ign -> {
                                        ContextLogger logger = intermediateMessage.getContext().log();
                                        String messageType = intermediateMessage.getMpfContext().inputMessageType();
                                        logMessageResponse(logger, messageType, startTime);
                                    })
                                    .doOnError(ex -> {
                                        ContextLogger logger = intermediateMessage.getContext().log();
                                        String messageType = intermediateMessage.getMpfContext().inputMessageType();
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
        logger.error("handleEvent exit [" + messageType + "] error, took " + diff + " ms", ex);
        logger.clearBusinessContext();
    }

    protected final void initMessageServiceAndType() {
        getAnnotationInformation()
                .onSuccess(annotations -> {
                    this.messageService = annotations.messageService();
                    this.messageType = annotations.messageType();
                    this.disableTranslation = annotations.disableTranslation();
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
     * @param type Type of message processor. Values are NON_RX, RX, and JS
     * @param mpfIntermediateMessage the mpfIntermediateMessage
     * @return Built DNPContext stored in a Maybe
     */
    protected Single<MPFIntermediateMessageV1> buildTlContext(DnpContextBuilder.BuilderType type,
                                                              MPFIntermediateMessageV1 mpfIntermediateMessage) {
        HeadersInternalRequestHeaderV2 headers = mpfIntermediateMessage.getHeader();
        ContextLogger logger = mpfIntermediateMessage.getContextLogger();
        if (null != headers) {
            logger.debug("Message Service and Type: " + headers.getEventName());
        }

        var isHandlerDisableLinking = getAnnotationInformation().map(TLMessageHandler::disableLinking).orElse(false);
        return Single.just(Timer.start())
                .flatMap(sample -> DnpContextBuilder.ofType(type)
                        .withConfig(moduleConfig)
                        .withHeader(headers)
                        .withLogger(logger)
                        .withModuleContext(moduleContext)
                        .withVertx(vertx)
                        .withVaultKeyLoader(mpfIntermediateMessage.getContextReqs().getVaultKeyLoader())
                        .withMemcachedClientDelegateMap(memcachedClientDelegateMap)
                        .withMpfContext(mpfIntermediateMessage.getMpfContext())
                        .withPolicyVerifier(mpfIntermediateMessage.getContextReqs().getPolicyVerifier())
                        .withPrefixLookupManager(mpfIntermediateMessage.getContextReqs().getPrefixLookupManager())
                        .withJsContextPoolSupplier(mpfIntermediateMessage.getContextReqs().getPoolSupplier())
                        .withHandlerDisableLinking(isHandlerDisableLinking)
                        .build()
                        .doOnSuccess(mpfIntermediateMessage::setContext)
                        // Throw an error if context is not built
                        .switchIfEmpty(Single.error(new MPFInternalServerErrorException("Cannot build Context")))
                        .map(context -> mpfIntermediateMessage)
                        .doOnEvent((im, ex) -> sample.stop(buildContext)));
    }

    protected static Single<Triple<DnpContextJs, MPFContextJs, TLObject>> getHandlerArguments(
            MPFIntermediateMessageV1 mpfIntermediateMessage) {
        MPFContext mpfContext = mpfIntermediateMessage.getMpfContext();
        return Single.just(mpfIntermediateMessage.getContext())
                .map(DnpContextJs.class::cast)
                .onErrorResumeNext(ex ->
                        Single.error(new MPFInternalServerErrorException("Fail to get DnpContextJs", ex)))
                .map(dnpContextJs -> Triple.of(dnpContextJs,
                        new MPFContextJs(mpfContext, dnpContextJs.getJsWrapper()),
                        mpfIntermediateMessage.getPayload()));
    }


    protected static Single<Triple<DnpContext, MPFContext, TLObject>> getHandlerArgumentsNonRx(
            MPFIntermediateMessageV1 mpfIntermediateMessage) {
        MPFContext mpfContext = mpfIntermediateMessage.getMpfContext();
        return Single.just(mpfIntermediateMessage.getContext())
                .map(DnpContext.class::cast)
                .onErrorResumeNext(ex ->
                        Single.error(new MPFInternalServerErrorException("Fail to get DnpContext", ex)))
                .map(dnpContext -> Triple.of(dnpContext,
                        mpfContext,
                        mpfIntermediateMessage.getPayload()));
    }


    protected static Single<Triple<DnpContextRx, MPFContext, TLObject>> getHandlerArgumentsRx(
            MPFIntermediateMessageV1 mpfIntermediateMessage) {
        MPFContext mpfContext = mpfIntermediateMessage.getMpfContext();
        return Single.just(mpfIntermediateMessage.getContext())
                .map(DnpContextRx.class::cast)
                .onErrorResumeNext(ex ->
                        Single.error(new MPFInternalServerErrorException("Fail to get DnpContextRx", ex)))
                .map(dnpContextRx -> Triple.of(dnpContextRx,
                        mpfContext,
                        mpfIntermediateMessage.getPayload()));
    }

    /**
     * Convert the payload of an incoming MPF message to a GenericTLObject.
     * Avoids problems with explicitly casting the payload as a Java object in JS modules.
     *
     * @param mpfIntermediateMessage Incoming intermediate message with payload
     * @return MPFIntermediateMessage with payload in form of GenericTLObject
     */
    protected Single<MPFIntermediateMessageV1> makePayloadForJsHandler(
            MPFIntermediateMessageV1 mpfIntermediateMessage) {
        GenericTLObject payloadObject = new GenericTLObject()
                .with(PAYLOAD_KEY, mpfIntermediateMessage.getMessageInternal().getPayload());
        String topicName = FilenameUtils.removeExtension(mpfIntermediateMessage
                .getMessageInternal()
                .getMpfHeaderInternal()
                .getPayloadSchemaName());
        String appName = moduleContext.getAppName();
        mpfIntermediateMessage.setPayload(payloadObject);
        return JsonSchemaManager.getInstance(moduleContext)
                .validateJson(vertx, appName, mpfIntermediateMessage.getMessageInternal().getPayload(),
                topicName, mpfIntermediateMessage.getContextLogger())
                .toSingleDefault(mpfIntermediateMessage);
    }

    protected Single<MPFIntermediateMessageV1> populateHeader(MPFIntermediateMessageV1 imMessage) {
        imMessage.setHeader(
                MessageUtils.getHeadersFromMessage(imMessage.getMessageInternal().getDnpMessageHeaderInternal(),
                        messageType, moduleContext, messageService));
        return Single.just(imMessage);
    }

    protected Single<MPFIntermediateMessageV1> populateLogger(MPFIntermediateMessageV1 imMessage) {
        imMessage.setContextLogger(
                createLoggerForHandler(imMessage.getHeader(), this.getClass().getCanonicalName(), moduleContext));
        return Single.just(imMessage);
    }

    protected Single<MPFIntermediateMessageV1> pushMessageToCallStack(MPFIntermediateMessageV1 imMessage) {
        return Single.just(imMessage.getContextLogger())
                .onErrorResumeNext(ex ->
                        Single.error(new MPFInternalServerErrorException("Failed to get DnpContextRx", ex)))
                .map(logger -> {
                    String messageService =
                            getAnnotationInformation().map(TLMessageHandler::messageService).orElse(StringUtils.EMPTY);

                    MPFHeaderInternal headerInternal = new MPFHeaderInternal();
                    headerInternal.setInputMessageType(
                            imMessage.getMessageInternal().getMpfHeaderInternal().getInputMessageType());
                    headerInternal.setDestinationMessageService(messageService);

                    CallStackUtils.pushMessageToCallStack(moduleContext, logger,
                            imMessage.getMessageInternal(), headerInternal);
                    return imMessage;
                });
    }

    protected Single<MPFIntermediateMessageV1> appendChildLicensePlate(
            MPFIntermediateMessageV1 mpfIntermediateMessage) {
        return Single.<MPFIntermediateMessageV1>fromCallable(() -> {
            DNPMessageHeaderInternal internalHeader = mpfIntermediateMessage
                    .getMessageInternal()
                    .getDnpMessageHeaderInternal();
            LogLicensePlate logLicensePlate = new LogLicensePlate(internalHeader.getLicensePlate());
            internalHeader.setLicensePlate(logLicensePlate.generateChildLicensePlate());
            return mpfIntermediateMessage;
        });
    }

    protected Timer createMessageHandlerTimer(MPFIntermediateMessageV1 mpfIntermediateMessage,
                                              String messageHandlerType,
                                              String messageHandlerCodeType) {
        MPFMessageClass messageClass =
                mpfIntermediateMessage.getMessageInternal().getMpfHeaderInternal().getMessageClass();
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
     * Method to get annotations for reactive or nonreactive activity handlers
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
     * @param mpfIntermediateMessage MPF intermediat message containing headers and contextt
     * @return mpfIntermediateMessage
     */
    protected Single<MPFIntermediateMessageV1> updateDnpMessageHeaderInternalFromContext(MPFIntermediateMessageV1
                                                                                              mpfIntermediateMessage) {
        var context = mpfIntermediateMessage.getContext();
        var coreHeaders = (CoreHeadersImpl) context.headers().event();
        var dnpMessageHeaderInternal = mpfIntermediateMessage.getMessageInternal().getDnpMessageHeaderInternal();

        if (!StringUtils.equals(dnpMessageHeaderInternal.getContextualOwner(), coreHeaders.contextualOwner())) {
            dnpMessageHeaderInternal.setContextualOwner(coreHeaders.contextualOwner());
        }
        if (!StringUtils.equals(dnpMessageHeaderInternal.getOwnerId(), coreHeaders.ownerId())) {
            dnpMessageHeaderInternal.setOwnerId(context.headers().event().ownerId());
        }
        if (!StringUtils.equals(dnpMessageHeaderInternal.getProcessNetworkId(), coreHeaders.processNetworkId())) {
            dnpMessageHeaderInternal.setProcessNetworkId(context.headers().event().processNetworkId());
        }
        if (!StringUtils.equals(dnpMessageHeaderInternal.getAuthzToken(),coreHeaders.getAuthZToken())) {
            dnpMessageHeaderInternal.setAuthzToken(coreHeaders.getAuthZToken());
        }
        return Single.just(mpfIntermediateMessage);
    }

    protected Single<TranslateClient> getTranslateClient(MPFIntermediateMessageV1 mpfIntermediateMessage) {
        TLContext context = mpfIntermediateMessage.getContext();

        if (context instanceof DnpContextRx) {
            return getHandlerArgumentsRx(mpfIntermediateMessage)
                    .map(handleArgs -> handleArgs.getLeft().translate());

        } else if (context instanceof DnpContext) {
            return getHandlerArgumentsNonRx(mpfIntermediateMessage)
                    .map(handleArgs -> handleArgs.getLeft().translate());
        }
        return getHandlerArguments(mpfIntermediateMessage)
                .map(handleArgs -> handleArgs.getLeft().translate());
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

    /**
     * Validates an incoming message is not a V1 message.
     * Throws a graceful error that explains the problem if it is V1.
     *
     * @param message generic incoming MPF payload
     * @return Incoming payload
     */
    public Completable validateIntermediateMessage(MPFPayloadBase message) {
        return message instanceof Message
                ? Completable.error(new MPFBadRequestException("V1 Message handler invoked with a non-V1 message."
                + " Message handler FQN is " + getFQN()
                + ", incoming message type is " + ((Message) message).getMessageType()))
                : Completable.complete();
    }

    @Override
    public Completable preCommitHook(AwsClientConfiguration awsClientConfiguration,
                                     ContextLogger contextLogger,
                                     List<Pair<String, String>> messageProcessingIdTypePairs) {
        return Completable.complete();
    }
}
