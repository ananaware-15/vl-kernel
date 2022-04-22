package com.tracelink.dnp.sdk.handlers.messages.common;

import com.google.common.collect.Lists;
import com.jayway.jsonpath.Configuration;
import com.jayway.jsonpath.DocumentContext;
import com.jayway.jsonpath.JsonPath;
import com.jayway.jsonpath.ParseContext;
import com.jayway.jsonpath.spi.json.JacksonJsonProvider;
import com.jayway.jsonpath.spi.mapper.JacksonMappingProvider;
import com.tracelink.dnp.api.TLObject;
import com.tracelink.dnp.api.annotation.TLMessageHandler;
import com.tracelink.dnp.api.configuration.BusinessContextConfiguration;
import com.tracelink.dnp.api.context.DnpContext;
import com.tracelink.dnp.api.context.TLContext;
import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.api.context.messages.MPFContext;
import com.tracelink.dnp.api.context.messages.MPFMessageClass;
import com.tracelink.dnp.api.context.metric.MetricClient;
import com.tracelink.dnp.api.context.rx.DnpContextRx;
import com.tracelink.dnp.api.context.translate.TranslateClient;
import com.tracelink.dnp.api.exceptions.MPFInternalServerErrorException;
import com.tracelink.dnp.api.handlers.messages.TLActivityMessageHandler;
import com.tracelink.dnp.api.handlers.messages.TLDeciderMessageHandler;
import com.tracelink.dnp.api.handlers.messages.TLNotificationMessageHandler;
import com.tracelink.dnp.api.handlers.messages.rx.TLActivityMessageHandlerRx;
import com.tracelink.dnp.api.handlers.messages.rx.TLDeciderMessageHandlerRx;
import com.tracelink.dnp.api.handlers.messages.rx.TLNotificationMessageHandlerRx;
import com.tracelink.dnp.api.messages.TLNotificationMessageReturnSuccess;
import com.tracelink.dnp.sdk.appregister.JavaClassScanRecord;
import com.tracelink.dnp.sdk.appregister.MessageScanRecord;
import com.tracelink.dnp.sdk.appregister.ScanRecord;
import com.tracelink.dnp.sdk.context.DnpContextBuilder;
import com.tracelink.dnp.sdk.context.ModuleContext;
import com.tracelink.dnp.sdk.context.js.DnpContextJs;
import com.tracelink.dnp.sdk.graal.GraalContext;
import com.tracelink.dnp.sdk.handlers.messages.DnpActivityProcessor;
import com.tracelink.dnp.sdk.handlers.messages.DnpDeciderProcessor;
import com.tracelink.dnp.sdk.handlers.messages.DnpNotificationProcessor;
import com.tracelink.dnp.sdk.handlers.messages.TLMessageProcessor;
import com.tracelink.dnp.sdk.logging.ContextKeys;
import com.tracelink.dnp.sdk.logging.LogLicensePlate;
import com.tracelink.dnp.sdk.metrics.DefaultMetricRegistry;
import com.tracelink.dnp.sdk.models.GenericTLObject;
import com.tracelink.dnp.sdk.models.moduledef.MessageHandler;
import com.tracelink.dnp.sdk.mpf.message.DNPMessageHeaderInternal;
import com.tracelink.dnp.sdk.mpf.message.MPFContextJs;
import com.tracelink.dnp.sdk.mpf.message.MPFHeaderInternal;
import com.tracelink.dnp.sdk.mpf.message.MPFIntermidateMessage;
import com.tracelink.dnp.sdk.mpf.utils.MessageUtils;
import com.tracelink.dnp.sdk.pool.GenericReferencedObjectPool;
import com.tracelink.dnp.sdk.utils.CallStackUtils;
import com.tracelink.dnp.sdk.utils.JsonSchemaManager;
import com.tracelink.dnp.sdk.utils.Utils;
import com.tracelink.dnp.utils.functional.Try;
import com.tracelink.dnp.utils.parser.JsonObject;
import com.tracelink.wvcache.WVCacheConfigurationSettings;
import com.tracelink.wvcache.wvcache.MemcachedClientDelegate;
import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.Timer;
import io.reactivex.Single;
import io.vertx.core.json.Json;
import io.vertx.reactivex.core.Vertx;
import org.apache.commons.collections4.CollectionUtils;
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
import java.util.concurrent.ConcurrentHashMap;
import java.util.function.Function;
import java.util.stream.Collectors;

import static com.oracle.truffle.js.builtins.RegExpBuiltins.RegExpBuiltin.input;
import static com.tracelink.dnp.sdk.mpf.utils.MessageUtils.createLoggerForHandler;
import static com.tracelink.dnp.sdk.utils.GlobalConstants.PAYLOAD_KEY;
import static com.tracelink.dnp.sdk.utils.PojoSchemaUtils.pascalCase;


public abstract class DnpBaseMessageProcessor<T> implements TLMessageProcessor {

    protected static final ParseContext PARSE_CONTEXT;

    static {
        Configuration jpConfig = Configuration.builder()
                    .jsonProvider(new JacksonJsonProvider())
                    .mappingProvider(new JacksonMappingProvider())
                    .build();

        PARSE_CONTEXT = JsonPath.using(jpConfig);
    }

    protected String messageService;
    protected String messageType;
    protected boolean disableTranslation = false;
    protected ContextLogger defaultLogger;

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
    protected BusinessContextConfiguration businessContextCfg;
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

    DnpBaseMessageProcessor(DnpMessageProcessorBuilder builder) {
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
        this.buildContext = metricsRegistry.timer(DnpBaseMessageProcessor.class, "build.context.latency");
        this.businessContextCfg = parseBusinessContextConfiguration(moduleConfig);

        setAnnotationInformation(builder.getScanRecord());
    }

    private BusinessContextConfiguration parseBusinessContextConfiguration(JsonObject config) {
        String path = "logging." + ContextKeys.BUSINESS_CONTEXT;
        return Try.of(() -> config.at(path, BusinessContextConfiguration.class))
                    .filter(Objects::nonNull)
                    .getOrElseGet(ex -> {
                        if (!(ex instanceof NoSuchElementException)) {
                            defaultLogger.error("Failed to parse logging.businessContext config", ex);
                        }
                        return new BusinessContextConfiguration();
                    });
    }

    protected void logMessage(ContextLogger logger, String messageType, TLObject payload) {
        setBusinessContextLog(logger, messageType, payload);
        boolean isBlocking = (this instanceof DnpActivityProcessor)
                    || (this instanceof DnpDeciderProcessor)
                    || (this instanceof DnpNotificationProcessor);
        logger.info("handleMessage enter [{}] blocking?={}", messageType, isBlocking);
    }

    protected abstract Single<T> handleMessage(MPFIntermidateMessage intermidateMessage);

    protected  Single<T> handleMessageBase(MPFIntermidateMessage intermidateMessage) {
        return Single.just(input)
                    .doOnSuccess(in -> {
                        ContextLogger logger = intermidateMessage.getContext().log();
                        String messageType = intermidateMessage.getMpfContext().inputMessageType();
                        TLObject payload = intermidateMessage.getPayload();
                        logMessage(logger, messageType, payload);
                    })
                    .flatMap(in -> {
                        long startTime = System.currentTimeMillis();
                        return handleMessage(intermidateMessage)
                                    .doOnSuccess(ign -> {
                                        ContextLogger logger = intermidateMessage.getContext().log();
                                        String messageType = intermidateMessage.getMpfContext().inputMessageType();
                                        logMessageResponse(logger, messageType, startTime);
                                    })
                                    .doOnError(ex -> {
                                        ContextLogger logger = intermidateMessage.getContext().log();
                                        String messageType = intermidateMessage.getMpfContext().inputMessageType();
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

    private void setBusinessContextLog(ContextLogger logger,  String topic, Object payload) {
        List<BusinessContextConfiguration.Rule> rules = getLogConfig(topic);
        if (!rules.isEmpty()) {
            DocumentContext context = PARSE_CONTEXT.parse(Json.encode(payload));
            Map<String, String> businessContext =
                        rules.stream()
                                    .filter(rule -> StringUtils.isNoneEmpty(rule.getName(), rule.getExpression()))
                                    .map(rule -> Pair.of(rule.getName(),
                                                Try.of(() ->
                                                            context.read(rule.getExpression()))
                                                            .getOrElseGet(ex -> null)
                                                )
                                    )
                                    .filter(pair -> Objects.nonNull(pair.getRight()))
                                    .collect(Collectors.toMap(pair -> pair.getLeft(),
                                        pair -> pair.getRight().toString())
                                    );
            logger.addBusinessContext(businessContext);
        }
    }

    /**
     * Get the rules against .
     */
    private List<BusinessContextConfiguration.Rule> getLogConfig(String topicName) {
        List<BusinessContextConfiguration.Rule> rulesForTopicName = businessContextCfg.getOrDefault(topicName,
                    Lists.newArrayList());
        if (CollectionUtils.isNotEmpty(rulesForTopicName)) {
            return rulesForTopicName;
        }

        String nonVersionTopicName = topicName.replaceAll("^(.*)(:v\\d)$", "$1");
        if (topicName.equals(nonVersionTopicName)) {
            return rulesForTopicName;
        }

        List<BusinessContextConfiguration.Rule> rulesForNonVersionTopicName = businessContextCfg
                    .getOrDefault(nonVersionTopicName, Lists.newArrayList());
        return rulesForNonVersionTopicName;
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
     * @param intermidateMessage the intermidateMessage
     * @return Built DNPContext stored in a Maybe
     */
    protected Single<MPFIntermidateMessage> buildTlContext(DnpContextBuilder.BuilderType type,
                                                           MPFIntermidateMessage intermidateMessage) {
        var headers = intermidateMessage.getHeader();
        ContextLogger logger = intermidateMessage.getContextLogger();
        if (null != headers) {
            logger.debug("Message Service and Type: " + headers.getEventName());
        }

        return Single.just(Timer.start())
                .flatMap(sample -> DnpContextBuilder.ofType(type)
                        .withConfig(moduleConfig)
                        .withHeader(headers)
                        .withLogger(logger)
                        .withModuleContext(moduleContext)
                        .withVertx(vertx)
                        .withVaultKeyLoader(intermidateMessage.getContextReqs().getVaultKeyLoader())
                        .withMemcachedClientDelegateMap(memcachedClientDelegateMap)
                        .withMpfContext(intermidateMessage.getMpfContext())
                        .withPolicyVerifier(intermidateMessage.getContextReqs().getPolicyVerifier())
                        .withPrefixLookupManager(intermidateMessage.getContextReqs().getPrefixLookupManager())
                        .withJsContextPoolSupplier(intermidateMessage.getContextReqs().getPoolSupplier())
                        .build()
                        .doOnSuccess(intermidateMessage::setContext)
                        // Throw an error if context is not built
                        .switchIfEmpty(Single.error(new MPFInternalServerErrorException("Cannot build Context")))
                        .map(context -> intermidateMessage)
                        .doOnEvent((im, ex) -> sample.stop(buildContext)));
    }

    protected static Single<Triple<DnpContextJs, MPFContextJs, TLObject>> getHandlerArguments(
            MPFIntermidateMessage mpfIntermidateMessage) {
        MPFContext mpfContext = mpfIntermidateMessage.getMpfContext();
        return Single.just(mpfIntermidateMessage.getContext())
                .map(DnpContextJs.class::cast)
                .onErrorResumeNext(ex ->
                        Single.error(new MPFInternalServerErrorException("Fail to get DnpContextJs", ex)))
                .map(dnpContextJs -> Triple.of(dnpContextJs,
                        new MPFContextJs(mpfContext, dnpContextJs.getJsWrapper()),
                        mpfIntermidateMessage.getPayload()));
    }


    protected static Single<Triple<DnpContext, MPFContext, TLObject>> getHandlerArgumentsNonRx(
            MPFIntermidateMessage mpfIntermidateMessage) {
        MPFContext mpfContext = mpfIntermidateMessage.getMpfContext();
        return Single.just(mpfIntermidateMessage.getContext())
                .map(DnpContext.class::cast)
                .onErrorResumeNext(ex ->
                        Single.error(new MPFInternalServerErrorException("Fail to get DnpContext", ex)))
                .map(dnpContext -> Triple.of(dnpContext,
                        mpfContext,
                        mpfIntermidateMessage.getPayload()));
    }


    protected static Single<Triple<DnpContextRx, MPFContext, TLObject>> getHandlerArgumentsRx(
            MPFIntermidateMessage mpfIntermidateMessage) {
        MPFContext mpfContext = mpfIntermidateMessage.getMpfContext();
        return Single.just(mpfIntermidateMessage.getContext())
                .map(DnpContextRx.class::cast)
                .onErrorResumeNext(ex ->
                        Single.error(new MPFInternalServerErrorException("Fail to get DnpContextRx", ex)))
                .map(dnpContextRx -> Triple.of(dnpContextRx,
                        mpfContext,
                        mpfIntermidateMessage.getPayload()));
    }

    /**
     * Convert the payload of an incoming MPF message to a GenericTLObject.
     * Avoids problems with explicitly casting the payload as a Java object in JS modules.
     *
     * @param mpfIntermidateMessage Incoming intermediate message with payload
     * @return MPFIntermidateMessage with payload in form of GenericTLObject
     */
    protected Single<MPFIntermidateMessage> makePayloadForJsHandler(MPFIntermidateMessage mpfIntermidateMessage) {
        GenericTLObject payloadObject = new GenericTLObject()
                .with(PAYLOAD_KEY, mpfIntermidateMessage.getMessageInternal().getPayload());
        String topicName = FilenameUtils.removeExtension(mpfIntermidateMessage
                .getMessageInternal()
                .getMpfHeaderInternal()
                .getPayloadSchemaName());
        String appName = moduleContext.getAppName();
        mpfIntermidateMessage.setPayload(payloadObject);
        return JsonSchemaManager.getInstance(moduleContext)
                .validateJson(vertx, appName, mpfIntermidateMessage.getMessageInternal().getPayload(),
                topicName, this.defaultLogger).toSingleDefault(mpfIntermidateMessage);
    }

    protected Single<MPFIntermidateMessage> populateHeader(MPFIntermidateMessage imMessage) {
        imMessage.setHeader(
                MessageUtils.getHeadersFromMessage(imMessage.getMessageInternal(), moduleContext, this.getName()));
        return Single.just(imMessage);
    }

    protected Single<MPFIntermidateMessage> populateLogger(MPFIntermidateMessage imMessage) {
        imMessage.setContextLogger(
                createLoggerForHandler(imMessage.getHeader(), this.getClass().getSimpleName(), moduleContext));
        return Single.just(imMessage);
    }

    protected Single<MPFIntermidateMessage> pushMessageToCallStack(MPFIntermidateMessage imMessage) {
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

    protected Single<MPFIntermidateMessage> appendChildLicensePlate(MPFIntermidateMessage mpfIntermidateMessage) {
        return Single.fromCallable(() -> {
            DNPMessageHeaderInternal internalHeader = mpfIntermidateMessage
                    .getMessageInternal()
                    .getDnpMessageHeaderInternal();
            LogLicensePlate logLicensePlate = new LogLicensePlate(internalHeader.getLicensePlate());
            internalHeader.setLicensePlate(logLicensePlate.generateChildLicensePlate());
            return mpfIntermidateMessage;
        });
    }

    protected Timer createMessageHandlerTimer(MPFIntermidateMessage mpfIntermidateMessage,
                                              String messageHandlerType,
                                              String messageHandlerCodeType) {
        MPFMessageClass messageClass =
                mpfIntermidateMessage.getMessageInternal().getMpfHeaderInternal().getMessageClass();
        return metricsRegistry.timer(MESSAGE_HANDLER_TIMER_METRIC_CLASS, MESSAGE_HANDLER_TIMER_METRIC_NAME,
                Arrays.asList(Pair.of(MESSAGE_CLASS_TIMER_TAG_KEY,
                                messageClass != null ? messageClass.name() : MESSAGE_CLASS_TIMER_MISSING_TAG_VALUE),
                        Pair.of(MESSAGE_HANDLER_TYPE_TIMER_TAG_KEY, messageHandlerType),
                        Pair.of(MESSAGE_HANDLER_CODE_TYPE_TIMER_TAG_KEY, messageHandlerCodeType)));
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

    protected Single<TranslateClient> getTranslateClient(MPFIntermidateMessage mpfIntermidateMessage) {
        TLContext context = mpfIntermidateMessage.getContext();

        if (context instanceof DnpContextRx) {
            return getHandlerArgumentsRx(mpfIntermidateMessage)
                    .map(handleArgs -> handleArgs.getLeft().translate());

        } else if (context instanceof DnpContext) {
            return getHandlerArgumentsNonRx(mpfIntermidateMessage)
                    .map(handleArgs -> handleArgs.getLeft().translate());
        }
        return getHandlerArguments(mpfIntermidateMessage)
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
}
