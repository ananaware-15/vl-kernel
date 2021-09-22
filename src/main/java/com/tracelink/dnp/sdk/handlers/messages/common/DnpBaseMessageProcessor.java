package com.tracelink.dnp.sdk.handlers.messages.common;

import com.tracelink.dnp.api.TLObject;
import com.tracelink.dnp.api.annotation.TLMessageHandler;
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
import com.tracelink.dnp.sdk.context.ModuleContext;
import com.tracelink.dnp.sdk.context.js.DnpContextJs;
import com.tracelink.dnp.sdk.graal.GraalContext;
import com.tracelink.dnp.sdk.handlers.messages.TLMessageProcessor;
import com.tracelink.dnp.sdk.logging.LogLicensePlate;
import com.tracelink.dnp.sdk.metrics.DefaultMetricRegistry;
import com.tracelink.dnp.sdk.models.GenericTLObject;
import com.tracelink.dnp.sdk.models.js.MessageHandler;
import com.tracelink.dnp.sdk.mpf.message.DNPMessageHeaderInternal;
import com.tracelink.dnp.sdk.mpf.message.MPFContextJs;
import com.tracelink.dnp.sdk.mpf.message.MPFContextImpl;
import com.tracelink.dnp.sdk.mpf.message.MPFHeaderInternal;
import com.tracelink.dnp.sdk.mpf.message.MPFIntermidateMessage;
import com.tracelink.dnp.sdk.pool.GenericReferencedObjectPool;
import com.tracelink.dnp.sdk.utils.CallStackUtils;
import com.tracelink.dnp.sdk.utils.GlobalConstants;
import com.tracelink.dnp.sdk.utils.JsonSchemaManager;
import com.tracelink.dnp.sdk.utils.ScheduledRxUtils;
import com.tracelink.dnp.sdk.utils.Utils;
import com.tracelink.dnp.utils.functional.Try;
import com.tracelink.dnp.utils.parser.JsonObject;
import io.micrometer.core.instrument.Timer;
import io.reactivex.Maybe;
import io.reactivex.Single;
import io.vertx.reactivex.core.Vertx;
import org.apache.commons.io.FilenameUtils;
import org.apache.commons.lang3.StringUtils;
import org.apache.commons.lang3.tuple.Pair;
import org.apache.commons.lang3.tuple.Triple;

import java.util.Arrays;
import java.util.function.Function;

import static com.tracelink.dnp.sdk.utils.GlobalConstants.PAYLOAD_KEY;


public abstract class DnpBaseMessageProcessor implements TLMessageProcessor {
    protected String messageService;
    protected String messageType;

    public Boolean getDisableTranslation() {
        return disableTranslation;
    }

    public void setDisableTranslation(Boolean disableTranslation) {
        this.disableTranslation = disableTranslation;
    }

    protected Boolean disableTranslation = false;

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
    protected final MessageHandlerType messageHandlerType;
    protected final MessageHandler jsMessageHandlerInfo;
    protected final Function<String, GenericReferencedObjectPool<GraalContext>> jsContextPoolSupplier;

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
        this.messageHandlerType = builder.getMessageHandlerType();
        this.jsMessageHandlerInfo = builder.getJsMessageHandlerInfo();
        this.jsContextPoolSupplier = builder.getJsContextPoolSupplier();
        this.metricsRegistry = DefaultMetricRegistry.instance(moduleContext);
    }

    protected final void initMessageServiceAndType() {
        getAnnotationInformation()
                .onSuccess(annotations -> {
                    this.messageService = annotations.messageService();
                    this.messageType = annotations.messageType();
                })
                .orElseThrow(err -> {
                    String errMsg = String.format("Fail to get message handler annotation for %s",
                            this.getClass().getSimpleName());
                    throw new IllegalArgumentException(errMsg, err);
                });
    }

    protected static Single<Triple<DnpContextJs, MPFContextJs, TLObject>> getHandlerArguments(
            MPFIntermidateMessage mpfIntermidateMessage) {
        MPFContext mpfContext = mpfIntermidateMessage.getMpfContext();
        return mpfIntermidateMessage.getContext()
                .map(DnpContextJs.class::cast)
                .switchIfEmpty(Maybe.error(new MPFInternalServerErrorException("Fail to get DnpContextJs")))
                .toSingle()
                .map(dnpContextJs -> Triple.of(dnpContextJs,
                        new MPFContextJs(mpfContext, dnpContextJs.getJsWrapper()),
                        mpfIntermidateMessage.getPayload()));
    }


    protected static Single<Triple<DnpContext, MPFContext, TLObject>> getHandlerArgumentsNonRx(
            MPFIntermidateMessage mpfIntermidateMessage) {
        MPFContext mpfContext = mpfIntermidateMessage.getMpfContext();
        return mpfIntermidateMessage.getContext()
                .map(DnpContext.class::cast)
                .switchIfEmpty(Maybe.error(new MPFInternalServerErrorException("Fail to get DnpContext")))
                .toSingle()
                .map(dnpContext -> Triple.of(dnpContext,
                        MPFContextImpl.builder()
                                .fromMPFContext(mpfContext)
                                .build(),
                        mpfIntermidateMessage.getPayload()));
    }


    protected static Single<Triple<DnpContextRx, MPFContext, TLObject>> getHandlerArgumentsRx(
            MPFIntermidateMessage mpfIntermidateMessage) {
        MPFContext mpfContext = mpfIntermidateMessage.getMpfContext();
        return mpfIntermidateMessage.getContext()
                .map(DnpContextRx.class::cast)
                .switchIfEmpty(Maybe.error(new MPFInternalServerErrorException("Fail to get DnpContextRx")))
                .toSingle()
                .map(dnpContextRx -> Triple.of(dnpContextRx,
                        MPFContextImpl.builder()
                                .fromMPFContext(mpfContext)
                                .build(),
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

    protected Single<MPFIntermidateMessage> pushMessageToCallStack(MPFIntermidateMessage imMessage) {
        return imMessage.getContext()
                .switchIfEmpty(Single.error(new MPFInternalServerErrorException("Failed to get DnpContextRx")))
                .map(TLContext::log)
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

    /**
     * Abstract method to get annotations for reactive or nonreactive activity handlers
     *
     * @return Try of TLMessageHandler
     */
    protected abstract Try<TLMessageHandler> getAnnotationInformation();

    protected Single<TranslateClient> getTargetArgs(MPFIntermidateMessage mpfIntermidateMessage) {

        TLContext context = ScheduledRxUtils.tryFromSingle(mpfIntermidateMessage.getContext().toSingle())
                .onFailure(error -> defaultLogger.error("Failed to get TLContext from mpfIntermidateMessage", error))
                .orElseThrow(error -> new RuntimeException("Could not load TLContext from mpfIntermidateMessage",
                        error));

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
        return Utils.createLogger(GlobalConstants.STARTUP_EVENTNAME, GlobalConstants.STARTUP_DATASPACE,
                GlobalConstants.LOGGER_OWNER_ID, this.getClass(), licensePlate, moduleContext);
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
