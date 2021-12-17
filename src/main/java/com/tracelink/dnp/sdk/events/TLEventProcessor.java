package com.tracelink.dnp.sdk.events;

import com.google.common.collect.Lists;
import com.jayway.jsonpath.Configuration;
import com.jayway.jsonpath.DocumentContext;
import com.jayway.jsonpath.JsonPath;
import com.jayway.jsonpath.ParseContext;
import com.jayway.jsonpath.spi.json.JacksonJsonProvider;
import com.jayway.jsonpath.spi.mapper.JacksonMappingProvider;
import com.tracelink.dnp.api.TLEventHandler;
import com.tracelink.dnp.api.TLEventHandlerReactive;
import com.tracelink.dnp.api.TLObject;
import com.tracelink.dnp.api.annotation.TLHandler;
import com.tracelink.dnp.api.configuration.BusinessContextConfiguration;
import com.tracelink.dnp.api.context.Context;
import com.tracelink.dnp.api.context.EventHeaders;
import com.tracelink.dnp.api.context.TLContext;
import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.api.exceptions.BadRequestException;
import com.tracelink.dnp.api.exceptions.DnpException;
import com.tracelink.dnp.api.exceptions.ForbiddenException;
import com.tracelink.dnp.api.exceptions.GatewayTimeoutException;
import com.tracelink.dnp.api.exceptions.HttpCodedException;
import com.tracelink.dnp.api.exceptions.InternalServerErrorException;
import com.tracelink.dnp.api.exceptions.NotFoundException;
import com.tracelink.dnp.api.exceptions.ServiceTemporaryUnavailableException;
import com.tracelink.dnp.pojos.headers.HeaderContextV2;
import com.tracelink.dnp.pojos.headers.internalrequestheaderv2.HeadersInternalRequestHeaderV2;
import com.tracelink.dnp.pojos.headers.internalresponseheaderv2.HeadersInternalResponseHeaderV2;
import com.tracelink.dnp.sdk.annotations.AnnotationProcessor;
import com.tracelink.dnp.sdk.authzclient.VaultKeyLoader;
import com.tracelink.dnp.sdk.authzclient.opa.PolicyVerifier;
import com.tracelink.dnp.sdk.config.ModuleConfigMonitor;
import com.tracelink.dnp.sdk.context.DefaultContext;
import com.tracelink.dnp.sdk.context.DnpContextBuilder;
import com.tracelink.dnp.sdk.context.ModuleContext;
import com.tracelink.dnp.sdk.database.worldview.WorldviewClientsCache;
import com.tracelink.dnp.sdk.events.impl.IntermediateRequest;
import com.tracelink.dnp.sdk.exceptions.DnpContextInitializationException;
import com.tracelink.dnp.sdk.exceptions.HandlerException;
import com.tracelink.dnp.sdk.exceptions.TooManyRetriesException;
import com.tracelink.dnp.sdk.handlers.events.common.DnpEventProcessorBuilder;
import com.tracelink.dnp.sdk.logging.ContextKeys;
import com.tracelink.dnp.sdk.metrics.DefaultMetricRegistry;
import com.tracelink.dnp.sdk.prefixlookup.PrefixLookupManagerVertex;
import com.tracelink.dnp.sdk.utils.EnvironmentUtils;
import com.tracelink.dnp.sdk.utils.ErrorHandlingUtils;
import com.tracelink.dnp.sdk.utils.EventUtils;
import com.tracelink.dnp.sdk.utils.GlobalConstants;
import com.tracelink.dnp.sdk.utils.PropertiesUtils;
import com.tracelink.dnp.sdk.utils.TypeReferenceWrapper;
import com.tracelink.dnp.sdk.utils.Utils;
import com.tracelink.dnp.utils.functional.Try;
import com.tracelink.dnp.utils.parser.JsonObject;
import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.Timer;
import io.reactivex.Completable;
import io.reactivex.Maybe;
import io.reactivex.MaybeSource;
import io.reactivex.Single;
import io.reactivex.disposables.Disposable;
import io.reactivex.functions.Function;
import io.reactivex.schedulers.Schedulers;
import io.vertx.core.eventbus.DeliveryOptions;
import io.vertx.core.eventbus.ReplyException;
import io.vertx.core.json.Json;
import io.vertx.core.json.jackson.JacksonCodec;
import io.vertx.reactivex.RxHelper;
import io.vertx.reactivex.core.Vertx;
import io.vertx.reactivex.core.eventbus.EventBus;
import io.vertx.reactivex.core.eventbus.Message;
import io.vertx.reactivex.core.eventbus.MessageConsumer;
import org.apache.commons.collections4.CollectionUtils;
import org.apache.commons.lang3.NotImplementedException;
import org.apache.commons.lang3.StringUtils;
import org.apache.commons.lang3.tuple.Pair;

import java.util.Date;
import java.util.List;
import java.util.Map;
import java.util.NoSuchElementException;
import java.util.Objects;
import java.util.Optional;
import java.util.UUID;
import java.util.concurrent.atomic.AtomicReference;
import java.util.stream.Collectors;

import static java.lang.String.format;
import static java.util.Objects.nonNull;

@SuppressWarnings("unused")
public class TLEventProcessor<T extends TLObject, V extends TLObject>
        implements com.tracelink.dnp.sdk.handlers.events.TLEventProcessor {

    private TLEventHandler<T, V> handler;
    private TLEventHandlerReactive<T, V> handlerReactive;
    private boolean useReactive = false;
    private TypeReferenceWrapper<T> requestClass;
    private TypeReferenceWrapper<V> responseClass;
    private String className;
    private Vertx vertx;
    private EventBus eventBus;
    private MessageConsumer<String> consumer;
    private Disposable consumerDisposable;
    private ContextLogger defaultLogger;

    String prefix;
    private PropertiesUtils propertiesUtils = new PropertiesUtils();
    private final WorldviewClientsCache wvClients;
    private ModuleContext moduleContext;
    private Map<String, Object> moduleConfigMap;
    private EventUtils eventUtils;
    private ErrorHandlingUtils exceptionUtils;
    private BusinessContextConfiguration businessContextCfg;
    private Counter processEventSuccess;
    private Counter processEventFailed;
    private Timer processEventTimer;
    private VaultKeyLoader vaultKeyLoader;
    private PrefixLookupManagerVertex prefixLookupManagerVertex;
    private PolicyVerifier policyVerifier;

    private static final ParseContext PARSE_CONTEXT;

    static {
        Configuration jpConfig = Configuration.builder()
                .jsonProvider(new JacksonJsonProvider())
                .mappingProvider(new JacksonMappingProvider())
                .build();

        PARSE_CONTEXT = JsonPath.using(jpConfig);
    }

    /**
     * Constructor for TLEventProcessor,
     * for both non reactive handler and reactive handler
     *
     * @param builder         - builder
     * @param moduleConfigMap - Configuration settings at the module level
     */

    TLEventProcessor(DnpEventProcessorBuilder builder,
                     Map<String, Object> moduleConfigMap) {
        moduleConfigMap = moduleConfigMap.entrySet()
                .stream()
                .filter(Objects::nonNull)
                .filter(entry -> Objects.nonNull(entry.getKey()))
                .filter(entry -> Objects.nonNull(entry.getValue()))
                .collect(Collectors.toMap(Map.Entry::getKey, Map.Entry::getValue));

        this.vertx = builder.getVertx();
        this.moduleContext = builder.getModuleContext();
        this.className = getClass().getSimpleName();
        this.wvClients = WorldviewClientsCache.getInstance();
        this.eventBus = vertx.eventBus();
        this.moduleConfigMap = Map.copyOf(moduleConfigMap);
        this.defaultLogger = createLogger(builder.getLicensePlate());
        this.exceptionUtils = new ErrorHandlingUtils(defaultLogger);
        this.businessContextCfg = parseBusinessContextConfiguration(this.moduleConfigMap);
        this.vaultKeyLoader = builder.getVaultKeyLoader();
        this.prefixLookupManagerVertex = builder.getPrefixLookupManager();
        this.policyVerifier = builder.getPolicyVerifier();

        DnpContextBuilder ctxBuilder = DnpContextBuilder.ofType(DnpContextBuilder.BuilderType.RX)
                .withVertx(vertx)
                .withModuleContext(moduleContext)
                .withVaultKeyLoader(builder.getVaultKeyLoader())
                .withPrefixLookupManager(prefixLookupManagerVertex)
                .withPolicyVerifier(policyVerifier)
                .withLogger(defaultLogger);
        this.eventUtils = new EventUtils(ctxBuilder);

        ModuleConfigMonitor.register(moduleContext, this::onConfigChange);
    }

    private Completable onConfigChange(Map<String, Object> configMap) {
        return Completable.fromAction(() -> {
            this.moduleConfigMap = Map.copyOf(configMap);
            this.businessContextCfg = parseBusinessContextConfiguration(configMap);
        });
    }

    private BusinessContextConfiguration parseBusinessContextConfiguration(Map<String, Object> configMap) {
        String path = "logging." + ContextKeys.BUSINESS_CONTEXT;
        return Try.of(() -> new JsonObject(configMap))
                .map(obj -> obj.at(path, BusinessContextConfiguration.class))
                .filter(Objects::nonNull)
                .getOrElseGet(ex -> {
                    if (!(ex instanceof NoSuchElementException)) {
                        defaultLogger.error("Failed to parse logging.businessContext config", ex);
                    }
                    return new BusinessContextConfiguration();
                });
    }

    public static TLEventProcessorBuilder builder() {
        return new TLEventProcessorBuilder();
    }

    void setHandler(TLEventHandler<T, V> handler) {
        this.handler = handler;
        this.useReactive = false;
        this.requestClass = new TypeReferenceWrapper<>(handler.getRequestType());
        this.responseClass = new TypeReferenceWrapper<>(handler.getReponseType());

        DefaultMetricRegistry registry = DefaultMetricRegistry.instance(moduleContext);
        this.processEventSuccess = registry.counter(handler.getClass(), "processEvent.success");
        this.processEventFailed = registry.counter(handler.getClass(), "processEvent.failed");
        this.processEventTimer = registry.timer(handler.getClass(), "processEvent");
    }

    void setHandler(TLEventHandlerReactive<T, V> handlerReactive) {
        this.handlerReactive = handlerReactive;
        this.useReactive = true;
        this.requestClass = new TypeReferenceWrapper<>(handlerReactive.getRequestType());
        this.responseClass = new TypeReferenceWrapper<>(handlerReactive.getReponseType());

        DefaultMetricRegistry registry = DefaultMetricRegistry.instance(moduleContext);
        this.processEventSuccess = registry.counter(handlerReactive.getClass(), "processEvent.success");
        this.processEventFailed = registry.counter(handlerReactive.getClass(), "processEvent.failed");
        this.processEventTimer = registry.timer(handlerReactive.getClass(), "processEvent");
    }

    private Try<TLHandler> getAnnotationInformation() {
        Class<?> handlerClass;
        if (useReactive) {
            handlerClass = handlerReactive.getClass();
        } else {
            handlerClass = handler.getClass();
        }
        AnnotationProcessor annotationProcessor = new AnnotationProcessor(
                this.getClass().getClassLoader(), moduleContext);
        return annotationProcessor.getAnnotation(handlerClass, TLHandler.class);
    }

    private String getLoggerName() {
        return useReactive ? handlerReactive.getClass().getSimpleName() : handler.getClass().getSimpleName();
    }

    /**
     * Register events with the event bus
     *
     * @return Single of MessageConsumer
     */
    public Single<MessageConsumer<String>> register() {
        return registerTry()
                .map(Single::just)
                .getOrElseGet(Single::error);
    }

    @Override
    public Completable register(TLContext context) {
        return Completable.error(new NotImplementedException("Use non-context 'register' method"));
    }

    /**
     * Unregister and dispose of eventBus
     *
     * @return the result of unregister action
     */
    public Completable unregister() {
        return Completable.fromAction(() -> this.consumerDisposable.dispose())
                .andThen(Completable.defer(consumer::rxUnregister))
                .doOnError(err -> defaultLogger.error("Error While Unregistering Consumer:", err))
                .doOnComplete(() -> defaultLogger.info("Handler unregistered successfully :{}",
                        this.consumer.address()));
    }

    @Override
    public Completable unregister(TLContext context) {
        return this.unregister();
    }

    @Override
    public boolean isRegistered() {
        // legacy is always registered
        return true;
    }

    @Override
    public String getPrefix() {
        return prefix;
    }

    @Override
    public String getEventTopic() {
        return className;
    }

    @Override
    public String getInput() {
        return getAnnotationInformation().map(TLHandler::input).orElse("");
    }

    /**
     * Helper method to help registering events on the vertx event bus
     *
     * @return Try of MessageConsumer
     */
    private Try<MessageConsumer<String>> registerTry() {
        Try<TLHandler> annotationInfo = this.getAnnotationInformation();
        AtomicReference<String> topic = new AtomicReference<>("");
        AtomicReference<String> replyTopic = new AtomicReference<>("");
        if (annotationInfo.isFailure()) {
            defaultLogger.error("Error while getting annotation information", annotationInfo.getCause());
            return Try.failure(new InternalServerErrorException("Error while getting annotation information",
                    annotationInfo.getCause()));
        } else {
            annotationInfo.onSuccess(s -> {
                topic.set(annotationInfo.map(TLHandler::input).orElse(""));
                replyTopic.set(annotationInfo.map(TLHandler::output).orElse(""));
            });
            String addressFQN = prefix + topic;


            String address;
            if (!propertiesUtils.disableRouting()) {
                defaultLogger.info(String
                        .format("prefix is %s, topic is %s, the FQN is %s", prefix, topic.get(),
                                addressFQN));
                address = addressFQN;
            } else {
                defaultLogger.info(String.format("Disabled routing, the FQN is %s", topic.get()));
                address = topic.get();
            }

            consumer = eventBus.consumer(address);
            consumerDisposable = consumer
                    .toFlowable()
                    .onBackpressureDrop(msg -> {
                        ErrorHandlingUtils errorHandlingUtils = new ErrorHandlingUtils();
                        defaultLogger.info("Backpressure detected dropping");
                        var err = errorHandlingUtils.createDnpError(
                                new ServiceTemporaryUnavailableException(moduleContext.getAppName()), msg, topic.get()
                        );
                        replyOnFailure(msg, defaultLogger, err, topic.get(), replyTopic.get()).subscribe();
                    })
                    .observeOn(RxHelper.scheduler(vertx.getDelegate()),
                            false, EnvironmentUtils.getEventProcessorBufferSize())
                    .doOnNext(s -> consumer.pause())
                    .flatMapCompletable(request -> {
                        consumer.resume();
                        return processEvent(request, topic.get(), replyTopic.get());
                    })
                    .subscribe(this::handleOnComplete,
                            ex -> logExceptionForConsumer(ex, consumer));
            defaultLogger.info(format("Registered event handler [%s]", topic.get()));
            return Try.success(consumer);
        }
    }

    private Maybe<IntermediateRequest<String>> failedExtraction(Message<String> request, String topic,
                                                                String replyTopic, Throwable exception) {
        defaultLogger.error("Error while extracting header information", exception);
        Throwable cause = exception instanceof DnpContextInitializationException
                          ? exception.getCause()
                          : exception;

        if (cause instanceof DnpException) {
            cause = exceptionUtils.createDnpError((DnpException) cause, request, topic);
        } else if (cause instanceof HttpCodedException) {
            cause = exceptionUtils.createError((HttpCodedException) cause, request, topic);
        }

        return Maybe.error(cause);
    }

    /**
     * Helper method to process an event coming on the event bus
     *
     * @param request    Message Request which arrived to this consumer
     * @param topic      topic
     * @param replyTopic reply topic
     * @return Completable
     */
    private Completable processEvent(Message<String> request, String topic, String replyTopic) {
        var extractedRequest = extractHeadersAndBuildContext(request, topic);
        return extractedRequest
                .onErrorResumeNext(
                        (Function<? super Throwable,
                                ? extends MaybeSource<? extends IntermediateRequest<String>>>) e ->
                                failedExtraction(request, topic, replyTopic, e)
                )
                .flatMap(req -> eventUtils.verifyHealthCheck(req, moduleContext)
                        .mapException(ex -> exceptionUtils.createDnpError(
                                (DnpException) ex, req.event(), topic))
                        .toMaybe())
                .toSingle()
                .doOnSuccess(x -> x.handlerContext().log().debug("Received message [{}][{}]",
                        request.headers().get("headerJson"),
                        request.body()))
                .flatMap(im -> resolveS3PayloadIfNeeded(im, topic))
                .flatMap(im -> eventValidation(im, topic))
                .flatMap(im -> invokeHandler(im, topic, replyTopic))
                .flatMapCompletable(im -> replyOnSuccess(im, replyTopic))
                .onErrorResumeNext(ex -> replyOnFailure(request, defaultLogger, ex, topic, replyTopic));
    }

    private void logExceptionForConsumer(Throwable ex,
                                         MessageConsumer<String> consumer) {
        defaultLogger.error("Something went wrong with handler {"
                + consumer.address() + "}, Error: ", ex);
    }

    private void handleOnComplete() {
        defaultLogger.debug("Closing EventConsumer");
    }

    private Pair<Context, String> handleMismatchedTopic(Pair<Context, String> contextPayload,
                                                        Message<String> event,
                                                        String topic) throws HandlerException {
        throw Optional.ofNullable(contextPayload.getLeft())
                .map(Context::eventHeaders)
                .map(EventHeaders::eventTopic)
                .filter(StringUtils::isNotEmpty)
                .map(eventTopic -> {
                    String errMsg = className + " can not handle the '" + eventTopic + "' event. "
                            + "Failed to match topic";
                    contextPayload.getLeft().log().warn(errMsg);
                    return exceptionUtils.createDnpError(new BadRequestException(errMsg), event, topic);
                })
                .orElse(
                        exceptionUtils.createDnpError(new BadRequestException(className + " can not handle event with"
                                + " no type."), event, topic)
                );
    }

    private ContextLogger createLogger(String licensePlate) {
        return Utils.createLogger(GlobalConstants.STARTUP_EVENTNAME, GlobalConstants.STARTUP_DATASPACE,
                GlobalConstants.LOGGER_OWNER_ID,
                TLEventProcessor.class, licensePlate, moduleContext);
    }

    private ContextLogger createLogger(String dataspace, String eventName, String ownerId, String licensePlate) {
        String loggerClazz;
        if (nonNull(handler)) {
            loggerClazz = handler.getClass().getSimpleName();
        } else if (nonNull(handlerReactive)) {
            loggerClazz = handlerReactive.getClass().getSimpleName();
        } else {
            loggerClazz = null;
        }
        return Utils.createLogger(dataspace, eventName, ownerId, loggerClazz, licensePlate, moduleContext);
    }

    private ContextLogger createLogger(HeadersInternalRequestHeaderV2 headers) {
        return createLogger(headers.getDataspace(), headers.getEventName(),
                headers.getContext().getOwnerId(), headers.getLicensePlate());
    }

    private Maybe<Context> buildContext(HeadersInternalRequestHeaderV2 headers) {
        ContextLogger logger = createLogger(headers);
        this.defaultLogger = createLogger(headers.getLicensePlate());
        return eventUtils.createClients(headers, wvClients, logger)
                .map(defaultClients -> DefaultContext.builder()
                        .withClients(defaultClients)
                        .withEventHeaders(headers)
                        .withVertx(vertx)
                        .withConfiguration(moduleConfigMap)
                        .withLogger(logger)
                        .build());
    }

    /**
     * Method which creates IntermediateRequest from Message event
     *
     * @param event   Message
     * @param headers Message headers
     * @return Single of IntermediateRequest
     */
    private Maybe<IntermediateRequest<String>> createIntermediateRequest(Message<String> event,
                                                                         HeadersInternalRequestHeaderV2 headers,
                                                                         String topic) {
        // Sanitize input and get body
        return Try.ofNullable(event)
                .map(Message::body)
                .onFailure(e -> defaultLogger.error("Message has no body for topic: " + topic + " error", e))
                .mapException(e -> new RuntimeException("Invalid event received: " + event.toString()))
                .toMaybe()
                .zipWith(buildContext(headers), (payload, context) -> Pair.of(context, payload))
                .flatMap(pair -> doesTopicMatch(pair, event, topic))
                .flatMap(pair -> buildRequest(event, pair));
    }

    private Maybe<IntermediateRequest<String>> buildRequest(Message<String> event,
                                                            Pair<Context, String> contextPayload) {
        return Try.of(() -> IntermediateRequest.<String>builder()
                .withEvent(event)
                .withHandlerContext(contextPayload.getLeft())
                .withPayload(contextPayload.getRight())
                .build())
                .toMaybe();
    }

    private Single<IntermediateRequest<V>> buildRequest(Message<String> event, Context context, V payload) {
        return Single.fromCallable(() -> IntermediateRequest.<V>builder()
                .withEvent(event)
                .withHandlerContext(context)
                .withPayload(payload)
                .build());
    }

    private Maybe<IntermediateRequest<String>> extractHeadersAndBuildContext(Message<String> event, String topic) {
        return eventUtils.getHeadersFromEB(event)
                .flatMap(headerV2 -> createIntermediateRequest(event, headerV2, topic));
    }

    /**
     * Method to resolve S3
     *
     * @param input Intermediate Request
     * @param topic topic
     * @return Single of Intermediate Request
     */
    private Single<IntermediateRequest<String>> resolveS3PayloadIfNeeded(
            IntermediateRequest<String> input, String topic) {
        var log = input.handlerContext().log();
        return retrieveBodyFromS3IfNecessary(input.handlerContext(), input.payload())
                .flatMap(payload -> buildRequest(input.event(), Pair.of(input.handlerContext(), payload)).toSingle())
                .onErrorResumeNext(e -> {
                    log.error("Failed to retrieve large message body");
                    return Single.error(exceptionUtils.createDnpError(new InternalServerErrorException(e.getMessage(),
                            e), input.event(), topic));
                });
    }

    /**
     * Method to validate event
     *
     * @param input Intermediate Request
     * @return Single of Intermediate Request
     */
    private Single<IntermediateRequest<String>> eventValidation(IntermediateRequest<String> input, String topic) {
        String appName = input.handlerContext().eventHeaders().appName();
        return Single.just(Optional.ofNullable(input))
                .flatMap(t -> {
                    if (t.isPresent()) {
                        return Single.just(t.get().payload());
                    } else {
                        return Single.error(new NullPointerException("Invalid input received"));
                    }
                })
                .flatMap(json -> eventUtils.validateJson(vertx, appName, json, topic, input.handlerContext().log())
                        .toSingleDefault(input)
                        .onErrorResumeNext(ex -> Single.error(exceptionUtils
                                .createDnpError(new BadRequestException(ex.getMessage()), input.event(), topic))));

    }

    protected Single<IntermediateRequest<V>> handleException(IntermediateRequest<String> input, Throwable err,
                                                             String topic) {
        // TODO Backward Compatibility for Edison 2 need to remove this in Edison 3,
        if (err instanceof HttpCodedException) {
            return Single.error(exceptionUtils.createError((HttpCodedException) err,
                    input.event(), topic));
        } else if (err instanceof DnpException) {
            return Single.error(exceptionUtils.createDnpError((DnpException) err,
                    input.event(), topic));
        } else if (err instanceof ReplyException) {
            var replyException = (ReplyException) err;
            switch (replyException.failureType()) {
                case TIMEOUT: {
                    var splitMsg = replyException.getMessage().split("\\. ");
                    var details = splitMsg[1].split(", repliedAddress: ");
                    var msg = String.format("[%s] %s", details[1], splitMsg[0]);
                    var errOut = new GatewayTimeoutException(msg);
                    return Single.error(exceptionUtils.createDnpError((DnpException) errOut,
                            input.event(), topic));
                }
                case NO_HANDLERS: {
                    var errOut = new NotFoundException(replyException.getMessage());
                    return Single.error(exceptionUtils.createDnpError((DnpException) errOut,
                            input.event(), topic));
                }
                case RECIPIENT_FAILURE:
                default:
                    return Single.error(exceptionUtils.createDnpError(new BadRequestException(err.getMessage(),
                            err), input.event(), topic));
            }
        } else if (err instanceof TooManyRetriesException) {
            return Single.error(exceptionUtils.createDnpError(new ServiceTemporaryUnavailableException(err.getMessage(),
                    err), input.event(), topic));
        } else {
            return Single.error(exceptionUtils.createDnpError(new BadRequestException(err.getMessage(),
                    err), input.event(), topic));
        }
    }

    private Single<Boolean> verifyPolicy(IntermediateRequest<String> input, T request) {
        Boolean handlerEnforcement = Boolean.valueOf(moduleConfigMap
                .getOrDefault("enableHandlerEnforcement", false).toString());
        JsonObject payload = JsonObject.mapFrom(request).orElse(new JsonObject());
        if (handlerEnforcement) {
            String policyName = input.handlerContext().eventHeaders().appName().replace("-", ".");
            return input.handlerContext().client()
                    .authzClient().rxPolicyClient().verify(policyName,
                            input.handlerContext(), payload)
                    .doOnError(err -> defaultLogger.error("policy validation could not be performed", err));
        } else {
            return Single.just(true);
        }
    }

    /**
     * @param input input IntermediateRequest request
     * @return Single of true/false
     */
    private Single<Boolean> verifyNonRxPolicy(IntermediateRequest<String> input, T request) {
        Boolean handlerEnforcement = Boolean.valueOf(moduleConfigMap
                .getOrDefault("enableHandlerEnforcement", false).toString());
        JsonObject payload = JsonObject.mapFrom(request).orElse(new JsonObject());
        if (handlerEnforcement) {
            String policyName = input.handlerContext().eventHeaders().appName().replace("-", ".");
            return Single.fromCallable(() -> input.handlerContext().client()
                    .authzClient().policyClient().verify(policyName,
                            input.handlerContext(), payload));
        } else {
            return Single.just(true);
        }
    }

    /**
     * Helper method to handle event by non reactive event handler
     *
     * @param input   IntermediateRequest
     * @param request Message
     * @return IntermediateRequest
     */
    private IntermediateRequest<V> handleNonRxEvent(IntermediateRequest<String> input,
                                                    T request, String topic) {
        var log = input.handlerContext().log();
        return verifyNonRxPolicy(input, request)
                .filter(val -> val)
                .switchIfEmpty(Single.error(new ForbiddenException("Unauthorized to execute the action")))
                .flatMap(x -> Single.fromCallable(() ->
                        processEventTimer.recordCallable(() -> handler.processEvent(input.handlerContext(), request)))
                        .flatMap(payload -> buildRequest(input.event(), input.handlerContext(), payload))
                ).blockingGet();
    }

    /**
     * Helper method to call blocking event handler
     *
     * @param input   IntermediateRequest
     * @param request Message Request
     * @return Single of IntermediateRequest
     */
    private Single<IntermediateRequest<V>> handleBlocking(
            IntermediateRequest<String> input, T request, String topic) {
        // TODO Fix Error Returned From Blocking Handler, When wrapped in RX-Utils they by default result in a
        //  completion error
        return Single.fromCallable(() -> handleNonRxEvent(input, request, topic))
                .subscribeOn(Schedulers.io());
    }

    /**
     * Helper method to handle event by reactive event handler
     *
     * @param input   IntermediateRequest
     * @param request Message request
     * @param topic   Topic of incoming message
     * @return Single of Intermediate Request
     */
    private Single<IntermediateRequest<V>> handleRxEvent(IntermediateRequest<String> input, T request, String topic) {
        return verifyPolicy(input, request)
                .filter(val -> val)
                .switchIfEmpty(Single.error(new ForbiddenException("Unauthorized to execute the action")))
                .flatMap(x -> processEventTimer.record(() ->
                        handlerReactive.processEvent(input.handlerContext(), request))
                        .flatMap(payload -> buildRequest(input.event(), input.handlerContext(), payload)));
    }

    private Single<IntermediateRequest<V>> handleEvent(IntermediateRequest<String> input,
                                                       T request, String topic, String replyTopic) {

        return Single.just(input)
                .observeOn(Schedulers.io())
                .doOnSuccess(in -> logRequest(in.handlerContext().log(), topic, request))
                .flatMap(in -> useReactive
                               ? handleRxEvent(in, request, topic)
                               : handleBlocking(in, request, topic))
                .doOnSuccess(req -> {
                    logResponse(input.handlerContext().log(), topic, replyTopic, req.payload());
                    processEventSuccess.increment();
                })
                .doOnError(ex -> {
                    logResponse(input.handlerContext().log(), topic, ex);
                    processEventFailed.increment();
                });
    }

    private Single<IntermediateRequest<V>> invokeHandler(IntermediateRequest<String> input,
                                                         String topic, String replyTopic) {

        var log = input.handlerContext().log();
        return handleEvent(input, JacksonCodec.decodeValue(input.payload(), requestClass), topic, replyTopic)
                .onErrorResumeNext(e -> handleException(input, e, topic));
    }

    /**
     * Helper method to create successful response
     *
     * @param input IntermediateRequest
     * @return Pair of DeliveryOptions and Payload
     */
    private Pair<DeliveryOptions, String> createSuccessMessage(IntermediateRequest<V> input, String replyTopic) {
        HeadersInternalResponseHeaderV2 responseHeaderV1 = new HeadersInternalResponseHeaderV2();
        HeaderContextV2 contextV1 = new HeaderContextV2();
        contextV1.withEventId(UUID.randomUUID().toString())
                .withOwnerId(input.handlerContext().eventHeaders().ownerId())
                .withPublisher(input.handlerContext().eventHeaders().publisher())
                .withTimestamp(new Date().getTime());

        responseHeaderV1.withIsErr(false)
                .withEventName(replyTopic)
                .withContext(contextV1)
                .withLicensePlate(input.handlerContext().eventHeaders().licensePlate())
                .withLocalizationCode(input.handlerContext().eventHeaders().localizationCode())
                .withOwnerId(input.handlerContext().eventHeaders().ownerId());

        DeliveryOptions options = new DeliveryOptions();
        options.addHeader("headerJson", Json.encode(responseHeaderV1));

        return Pair.of(options, Json.encode(input.payload()));
    }

    /**
     * Helper method to call when the EventProcessor has a successful response
     * This method replies the response on the event bus
     *
     * @param input IntermediateRequest
     * @return Completable
     */
    private Completable replyOnSuccess(IntermediateRequest<V> input, String replyTopic) {
        return Single.just(createSuccessMessage(input, replyTopic))
                .flatMapCompletable(msg ->
                        Completable.fromAction(() -> input.event().reply(msg.getRight(), msg.getLeft())))
                .doOnError(ex -> input.handlerContext()
                        .log().error("Failed to reply for topic: " + input.event().address(), ex))
                .onErrorComplete();
    }

    /**
     * Helper method to call when the EventProcessor has a failure response
     * This method replies the response on the event bus
     *
     * @param input          IntermediateRequest
     * @param replyException Exception
     * @return Completable
     */
    private Completable replyOnFailure(IntermediateRequest<String> input,
                                       Throwable replyException,
                                       String topic,
                                       String replyTopic) {
        return replyOnFailure(input.event(), input.handlerContext().log(), replyException, topic, replyTopic);
    }

    private Completable replyOnFailure(Message<String> event,
                                       ContextLogger logger,
                                       Throwable replyException,
                                       String topic,
                                       String replyTopic) {
        return Single.just(exceptionUtils.createErrorMessage(replyException, topic, replyTopic, logger))
                .flatMapCompletable(msg -> Completable.fromAction(() -> event.reply(msg.getRight(), msg.getLeft())))
                .doOnError(ex -> logger.error("Failed to reply for topic: " + event.address(), ex))
                .onErrorComplete();
    }

    private Maybe<Pair<Context, String>> doesTopicMatch(Pair<Context, String> contextPayload,
                                                        Message<String> event,
                                                        String topic) {
        return Try.ofNullable(contextPayload.getLeft().eventHeaders())
                .map(EventHeaders::eventTopic)
                .filter(messageType -> StringUtils.isNotEmpty(messageType) && messageType
                        .equals(topic))
                .map(x -> contextPayload)
                .recover(e -> handleMismatchedTopic(contextPayload, event, topic))
                .toMaybe();
    }

    private Single<String> retrieveBodyFromS3IfNecessary(Context eventContext, String payload) {
        // return messageHelper.retrieveBodyFromS3IfNecessary(jsonMessage, requestClazz);
        return Single.just(payload);
    }

    private void logRequest(ContextLogger logger, String topic, T request) {
        setBusinessContextLog(logger, topic, request);
        logger.info("handleEvent enter [{}] blocking?={}", topic, !useReactive);
    }

    private void logResponse(ContextLogger logger, String topic, String replyTopic, V response) {
        setBusinessContextLog(logger, replyTopic, response);
        logger.info("handleEvent exit [{}] success", topic);
        clearBusinessContextLog(logger);
    }

    private void logResponse(ContextLogger logger, String topic, Throwable ex) {
        logger.info("handleEvent exit [{}] error [{}]", topic, ex.getLocalizedMessage());
        clearBusinessContextLog(logger);
    }

    private void setBusinessContextLog(ContextLogger logger,  String topic, Object payload) {
        List<BusinessContextConfiguration.Rule> rules = getLogConfig(topic);
        if (!rules.isEmpty()) {
            DocumentContext context = PARSE_CONTEXT.parse(Json.encode(payload));
            List<String> businessContext =
                    rules.stream()
                            .filter(rule -> StringUtils.isNoneEmpty(rule.getName(), rule.getExpression()))
                            .map(rule -> Pair.of(rule.getName(),
                                    Try.of(() -> context.read(rule.getExpression())).getOrElseGet(ex -> null)))
                            .filter(pair -> Objects.nonNull(pair.getRight()))
                            .map(pair -> pair.getLeft() + ":" + pair.getRight())
                            .collect(Collectors.toList());

            logger.addContextParam(ContextKeys.BUSINESS_CONTEXT, Json.encode(businessContext));
        } else {
            clearBusinessContextLog(logger);
        }
    }

    private void clearBusinessContextLog(ContextLogger logger) {
        logger.removeContextParam(ContextKeys.BUSINESS_CONTEXT);
    }

    /**
     * Get the rules against versioned topic name or generic topic name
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
}
