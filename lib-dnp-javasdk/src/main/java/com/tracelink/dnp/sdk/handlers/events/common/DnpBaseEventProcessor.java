package com.tracelink.dnp.sdk.handlers.events.common;

import com.tracelink.dnp.adminutils.sdk.EnvironmentUtils;
import com.tracelink.dnp.api.TLObject;
import com.tracelink.dnp.api.annotation.TLHandler;
import com.tracelink.dnp.api.context.DnpContext;
import com.tracelink.dnp.api.context.TLContext;
import com.tracelink.dnp.api.context.headers.EventHeaders;
import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.api.context.rx.DnpContextRx;
import com.tracelink.dnp.api.exceptions.BadRequestException;
import com.tracelink.dnp.api.exceptions.DnpException;
import com.tracelink.dnp.api.exceptions.GatewayTimeoutException;
import com.tracelink.dnp.api.exceptions.InternalServerErrorException;
import com.tracelink.dnp.api.exceptions.NotFoundException;
import com.tracelink.dnp.api.exceptions.SchemaValidationException;
import com.tracelink.dnp.api.exceptions.ServiceTemporaryUnavailableException;
import com.tracelink.dnp.api.exceptions.TooManyRequestsException;
import com.tracelink.dnp.common.pubsub.VerticleMessenger;
import com.tracelink.dnp.featureflags.FeatureToggleClient;
import com.tracelink.dnp.pojos.headers.HeaderContextV2;
import com.tracelink.dnp.pojos.headers.internalrequestheaderv2.HeadersInternalRequestHeaderV2;
import com.tracelink.dnp.pojos.headers.internalresponseheaderv2.HeadersInternalResponseHeaderV2;
import com.tracelink.dnp.routemanager.prefixlookup.PrefixLookupManager;
import com.tracelink.dnp.sdk.appregister.EventScanRecord;
import com.tracelink.dnp.sdk.appregister.JavaClassScanRecord;
import com.tracelink.dnp.sdk.appregister.ScanRecord;
import com.tracelink.dnp.sdk.authzclient.VaultKeyLoader;
import com.tracelink.dnp.sdk.authzclient.opa.PolicyVerifier;
import com.tracelink.dnp.sdk.authzclient.opa.PolicyVerifyUtils;
import com.tracelink.dnp.sdk.circuitbreaker.CircuitBreakerUtils;
import com.tracelink.dnp.sdk.circuitbreaker.TLCircuitBreaker;
import com.tracelink.dnp.sdk.circuitbreaker.registry.ModuleCircuitBreakerRegistry;
import com.tracelink.dnp.sdk.context.DnpContextBuilder;
import com.tracelink.dnp.sdk.context.js.DnpContextJs;
import com.tracelink.dnp.sdk.exceptions.DnpContextInitializationException;
import com.tracelink.dnp.sdk.exceptions.HandlerException;
import com.tracelink.dnp.sdk.exceptions.TLDBServerBusyException;
import com.tracelink.dnp.sdk.exceptions.TooManyRetriesException;
import com.tracelink.dnp.sdk.handlers.DnpBaseProcessor;
import com.tracelink.dnp.sdk.handlers.events.DnpEventProcessor;
import com.tracelink.dnp.sdk.handlers.events.TLEventProcessor;
import com.tracelink.dnp.sdk.logging.LogLicensePlate;
import com.tracelink.dnp.sdk.metrics.ContainerMetricRegistry;
import com.tracelink.dnp.sdk.metrics.DefaultMetricRegistry;
import com.tracelink.dnp.sdk.metrics.MetricRegistry;
import com.tracelink.dnp.sdk.models.moduledef.EventHandler;
import com.tracelink.dnp.sdk.pubsub.SdkTopics;
import com.tracelink.dnp.sdk.pubsub.messages.CircuitBreakerTransitionMessage;
import com.tracelink.dnp.sdk.tracing.impl.TLOpenTelemetryClientVertxImpl;
import com.tracelink.dnp.sdk.tracing.operation.OperationInformation;
import com.tracelink.dnp.sdk.tracing.operation.impl.ProcessEventOperationInformation;
import com.tracelink.dnp.sdk.utils.CallStackUtils;
import com.tracelink.dnp.sdk.utils.ErrorHandlingUtils;
import com.tracelink.dnp.sdk.utils.EventUtils;
import com.tracelink.dnp.sdk.utils.ModuleCollection;
import com.tracelink.dnp.sdk.utils.PropertiesUtils;
import com.tracelink.dnp.sdk.utils.TypeReferenceWrapper;
import com.tracelink.dnp.sdk.utils.Utils;
import com.tracelink.dnp.utils.DnpUtils;
import com.tracelink.dnp.utils.functional.Try;
import com.tracelink.dnp.utils.parser.JsonObject;
import com.tracelink.ratelimit.RateLimitClient;
import com.tracelink.ratelimit.RateLimitClientRegistry;
import com.tracelink.wvcache.WVCacheConfigurationSettings;
import com.tracelink.wvcache.wvcache.MemcachedClientDelegate;
import io.github.resilience4j.circuitbreaker.CallNotPermittedException;
import io.github.resilience4j.circuitbreaker.CircuitBreaker;
import io.github.resilience4j.ratelimiter.RequestNotPermitted;
import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.Timer;
import io.reactivex.Completable;
import io.reactivex.Maybe;
import io.reactivex.MaybeSource;
import io.reactivex.Single;
import io.reactivex.functions.Function;
import io.reactivex.schedulers.Schedulers;
import io.vertx.core.eventbus.DeliveryOptions;
import io.vertx.core.eventbus.ReplyException;
import io.vertx.core.json.Json;
import io.vertx.core.json.jackson.JacksonCodec;
import io.vertx.core.tracing.TracingPolicy;
import io.vertx.reactivex.core.Vertx;
import io.vertx.reactivex.core.eventbus.EventBus;
import io.vertx.reactivex.core.eventbus.Message;
import io.vertx.reactivex.core.eventbus.MessageConsumer;
import io.vertx.tracing.opentelemetry.TLOperation;
import org.apache.commons.collections4.MapUtils;
import org.apache.commons.lang3.StringUtils;
import org.apache.commons.lang3.tuple.Pair;

import java.lang.annotation.Annotation;
import java.util.Date;
import java.util.Map;
import java.util.NoSuchElementException;
import java.util.Objects;
import java.util.Optional;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicReference;

import static com.tracelink.dnp.utils.DnpUtils.uuid;

public abstract class DnpBaseEventProcessor<T extends TLObject, V extends TLObject>
        extends DnpBaseProcessor
        implements TLEventProcessor {

    private static final String METRIC_EVENT_PROCESS_PREFIX = "event.rx.process.";
    private static final String METRIC_EVENT_HEADERS_PREFIX = "event.rx.extractHeaders.";
    private static final String METRIC_EVENT_BUILD_CTX_PREFIX = "event.rx.buildContext.";
    private static final String METRIC_EVENT_HANDLE_PREFIX = "event.rx.handle.";
    private static final String METRIC_EVENT_RESPONSE_PREFIX = "event.rx.buildResponse.";
    private static final String METRIC_EVENT_TOO_MANY_REQUESTS = "event.rx.ratelimit";
    private static final String FF_RATE_LIMIT = "TL_29013_EventRateLimiting";
    private static final boolean FF_RATE_LIMIT_DEFAULT = false;
    private static final String FF_EVENT_TRACING = "TL_1902_EventTracing";
    private static final boolean FF_EVENT_TRACING_DEFAULT = false;
    private static final boolean ENABLE_RATE_LIMITING = EnvironmentUtils.getValue("ENABLE_RATE_LIMITING", true);

    protected final Vertx vertx;
    protected TypeReferenceWrapper<T> requestClass;
    protected TypeReferenceWrapper<V> responseClass;
    protected Counter handleEventSuccess;
    protected Counter handleEventFailed;
    protected Timer handleEventTimer;
    protected Timer processEventTimer;
    protected boolean handlerEnforcement;

    private final EventBus eventBus;
    private final EventUtils eventUtils;
    private final ErrorHandlingUtils exceptionUtils;
    private final String prefix;
    private final ModuleCircuitBreakerRegistry circuitBreakerRegistry;
    private final RateLimitClient rateLimitClient;
    private final TLOpenTelemetryClientVertxImpl openTelemetryClient;
    protected final MetricRegistry metricRegistry;
    protected final VaultKeyLoader vaultKeyLoader;
    protected final Map<WVCacheConfigurationSettings, MemcachedClientDelegate> memcachedClientDelegateMap;
    protected PrefixLookupManager prefixLookupManagerVertex;
    protected PolicyVerifier policyVerifier;

    private final String className;
    private String eventTopic;
    private String topicNameForMetric;
    private MessageConsumer<String> messageConsumer;
    private TLHandler tlHandler;
    private String breakerSubId;

    protected DnpBaseEventProcessor(DnpEventProcessorBuilder builder) {
        super(builder.getModuleContext(), builder.getConfig(), builder.getLicensePlate());
        this.vertx = builder.getVertx();
        this.prefix = builder.getPrefix();
        this.vaultKeyLoader = builder.getVaultKeyLoader();
        this.memcachedClientDelegateMap = builder.getMemcachedClientDelegateMap();
        this.policyVerifier = builder.getPolicyVerifier();
        this.prefixLookupManagerVertex = builder.getPrefixLookupManager();
        this.metricRegistry = ModuleCollection.getItem(builder.getModuleContext(), MetricRegistry.class);

        this.className = getClass().getSimpleName();
        this.eventBus = vertx.eventBus();
        this.exceptionUtils = new ErrorHandlingUtils();
        this.handlerEnforcement = isEnableHandlerEnforcement();
        this.circuitBreakerRegistry =
                ModuleCollection.getItem(moduleContext, ModuleCircuitBreakerRegistry.class);

        DnpContextBuilder ctxBuilder = DnpContextBuilder.ofType(DnpContextBuilder.BuilderType.RX)
                .withVertx(vertx)
                .withModuleContext(moduleContext)
                .withVaultKeyLoader(builder.getVaultKeyLoader())
                .withLogger(defaultLogger)
                .withPolicyVerifier(policyVerifier)
                .withPrefixLookupManager(prefixLookupManagerVertex);
        this.eventUtils = new EventUtils(ctxBuilder);

        this.rateLimitClient = RateLimitClientRegistry.getProvider().getClient();
        this.openTelemetryClient = new TLOpenTelemetryClientVertxImpl(vertx, defaultLogger);
        setAnnotationInformation(builder.getScanRecord());
    }

    @Override
    protected Completable onConfigChange(JsonObject data) {
        return super.onConfigChange(data).andThen(Completable.defer(() ->
                Completable.fromAction(() -> this.handlerEnforcement = isEnableHandlerEnforcement())));
    }

    private boolean isEnableHandlerEnforcement() {
        final String key = "enableHandlerEnforcement";
        final boolean defaultValue = false;
        return MapUtils.getBoolean(moduleConfig.getMap(), key, defaultValue);
    }

    public boolean isRegistered() {
        return messageConsumer.isRegistered();
    }

    /**
     * Get event prefix.
     *
     * @return Event prefix
     */
    @Override
    public String getPrefix() {
        return prefix;
    }

    public String getEventTopic() {
        return eventTopic;
    }

    @Override
    public String getInput() {
        return getAnnotationInformation().map(TLHandler::input).orElse("");
    }

    public boolean isHandlerDisableLinking() {
        return getAnnotationInformation().map(TLHandler::disableLinking).orElse(false);
    }

    protected void setupMetrics(String handlerClass) {
        DefaultMetricRegistry metricRegistry = DefaultMetricRegistry.instance(moduleContext);

        this.handleEventSuccess = metricRegistry.counter(handlerClass, "handleEvent.success");
        this.handleEventFailed = metricRegistry.counter(handlerClass, "handleEvent.failed");
        this.handleEventTimer = metricRegistry.timer(handlerClass, "handleEvent");
        this.processEventTimer = metricRegistry.timer(handlerClass, "processEvent");
    }

    protected Completable baseRegister() {
        VerticleMessenger messenger = ModuleCollection.getItem(moduleContext, VerticleMessenger.class);
        breakerSubId = messenger.subscribe(SdkTopics.CIRCUIT_BREAKER_TRANSITION_EVENT,
                this::onCircuitBreakerTransition);

        return registerEventConsumer().ignoreElement();
    }

    protected Completable baseUnregister() {
        VerticleMessenger messenger = ModuleCollection.getItem(moduleContext, VerticleMessenger.class);
        messenger.unsubscribe(breakerSubId);

        return Completable.fromAction(this::closeCircuitBreaker)
                .andThen(Completable.defer(this::unregisterEventConsumer));
    }

    private void closeCircuitBreaker() {
        if (StringUtils.isNotEmpty(eventTopic)) {
            circuitBreakerRegistry.getCircuitBreaker(eventTopic).close();
        }
    }

    protected abstract String getLoggerName();

    protected Try<TLHandler> getAnnotationInformation() {
        return Try.ofNullable(tlHandler)
                .mapException(ex -> new IllegalArgumentException("No annotation found [TLHandler]"));
    }

    private void setAnnotationInformation(ScanRecord scanRecord) {
        Try.ofNullable(scanRecord)
                .mapTry(EventScanRecord.class::cast)
                .map(EventScanRecord::getHandlerInfo)
                .map(this::createTLHandler)
                .recoverWith(ex -> Try.ofNullable(scanRecord)
                        .mapTry(JavaClassScanRecord.class::cast)
                        .map(JavaClassScanRecord::getAnnotatedClass)
                        .map(clazz -> clazz.getAnnotation(TLHandler.class))
                        .filter(Objects::nonNull)
                        .mapException(ex1 -> {
                            if (ex1 instanceof NoSuchElementException) {
                                return new IllegalArgumentException("Invalid event ScanRecord type: "
                                        + scanRecord.getClass().getName());
                            }
                            return ex1;
                        }))
                .onSuccess(this::setTLHandler)
                .onFailure(ex -> {
                    if (!(ex instanceof NullPointerException)) {
                        // scanRecord is null in Proxy and Generic event handlers
                        defaultLogger.error("Failed to set annotation information [TLHandler]", ex);
                    }
                });
    }

    private TLHandler createTLHandler(EventHandler eventHandler) {
        return new TLHandler() {
            @Override
            public Class<? extends Annotation> annotationType() {
                return TLHandler.class;
            }

            @Override
            public String input() {
                return eventHandler.getInput();
            }

            @Override
            public boolean disableTranslation() {
                return eventHandler.isDisableTranslation();
            }

            @Override
            public boolean disableLinking() {
                return eventHandler.isDisableLinking();
            }

            @Override
            public String output() {
                return eventHandler.getOutput();
            }

            @Override
            public String[] publish() {
                return new String[0];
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
                return eventHandler.getEnforcementPoints();
            }
        };
    }

    private void setTLHandler(TLHandler tlHandler) {
        this.tlHandler = tlHandler;
    }

    private ContextLogger createLogger(String licensePlate) {
        return Utils.createStartUpLogger(this.getClass(), licensePlate, moduleContext);
    }

    private ContextLogger createLogger(HeadersInternalRequestHeaderV2 headers) {
        return Utils.createLogger(headers, getLoggerName(), moduleContext);
    }

    private Completable onCircuitBreakerTransition(JsonObject data) {
        Completable result = Completable.complete();
        CircuitBreakerTransitionMessage message = CircuitBreakerTransitionMessage.fromData(data);
        if (message.getCircuitBreakerName().equals(eventTopic)) {
            CircuitBreaker.State fromState = message.getPreviousState();
            CircuitBreaker.State toState = message.getCurrentState();

            boolean registered = Optional.ofNullable(messageConsumer)
                    .map(MessageConsumer::isRegistered)
                    .orElse(false);

            if (CircuitBreakerUtils.isOpenState(toState)) {
                if (registered) {
                    defaultLogger.warn("Circuit breaker [{}] {}, closing consumer", eventTopic, toState);
                    result = unregisterEventConsumer().onErrorComplete();
                }
            } else if (CircuitBreakerUtils.isOpenState(fromState)) {
                if (!registered) {
                    defaultLogger.info("Circuit breaker [{}] {}, starting consumer", eventTopic, toState);
                    result = registerEventConsumer().ignoreElement().onErrorComplete();
                }
            }
        }

        return result;
    }

    private Completable unregisterEventConsumer() {
        boolean registered = Optional.ofNullable(messageConsumer)
                .map(MessageConsumer::isRegistered)
                .orElse(false);

        return registered
                ? messageConsumer.rxUnregister()
                .doOnError(ex -> defaultLogger.error("Error while unregistering event consumer", ex))
                .doOnComplete(() -> defaultLogger.info("Event handler unregistered successfully [{}]",
                        messageConsumer.address()))
                : Completable.fromAction(() ->
                defaultLogger.debug("Event handler [{}] not registered, skipping unregister", eventTopic));
    }

    private Single<MessageConsumer<String>> registerEventConsumer() {
        return getAnnotationInformation()
                .map(annotationInfo -> {
                    eventTopic = annotationInfo.input();

                    topicNameForMetric = eventTopic.replaceAll(":", "_");

                    String replyTopic = annotationInfo.output();
                    String addressFQN = prefix + eventTopic;
                    final String address;
                    if (!PropertiesUtils.disableRouting()) {
                        defaultLogger.debug("prefix is {}, topic is {}, the FQN is {}",
                                prefix, eventTopic, addressFQN);
                        address = addressFQN;
                    } else {
                        defaultLogger.debug("Disabled routing, the FQN is {}", eventTopic);
                        address = eventTopic;
                    }

                    messageConsumer = eventBus.consumer(address);
                    messageConsumer.handler(request -> Single.just(request)
                            .observeOn(Schedulers.io())
                            .flatMapCompletable(req -> processRequest(req, eventTopic, replyTopic))
                            .subscribe());

                    defaultLogger.info("Registered event handler [{}] @ [{}]",
                            eventTopic, address);

                    return messageConsumer;
                })
                .recoverWith(ex -> {
                    String msg = "Error creating event bus consumer";
                    defaultLogger.error(msg, ex);
                    return Try.failure(new InternalServerErrorException(msg, ex));
                })
                .toSingle();
    }

    private Maybe<DnpIntermediateRequest<String>> failedExtraction(Message<String> request,
                                                                   String topic,
                                                                   Throwable exception) {
        defaultLogger.error("Error while extracting header information", exception);
        Throwable cause = exception instanceof DnpContextInitializationException
                ? exception.getCause()
                : exception;

        if (cause instanceof DnpException) {
            cause = exceptionUtils.createDnpError((DnpException) cause, request, topic);
        }

        return Maybe.error(cause);
    }

    private Completable processRequest(Message<String> request, String topic, String replyTopic) {
        TLCircuitBreaker circuitBreaker = circuitBreakerRegistry.getCircuitBreaker(topic);
        return eventUtils.getHeadersFromEB(request)
                .flatMapCompletable(headers -> rateLimitRequest(headers, topic)
                        .andThen(Completable.defer(() -> circuitBreaker.executeCompletable(() -> {
                            var timerStart = Timer.start();
                            return processEvent(request, eventTopic, replyTopic)
                                    .doOnEvent(ex -> timerStart.stop(processEventTimer));
                        }))))
                .onErrorResumeNext(ex -> {
                    Throwable replyEx;
                    ErrorHandlingUtils errorHandlingUtils = new ErrorHandlingUtils();
                    if (ex instanceof CallNotPermittedException || ex instanceof RequestNotPermitted) {
                        String msg = ex instanceof CallNotPermittedException
                                ? res4jCallNotPermittedMessage(circuitBreaker)
                                : res4jRequestNotPermittedMessage(circuitBreaker);
                        replyEx = errorHandlingUtils.createDnpError(
                                new ServiceTemporaryUnavailableException(msg, ex),
                                request,
                                eventTopic);
                    } else if (ex instanceof TooManyRequestsException) {
                        // Increment the too many requests count metric,
                        // once for the entire container and once for the app module
                        ContainerMetricRegistry.getInstance().counter(METRIC_EVENT_TOO_MANY_REQUESTS).increment();
                        metricRegistry.counter(METRIC_EVENT_TOO_MANY_REQUESTS).increment();

                        // Create reply exception
                        replyEx = errorHandlingUtils.createDnpError(
                                (TooManyRequestsException) ex,
                                request,
                                eventTopic);
                    } else {
                        replyEx = ex;
                    }
                    return replyOnFailure(request, defaultLogger, replyEx, topic, replyTopic);
                });
    }

    private Completable rateLimitRequest(HeadersInternalRequestHeaderV2 headers, String topic) {
        String companyId = headers.getContextualOwner();
        return buildContext(headers, topic).flatMapSingle(ctx -> {
            if (ENABLE_RATE_LIMITING) {
                if (ctx instanceof DnpContextRx) {
                    DnpContextRx contextRx = (DnpContextRx) ctx;
                    return FeatureToggleClient.checkRx(FF_RATE_LIMIT, FF_RATE_LIMIT_DEFAULT, contextRx)
                            .doOnSuccess(limit -> contextRx.log().debug("Event rate limiting enabled? {}", limit));
                } else if (ctx instanceof DnpContextJs) {
                    DnpContextRx contextRx = ((DnpContextJs) ctx).contextRx();
                    return FeatureToggleClient.checkRx(FF_RATE_LIMIT, FF_RATE_LIMIT_DEFAULT, contextRx)
                            .doOnSuccess(limit -> contextRx.log().debug("Event rate limiting enabled? {}", limit));
                } else if (ctx instanceof DnpContext) {
                    DnpContext context = (DnpContext) ctx;
                    return Single.fromCallable(() ->
                            FeatureToggleClient.check(FF_RATE_LIMIT, FF_RATE_LIMIT_DEFAULT, context))
                            .doOnSuccess(limit -> context.log().debug("Event rate limiting enabled? {}", limit));
                } else {
                    return Single.just(false);
                }
            } else {
                return Single.just(false);
            }
        }).flatMapCompletable(limit -> limit
                ? rateLimitClient.tryConsumeAll(defaultLogger, moduleContext.getApplicationId(), companyId, topic)
                : Completable.complete());

        // In https://tracelink.jira.com/browse/TL-45706 change this entire method to simply be
        //return ENABLE_RATE_LIMITING
        //        ? rateLimitClient.tryConsumeAll(defaultLogger, moduleContext.getApplicationId(), companyId, topic)
        //        : Completable.complete());
    }

    private Completable processEvent(Message<String> request, String topic, String replyTopic) {
        Timer.Sample sample = Timer.start();

        AtomicReference<ProcessEventOperationInformation> operationInfoRef = new AtomicReference<>();
        AtomicReference<TLOperation> operationRef = new AtomicReference<>();
        AtomicReference<Boolean> tracingEnabledRef = new AtomicReference<>(false);

        String processingId = DnpUtils.uuid();
        Maybe<DnpIntermediateRequest<String>> extractedRequest = extractHeadersAndBuildContext(request, topic);
        return extractedRequest
                .onErrorResumeNext(
                        (Function<? super Throwable,
                                ? extends MaybeSource<? extends DnpIntermediateRequest<String>>>) e ->
                                failedExtraction(request, topic, e))
                .toSingle()
                // Initiate event processing span immediately after the request is deserialized
                .doOnSuccess(im -> {
                    boolean tracingEnabledForRequest = isTracingEnabledForRequest(im);
                    if (isTracingFFEnabled(im.context()) || tracingEnabledForRequest) {
                        tracingEnabledRef.set(true);
                        operationInfoRef.set(buildSpanOperationInfo(im, processingId, topic));
                        initiateSpan(operationInfoRef.get(), tracingEnabledForRequest)
                                .onSuccess(operationRef::set);
                    }
                })
                .flatMap(im -> resolveS3PayloadIfNeeded(im, topic))
                .flatMap(im -> validateRequest(im, topic))
                .flatMap(im -> invokeHandler(im, topic, replyTopic))
                .flatMap(im -> createAndValidateResponse(im, replyTopic))
                .flatMapCompletable(this::replyOnSuccess)
                .doOnEvent(ex -> {
                    if (operationRef.get() != null) {
                        endSpan(operationRef.get(), operationInfoRef.get(), ex);
                    }
                    sample.stop(getEventTimer(METRIC_EVENT_PROCESS_PREFIX, topic, ex));
                });
    }

    private boolean isTracingFFEnabled(TLContext ctx) {
        boolean tracingEnabled = false;
        if (ctx instanceof DnpContextRx) {
            DnpContextRx dnpContextRx = (DnpContextRx) ctx;
            tracingEnabled = FeatureToggleClient.check(FF_EVENT_TRACING, FF_EVENT_TRACING_DEFAULT, dnpContextRx);
        } else if (ctx instanceof DnpContextJs) {
            DnpContextRx dnpContextRx = ((DnpContextJs) ctx).contextRx();
            tracingEnabled = FeatureToggleClient.check(FF_EVENT_TRACING, FF_EVENT_TRACING_DEFAULT, dnpContextRx);
        } else if (ctx instanceof DnpContext) {
            DnpContext dnpContext = (DnpContext) ctx;
            tracingEnabled = FeatureToggleClient.check(FF_EVENT_TRACING, FF_EVENT_TRACING_DEFAULT, dnpContext);
        }
        defaultLogger.debug("Tracing Enabled: " + tracingEnabled);
        return tracingEnabled;
    }

    private boolean isTracingEnabledForRequest(DnpIntermediateRequest<String> intermediateRequest) {
        // Protect against potential null headers and null enableTracing value
        HeadersInternalRequestHeaderV2 headers = intermediateRequest.headers();
        if (headers == null) {
            return false;
        } else {
            return Boolean.TRUE.equals(headers.getEnableTracing());
        }
    }

    private Maybe<DnpIntermediateRequest<String>> extractHeadersAndBuildContext(Message<String> event, String topic) {
        Timer.Sample sample = Timer.start();
        return eventUtils.getHeadersFromEB(event)
                .flatMap(this::appendChildLicensePlate)
                .map(hdr -> CallStackUtils.pushEventToCallStack(moduleContext, createLogger(hdr), hdr))
                .doOnEvent((ign, ex) -> sample.stop(getEventTimer(METRIC_EVENT_HEADERS_PREFIX, topic, ex)))
                .flatMap(headerV2 -> createIntermediateRequest(event, headerV2, topic));
    }

    private Maybe<HeadersInternalRequestHeaderV2> appendChildLicensePlate(HeadersInternalRequestHeaderV2 header) {
        return Maybe.fromCallable(() -> {
            LogLicensePlate logLicensePlate = new LogLicensePlate(header.getLicensePlate());
            return header.withLicensePlate(logLicensePlate.generateChildLicensePlate());
        });
    }

    private Maybe<DnpIntermediateRequest<String>> createIntermediateRequest(Message<String> event,
                                                                            HeadersInternalRequestHeaderV2 headers,
                                                                            String topic) {
        return Try.ofNullable(event)
                .map(Message::body)
                .onFailure(ex -> defaultLogger.error("Message has no body for topic: " + topic, ex))
                .mapException(ex -> new RuntimeException("Invalid event received: " + event.toString()))
                .toMaybe()
                .flatMap(payload -> buildContext(headers, topic).map(ctx -> Pair.of(ctx, payload)))
                .flatMap(pair -> doesTopicMatch(pair, event, topic))
                .flatMap(pair -> buildRequest(pair, headers, event));
    }

    protected abstract Maybe<TLContext> buildContext(HeadersInternalRequestHeaderV2 headers, ContextLogger logger);

    private Maybe<TLContext> buildContext(HeadersInternalRequestHeaderV2 headers, String topic) {
        ContextLogger logger = createLogger(headers);
        this.defaultLogger = createLogger(headers.getLicensePlate());
        Timer.Sample sample = Timer.start();
        return buildContext(headers, logger)
                .doOnEvent((ign, ex) -> sample.stop(getEventTimer(METRIC_EVENT_BUILD_CTX_PREFIX, topic, ex)));
    }

    private Maybe<Pair<TLContext, String>> doesTopicMatch(Pair<TLContext, String> contextPayload,
                                                          Message<String> event,
                                                          String topic) {
        return Try.ofNullable(contextPayload.getLeft().headers().event())
                .map(EventHeaders::eventTopic)
                .filter(eventTopic -> StringUtils.isNoneEmpty(eventTopic) && eventTopic.equals(topic))
                .map(x -> contextPayload)
                .recover(ex -> handleMismatchedTopic(contextPayload, event, topic))
                .toMaybe();
    }

    private Maybe<DnpIntermediateRequest<String>> buildRequest(Pair<TLContext, String> contextPayload,
                                                               HeadersInternalRequestHeaderV2 headers,
                                                               Message<String> event) {
        return Try.of(() -> DnpIntermediateRequest.<String>builder()
                        .withEvent(event)
                        .withHandlerContext(contextPayload.getLeft())
                        .withHeaders(headers)
                        .withPayload(contextPayload.getRight())
                        .build())
                .toMaybe();
    }

    private ProcessEventOperationInformation buildSpanOperationInfo(DnpIntermediateRequest<String> request,
                                                                    String processingId,
                                                                    String topic) {
        HeadersInternalRequestHeaderV2 headers = request.headers();
        return new ProcessEventOperationInformation()
                .withSpanOperationType(OperationInformation.SpanOperationType.PROCESS_EVENT)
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
                .withVertxHeaders(request.event().headers())
                .withInternalRequestHeaders(headers);
    }

    private Try<TLOperation> initiateSpan(ProcessEventOperationInformation processEventOperationInformation,
                                          Boolean enableTracingForRequest) {
        Try<TLOperation> operation;
        if (enableTracingForRequest) {
            operation = openTelemetryClient.receiveRequest(processEventOperationInformation, TracingPolicy.ALWAYS);
        } else {
            operation = openTelemetryClient.receiveRequest(processEventOperationInformation, TracingPolicy.PROPAGATE);
        }
        TracingPolicy tracingPolicy = Optional.ofNullable(enableTracingForRequest)
                .map(enable -> enable ? TracingPolicy.ALWAYS : TracingPolicy.PROPAGATE)
                .orElse(TracingPolicy.PROPAGATE);
        return operation
                .recover(ex -> {
                    defaultLogger.warn("Failed to initiate span. Proceeding with request processing.", ex);
                    return null;
                });
    }

    private Try<Void> endSpan(TLOperation operation,
                              ProcessEventOperationInformation processEventOperationInformation,
                              Throwable exception) {
        return openTelemetryClient.sendResponse(operation, processEventOperationInformation, exception)
                .recover(ex -> {
                    defaultLogger.warn("Failed to end span. Proceeding with request processing.", ex);
                    return null;
                });
    }

    protected Single<DnpIntermediateRequest<V>> buildResponse(DnpIntermediateRequest<String> input, V payload) {
        return Single.fromCallable(() -> DnpIntermediateRequest.<V>builder()
                .withEvent(input.event())
                .withHandlerContext(input.context())
                .withHeaders(input.headers())
                .withPayload(payload)
                .build());
    }

    private Pair<TLContext, String> handleMismatchedTopic(Pair<TLContext, String> contextPayload,
                                                          Message<String> event,
                                                          String topic) throws HandlerException {
        throw Optional.ofNullable(contextPayload.getLeft().headers().event())
                .map(EventHeaders::eventTopic)
                .filter(StringUtils::isNotEmpty)
                .map(eventTopic -> {
                    String errMsg = className + " can not handle event '" + eventTopic + "': Failed to match topic: "
                            + topic;
                    contextPayload.getLeft().log().warn(errMsg);
                    return exceptionUtils.createDnpError(new BadRequestException(errMsg), event, topic);
                })
                .orElseGet(() -> {
                    String errMsg = className + "cannot handle event with no type";
                    contextPayload.getLeft().log().warn(errMsg);
                    return exceptionUtils.createDnpError(new BadRequestException(errMsg), event, topic);
                });
    }

    private Single<DnpIntermediateRequest<String>> resolveS3PayloadIfNeeded(DnpIntermediateRequest<String> input,
                                                                            String topic) {
        var log = input.context().log();
        return retrieveBodyFromS3IfNecessary(input.context(), input.payload())
                .flatMap(payload ->
                        buildRequest(Pair.of(input.context(), payload), input.headers(), input.event()).toSingle())
                .onErrorResumeNext(ex -> {
                    String msg = "Failed to retrieve large message body";
                    log.error(msg, ex);
                    return Single.error(exceptionUtils.createDnpError(
                            new InternalServerErrorException(msg, ex), input.event(), topic));
                });
    }

    private Single<String> retrieveBodyFromS3IfNecessary(TLContext context, String payload) {
        // return messageHelper.retrieveBodyFromS3IfNecessary(jsonMessage, requestClazz);
        return Single.just(payload);
    }

    private Single<DnpIntermediateRequest<String>> eventValidation(DnpIntermediateRequest<String> input, String topic) {
        String appName = Optional.ofNullable(input.context().headers().event())
                .map(EventHeaders::appName)
                .orElse("??");
        return eventUtils.validateJson(vertx, appName, input.payload(), topic, input.context().log())
                .toSingleDefault(input)
                .onErrorResumeNext(ex -> Single.error(exceptionUtils
                        .createDnpError(new BadRequestException(ex.getMessage()), input.event(), topic)));
    }

    private Single<DnpIntermediateRequest<V>> invokeHandler(DnpIntermediateRequest<String> input,
                                                            String topic, String replyTopic) {

        return Single.just(input)
                .flatMap(in ->
                        handleEventBase(in, JacksonCodec.decodeValue(in.payload(), requestClass), topic, replyTopic)
                                .onErrorResumeNext(err -> handleException(in, err, topic)));
    }

    private Single<DnpIntermediateRequest<V>> handleEventBase(DnpIntermediateRequest<String> input, T request,
                                                              String topic, String replyTopic) {

        return Single.just(input)
                .observeOn(Schedulers.io())
                .doOnSuccess(in -> logRequest(in.context().log(), topic, request))
                .flatMap(in -> {
                    long startTime = System.currentTimeMillis();
                    Timer.Sample sample = Timer.start();
                    return handleEvent(in, request, topic)
                            .doOnEvent((ign, ex) -> sample.stop(getEventTimer(METRIC_EVENT_HANDLE_PREFIX, topic, ex)))
                            .doOnSuccess(req -> {
                                logResponse(input.context().log(), topic, replyTopic, startTime, req.payload());
                                handleEventSuccess.increment();
                            })
                            .doOnError(ex -> {
                                logResponse(input.context().log(), topic, startTime, ex);
                                handleEventFailed.increment();
                            });
                });
    }

    protected abstract Single<DnpIntermediateRequest<V>> handleEvent(DnpIntermediateRequest<String> input,
                                                                     T request,
                                                                     String topic);

    protected Single<DnpIntermediateRequest<V>> handleException(DnpIntermediateRequest<String> input,
                                                                Throwable err,
                                                                String topic) {
        long diff = System.currentTimeMillis() - input.createTime();
        circuitBreakerRegistry.getCircuitBreaker(topic).onError(diff, TimeUnit.MILLISECONDS, err);

        if (err instanceof TLDBServerBusyException) {
            DnpException dnpEx = new ServiceTemporaryUnavailableException("TLDB Server unavailable", err.getCause());
            return Single.error(exceptionUtils.createDnpError(dnpEx, input.event(), topic));
        } else if (err instanceof DnpException) {
            return Single.error(exceptionUtils.createDnpError((DnpException) err, input.event(), topic));
        } else if (err instanceof ReplyException) {
            var replyException = (ReplyException) err;
            switch (replyException.failureType()) {
                case TIMEOUT: {
                    var splitMsg = replyException.getMessage().split("\\. ");
                    var details = splitMsg[1].split(", repliedAddress: ");
                    var msg = String.format("[%s] %s", details[1], splitMsg[0]);
                    var errOut = new GatewayTimeoutException(msg);
                    return Single.error(exceptionUtils.createDnpError(errOut, input.event(), topic));
                }
                case NO_HANDLERS: {
                    var errOut = new NotFoundException(replyException.getMessage());
                    return Single.error(exceptionUtils.createDnpError(errOut, input.event(), topic));
                }
                case RECIPIENT_FAILURE:
                default:
                    return Single.error(exceptionUtils.createDnpError(new BadRequestException(err.getMessage(),
                            err), input.event(), topic));
            }
        } else if (err instanceof TimeoutException) {
            return Single.error(exceptionUtils.createDnpError(new GatewayTimeoutException(err.getMessage(), err),
                    input.event(), topic));
        } else if (err instanceof TooManyRetriesException) {
            return Single.error(exceptionUtils.createDnpError(new ServiceTemporaryUnavailableException(err.getMessage(),
                    err), input.event(), topic));
        } else {
            return Single.error(exceptionUtils.createDnpError(new BadRequestException(err.getMessage(),
                    err), input.event(), topic));
        }
    }

    private Single<DnpIntermediateRequest<String>> validateRequest(DnpIntermediateRequest<String> input, String topic) {
        return validateJson(input, topic)
                .onErrorResumeNext(ex ->
                        Single.error(exceptionUtils.createDnpError(
                                new SchemaValidationException(ex.getMessage()), input.event(), topic)));
    }

    private Single<Pair<DeliveryOptions, DnpIntermediateRequest<String>>> createAndValidateResponse(
            DnpIntermediateRequest<V> input,
            String replyTopic) {
        Timer.Sample sample = Timer.start();
        return Single.just(input)
                .doOnSuccess(in ->
                        CallStackUtils.popEventFromCallStack(moduleContext, in.context().log(), in.headers()))
                .map(in -> createSuccessMessage(in, replyTopic))
                .flatMap(responsePair -> this.validateResponse(input, replyTopic, responsePair))
                .doOnEvent((ign, ex) -> sample.stop(
                        getEventTimer(METRIC_EVENT_RESPONSE_PREFIX, input.headers().getEventName(), ex)));
    }

    private Single<Pair<DeliveryOptions, DnpIntermediateRequest<String>>> validateResponse(
            DnpIntermediateRequest<V> originalResponse,
            String replyTopic,
            Pair<DeliveryOptions, String> responsePair) {
        String translatedPayload = getAnnotationInformation()
                .map(TLHandler::disableTranslation).orElse(false) ? responsePair.getRight()
                : eventUtils.translatePayload(responsePair.getRight(), originalResponse.context());
        return Single.just(
                        DnpIntermediateRequest.<String>builder()
                                .withEvent(originalResponse.event())
                                .withHandlerContext(originalResponse.context())
                                .withHeaders(originalResponse.headers())
                                .withPayload(translatedPayload)
                                .build())
//                .flatMap(responseWithString -> validateJson(responseWithString, replyTopic))
                .onErrorResumeNext(ex ->
                        Single.error(exceptionUtils.createDnpError(
                                new SchemaValidationException("Bad response. Verify the event logic "
                                        + "and ensure that the response it returns has the right format "
                                        + ex.getMessage()),
                                originalResponse.event(),
                                replyTopic)))
                .map(resp -> Pair.of(responsePair.getLeft(), resp));
    }

    private Single<DnpIntermediateRequest<String>> validateJson(DnpIntermediateRequest<String> input, String topic) {
        String appName = Optional.ofNullable(input.context().headers().event())
                .map(EventHeaders::appName)
                .orElse("??");

        return eventUtils.validateJson(vertx, appName, input.payload(), topic, input.context().log())
                .toSingleDefault(input);
    }

    /**
     * Helper method to call when the EventProcessor has a successful response
     * This method replies the response on the event bus
     *
     * @param resultPair IntermediateRequest with all result info
     * @return Completable
     */
    private Completable replyOnSuccess(Pair<DeliveryOptions, DnpIntermediateRequest<String>> resultPair) {
        return Completable.fromAction(() ->
                        resultPair.getRight().event().reply(resultPair.getRight().payload(), resultPair.getLeft()))
                .doOnError(ex -> resultPair.getRight().context().log().error(
                        "Failed to reply for topic: " + resultPair.getRight().event().address(), ex))
                .onErrorComplete();
    }

    private Pair<DeliveryOptions, String> createSuccessMessage(DnpIntermediateRequest<V> input, String replyTopic) {
        EventHeaders eventHeaders = input.context().headers().event();
        HeadersInternalResponseHeaderV2 responseHeaderV1 = new HeadersInternalResponseHeaderV2();
        HeaderContextV2 contextV1 = new HeaderContextV2();
        contextV1.withEventId(uuid())
                .withOwnerId(eventHeaders.ownerId())
                .withPublisher(eventHeaders.publisher())
                .withTimestamp(new Date().getTime());

        responseHeaderV1.withIsErr(false)
                .withEventName(replyTopic)
                .withContext(contextV1)
                .withLicensePlate(eventHeaders.licensePlate())
                .withLocalizationCode(eventHeaders.localizationCode())
                .withOwnerId(eventHeaders.ownerId())
                .withProcessNetworkId(eventHeaders.processNetworkId())
                .withPartnerNetworkNodeId(eventHeaders.partnerNetworkNodeId())
                .withBusinessObjectTypeId(eventHeaders.businessObjectTypeId())
                .withContextualOwner(eventHeaders.contextualOwner());

        DeliveryOptions options = new DeliveryOptions();
        options.addHeader("headerJson", Json.encode(responseHeaderV1));

        return Pair.of(options, Json.encode(input.payload()));
    }

    private String res4jCallNotPermittedMessage(TLCircuitBreaker circuitBreaker) {
        return String.format("The %s service is unavailable at this time. "
                        + "Please try again later. Open circuit breakers %s",
                moduleContext.getApplicationName(), circuitBreaker.getFailureReasons());
    }

    private String res4jRequestNotPermittedMessage(TLCircuitBreaker circuitBreaker) {
        return String.format("The %s service is unavailable at this time. "
                        + "Please try again later. Rate limiters are in effect %s",
                moduleContext.getApplicationName(), circuitBreaker.getFailureReasons());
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

    private void logRequest(ContextLogger logger, String topic, T request) {
        setBusinessContextLog(logger, topic, request);
        logger.info("handleEvent enter [{}] blocking?={}", topic, (this instanceof DnpEventProcessor));
    }

    private void logResponse(ContextLogger logger, String topic, String replyTopic, long startTime, V response) {
        long diff = System.currentTimeMillis() - startTime;
        setBusinessContextLog(logger, replyTopic, response);
        logger.info("handleEvent exit [{}] success, took {} ms", topic, diff);
        logger.clearBusinessContext();
    }

    private void logResponse(ContextLogger logger, String topic, long startTime, Throwable ex) {
        long diff = System.currentTimeMillis() - startTime;
        logger.error("handleEvent exit [" + topic + "] error, took " + diff + " ms", ex);
        logger.clearBusinessContext();
    }

    protected Single<Boolean> toForbiddenExceptionIfDenied(boolean verificationResult) {
        return PolicyVerifyUtils.toForbiddenExceptionIfDenied(
                verificationResult, moduleContext.getApplicationName(), this.getInput(), true);
    }

    protected Timer getEventTimer(String prefix, String topic, Throwable ex) {
        Map<String, String> tags = Map.of(
                "topic", topic,
                "isSuccess", String.valueOf(Objects.isNull(ex)));
        return metricRegistry.timer(prefix + topicNameForMetric, tags);
    }
}
