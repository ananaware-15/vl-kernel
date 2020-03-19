package com.tracelink.dnp.sdk.events;

import com.google.common.collect.Lists;
import com.google.common.collect.Maps;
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
import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.api.exceptions.BadRequestException;
import com.tracelink.dnp.api.exceptions.DnpException;
import com.tracelink.dnp.api.exceptions.HttpCodedException;
import com.tracelink.dnp.api.exceptions.InternalServerErrorException;
import com.tracelink.dnp.pojos.headers.HeaderContextV2;
import com.tracelink.dnp.pojos.headers.internalrequestheaderv2.HeadersInternalRequestHeaderV2;
import com.tracelink.dnp.pojos.headers.internalresponseheaderv2.HeadersInternalResponseHeaderV2;
import com.tracelink.dnp.sdk.annotations.AnnotationProcessor;
import com.tracelink.dnp.sdk.context.DefaultContext;
import com.tracelink.dnp.sdk.database.worldview.WorldviewClientsCache;
import com.tracelink.dnp.sdk.events.impl.HandlerReturn;
import com.tracelink.dnp.sdk.events.impl.IntermediateRequest;
import com.tracelink.dnp.sdk.exceptions.HandlerException;
import com.tracelink.dnp.sdk.logging.ContextKeys;
import com.tracelink.dnp.sdk.utils.EventUtils;
import com.tracelink.dnp.sdk.utils.PropertiesUtils;
import com.tracelink.dnp.sdk.utils.TypeReferenceWrapper;
import com.tracelink.dnp.sdk.utils.Utils;
import com.tracelink.dnp.utils.ConfigHelper;
import com.tracelink.dnp.utils.RxUtils;
import com.tracelink.dnp.utils.functional.Try;
import io.reactivex.Completable;
import io.reactivex.Single;
import io.reactivex.disposables.Disposable;
import io.vertx.core.eventbus.DeliveryOptions;
import io.vertx.core.json.Json;
import io.vertx.core.json.jackson.JacksonCodec;
import io.vertx.reactivex.core.Vertx;
import io.vertx.reactivex.core.eventbus.EventBus;
import io.vertx.reactivex.core.eventbus.Message;
import io.vertx.reactivex.core.eventbus.MessageConsumer;
import org.apache.commons.lang3.StringUtils;
import org.apache.commons.lang3.tuple.Pair;

import javax.annotation.Nonnull;
import java.util.Date;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.UUID;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.atomic.AtomicReference;
import java.util.stream.Collectors;

import static java.lang.String.format;
import static java.util.Objects.nonNull;
import static org.apache.commons.lang3.StringUtils.splitByWholeSeparatorPreserveAllTokens;

@SuppressWarnings("unused")
public class TLEventProcessor<T extends TLObject, V extends TLObject> {
    
    TLEventHandler<T, V> handler;
    TLEventHandlerReactive<T, V> handlerReactive;
    boolean useReactive = false;
    TypeReferenceWrapper<T> requestClass;
    TypeReferenceWrapper<V> responseClass;
    private String className;
    private Vertx vertx;
    private EventBus eventBus;
    private Disposable consumerDisposable;
    private ContextLogger defaultLogger;

    public Completable unregister() {
        return Completable.fromAction(() -> this.consumerDisposable.dispose());
    }

    public String getPrefix() {
        return prefix;
    }

    String prefix;
    private PropertiesUtils propertiesUtils = new PropertiesUtils();
    private final WorldviewClientsCache wvClients;
    protected final ExecutorService threadPool;
    private Map<String, Object> moduleConfigMap;
    private EventUtils eventUtils;
    private BusinessContextConfiguration businessContextCfg;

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
     * @param vertx           - vertx context
     * @param moduleConfigMap - Configuration settings at the module level
     */

    TLEventProcessor(Vertx vertx, ExecutorService threadPool,
            Map<String, Object> moduleConfigMap, String licensePlate) {
        this.vertx = vertx;
        this.threadPool = threadPool;
        this.className = getClass().getSimpleName();
        this.wvClients = WorldviewClientsCache.getInstance();
        this.eventBus = vertx.eventBus();
        this.moduleConfigMap = Map.copyOf(moduleConfigMap);
        this.defaultLogger = createLogger(licensePlate);
        this.eventUtils = new EventUtils(vertx, defaultLogger);

        Map<String, Object> businessCtxCfgMap =
                ConfigHelper.getMap(moduleConfigMap, "logging", ContextKeys.BUSINESS_CONTEXT);

        businessContextCfg = com.tracelink.dnp.utils.parser.Json.convertValue(businessCtxCfgMap,
                BusinessContextConfiguration.class).getOrElseGet(ex -> {
                    defaultLogger.error("Failed to parse logging.businessContext config", ex);
                    return new BusinessContextConfiguration();
                });
    }

    TLEventProcessor(Vertx vertx, ExecutorService threadPool, String licensePlate) {
        this(vertx, threadPool, Maps.newHashMap(), licensePlate);
    }

    public static TLEventProcessorBuilder builder() {
        return new TLEventProcessorBuilder();
    }

    private Try<TLHandler> getAnnotationInformation() {
        Class<?> handlerClass;
        if (useReactive) {
            handlerClass = handlerReactive.getClass();
        } else {
            handlerClass = handler.getClass();
        }
        AnnotationProcessor annotationProcessor = new AnnotationProcessor(
                this.getClass().getClassLoader());
        return annotationProcessor.getAnnotation(handlerClass, TLHandler.class);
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

            final MessageConsumer<String> consumer;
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
                    .toObservable()
                    .flatMapCompletable(request -> processEvent(request, topic.get(), replyTopic.get()))
                    .subscribe(this::handleOnComplete,
                            ex -> logExceptionForConsumer(ex, consumer));
            defaultLogger.info(format("Registered event handler [%s]", topic.get()));
            return Try.success(consumer);
        }
    }

    /**
     * Helper method to process an event coming on the event bus
     *
     *
     * @param request Message Request which arrived to this consumer
     * @param topic topic
     * @param replyTopic reply topic
     * @return Completable
     */
    private Completable processEvent(Message<String> request, String topic, String replyTopic) {
        var extractedRequest = extractHeadersAndBuildContext(request, topic);
        if (extractedRequest.isFailure()) {
            defaultLogger.error("Error while extracting header information", extractedRequest.getCause());
            return Completable.error(extractedRequest.getCause());
        }

        return extractedRequest
                .toSingle()
                .doOnSuccess(x -> x.handlerContext().log().debug("Received message [{}][{}]",
                        request.headers().get("headerJson"),
                        request.body()))
                .flatMap((IntermediateRequest<String> intermediateRequest) ->
                        resolveS3PayloadIfNeeded(intermediateRequest, topic))
                .flatMap((IntermediateRequest<String> intermediateRequest) ->
                        eventValidation(intermediateRequest, topic))
                .flatMap((IntermediateRequest<String> intermediateRequest) ->
                        invokeHandler(intermediateRequest, topic))
                .flatMapCompletable(intermediateRequest ->
                        replyOnSuccess(intermediateRequest, replyTopic))
                .onErrorResumeNext(ex -> replyOnFailure(extractedRequest.get(), ex, topic, replyTopic));
    }

    private void logExceptionForConsumer(Throwable ex,
                                         MessageConsumer<String> consumer) {
        defaultLogger.error("Something went wrong with handler {"
                + consumer.address() + "}, Error: ", ex);
    }

    private void handleOnComplete() {
        defaultLogger.debug("Closing EventConsumer");
    }

    /**
     * Helper method to create failure response
     *
     * @param exception Exception raised
     * @return Pair of DeliveryOptions and Payload
     */
    private Pair<DeliveryOptions, String> createErrorMessage(Throwable exception, String topic, String replyTopic,
            ContextLogger log) {
        Try<HandlerException> handlerException = Try.fromOptional(Optional.ofNullable(exception))
                .filter(x -> x instanceof HandlerException)
                .map(HandlerException.class::cast)
                .onFailure(() -> {
                    log.error("Unknown event handling failure for topic [" + topic + "]",
                            exception);
                });

        HeadersInternalResponseHeaderV2 responseHeaderV1 = new HeadersInternalResponseHeaderV2();
        HeaderContextV2 contextV1 = new HeaderContextV2();
        contextV1.withEventId(UUID.randomUUID().toString())
                .withOwnerId("")
                .withPublisher("")
                .withTimestamp(new Date().getTime());
        responseHeaderV1.withIsErr(true)
                .withExceptionName(handlerException
                        .map(HandlerException::getExceptionName)
                        .orElse(InternalServerErrorException.class.getSimpleName()))
                .withErrCode(handlerException
                        .map(HandlerException::getErrorCode)
                        .orElse(InternalServerErrorException.class.getSimpleName()))
                .withErrMsg(getErrorMessageFromException(handlerException, exception))
                .withEventName(replyTopic)
                .withContext(contextV1)
                .withLicensePlate(log.getLicensePlate())
                .withLocalizationCode("");

        DeliveryOptions options = new DeliveryOptions();
        options.addHeader("headerJson", Json.encode(responseHeaderV1));

        log.info("Replying with error response {}", Json.encodePrettily(responseHeaderV1));
        return Pair.of(options, "");
    }

    /**
     * Helper method to return error message from exception
     *
     * @param handlerException Handler Exception
     * @param exception        Throwable
     * @return String
     */
    private String getErrorMessageFromException(Try<HandlerException> handlerException,
                                                Throwable exception) {
        if (handlerException.isFailure() && exception != null) {
            return exception.getMessage();
        } else {
            return handlerException.map(HandlerException::getResponseMsg)
                    .recover(Throwable::getMessage)
                    .orElse("");
        }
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
                            + "Failed to match topic" ;
                    contextPayload.getLeft().log().warn(errMsg);
                    return createDnpError(new BadRequestException(errMsg), event, topic);
                })
                .orElse(
                        createDnpError(new BadRequestException(className + " can not handle event with no type."),
                                event, topic)
                );
    }

    private ContextLogger createLogger(String licensePlate) {
        return Utils.createLogger(vertx, "default", "startup", "prometheus",
                TLEventProcessor.class, licensePlate);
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
        return Utils.createLogger(vertx, dataspace, eventName, ownerId, loggerClazz, licensePlate);
    }

    private ContextLogger createLogger(HeadersInternalRequestHeaderV2 headers) {
        return createLogger(headers.getDataspace(), headers.getEventName(),
                headers.getContext().getOwnerId(), headers.getLicensePlate());
    }

    private Context buildContext(HeadersInternalRequestHeaderV2 headers) {
        ContextLogger logger = createLogger(headers);
        var defaultClients = eventUtils.createClients(headers, wvClients, logger);
        this.defaultLogger = createLogger(headers.getLicensePlate());
        return DefaultContext.builder()
                .withClients(defaultClients)
                .withEventHeaders(headers)
                .withVertx(vertx)
                .withConfiguration(moduleConfigMap)
                .withLogger(logger)
                .build();
    }

    /**
     * Method which creates IntermediateRequest from Message event
     *
     * @param event   Message
     * @param headers Message headers
     * @return Single of IntermediateRequest
     */
    private Try<IntermediateRequest<String>> createIntermediateRequest(Message<String> event,
                                                                       HeadersInternalRequestHeaderV2 headers,
                                                                       String topic) {
        // Sanitize input and get body
        return Try.ofNullable(event)
                .map(Message::body)
                .onFailure(e -> defaultLogger.error("Message has no body for topic: " + topic + " error", e))
                .mapException(e -> new RuntimeException("Invalid event received: " + event.toString()))
                .map(payload -> Pair.of(buildContext(headers), payload))
                .flatMap(pair -> doesTopicMatch(pair, event, topic))
                .flatMap(pair -> buildRequest(event, pair));
    }

    private Try<IntermediateRequest<String>> buildRequest(Message<String> event,
            Pair<Context, String> contextPayload) {
        return Try.of(() -> IntermediateRequest.<String>builder()
                .withEvent(event)
                .withHandlerContext(contextPayload.getLeft())
                .withPayload(contextPayload.getRight())
                .build());
    }

    private Single<IntermediateRequest<V>> buildRequest(Message<String> event, Context context, V payload) {
        return Single.fromCallable(() -> IntermediateRequest.<V>builder()
                .withEvent(event)
                .withHandlerContext(context)
                .withPayload(payload)
                .build());
    }

    private Try<IntermediateRequest<String>> extractHeadersAndBuildContext(Message<String> event, String topic) {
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
                    return Single.error(createDnpError(new InternalServerErrorException(e.getMessage(), e),
                            input.event(), topic));
                });
    }

    /**
     * Method to validate event
     *
     * @param input Intermediate Request
     * @return Single of Intermediate Request
     */
    private Single<IntermediateRequest<String>> eventValidation(IntermediateRequest<String> input, String topic) {
        String appName = splitByWholeSeparatorPreserveAllTokens(topic, ":")[0];
        return Single.just(Optional.ofNullable(input))
                .flatMap(t -> {
                    if (t.isPresent()) {
                        return Single.just(t.get().payload());
                    } else {
                        return Single.error(new NullPointerException("Invalid input received"));
                    }
                })
                .flatMap(json -> eventUtils.validateJson(appName, json, topic, input.handlerContext().log())
                        .mapException(ex -> createDnpError(new BadRequestException(ex.getMessage(), ex), input.event(),
                                topic))
                        .map(ignore -> input)
                        .toSingle());

    }


    private HandlerException handleException(Throwable exception, Message<String> event, String topic) {
        if (exception instanceof HttpCodedException) {
            HttpCodedException hce = (HttpCodedException) exception;
            if (hce.getCause() != null) {
                return createError(hce.getErrorCode(), hce.getCause(), event, topic);
            } else {
                return createErrorNoStackTrace(hce.getErrorCode(), hce.getErrorMessage(), event, topic);
            }
        } else if (exception instanceof HandlerException) {
            return (HandlerException) exception;
        } else if (exception instanceof DnpException) {
            DnpException hce = (DnpException) exception;
            return createDnpError(hce, event, topic);
        } else {
            return createDnpError(new InternalServerErrorException(exception.getMessage(), exception), event, topic);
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
        return Single.fromCallable(() -> handler.processEvent(input.handlerContext(), request))
                .flatMap(payload -> buildRequest(input.event(), input.handlerContext(), payload))
                .onErrorResumeNext(e -> Single.error(handleException(e, input.event(), topic)))
                .blockingGet();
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
        return RxUtils.rxBlocking(() -> handleNonRxEvent(input, request, topic), threadPool);
    }

    /**
     * Helper method to handle event by reactive event handler
     *
     * @param input   IntermediateRequest
     * @param request Message request
     * @return Single of Intermediate Request
     */
    private Single<IntermediateRequest<V>> handleRxEvent(IntermediateRequest<String> input,
                                                         T request) {
        return handlerReactive.processEvent(input.handlerContext(), request)
                .flatMap(payload -> buildRequest(input.event(), input.handlerContext(), payload));
    }

    private Single<IntermediateRequest<V>> handleEvent(IntermediateRequest<String> input,
                                                       T request, String topic) {

        ContextLogger logger = input.handlerContext().log();
        logRequest(logger, topic, request);

        Single<IntermediateRequest<V>> result;
        if (useReactive) {
            result = handleRxEvent(input, request);
        } else {
            result = handleBlocking(input, request, topic);
        }

        return result
                .doOnSuccess(req -> logResponse(logger, topic, req.payload()))
                .doOnError(ex -> logResponse(logger, topic, ex))
                .doFinally(() -> clearBusinessContextLog(logger));
    }

    private Single<IntermediateRequest<V>> invokeHandler(
            IntermediateRequest<String> input, String topic) {

        var log = input.handlerContext().log();
        return handleEvent(input, JacksonCodec.decodeValue(input.payload(), requestClass), topic)
                .onErrorResumeNext(err -> {
                    // TODO Backward Compatibility for Edison 2 need to remove this in Edison 3,
                    System.out.println("err Class : " + err);
                    if (err instanceof HttpCodedException) {
                        return Single.error(createError((HttpCodedException) err,
                                input.event(), topic));
                    } else if (err instanceof DnpException) {
                        return Single.error(createDnpError((DnpException) err,
                                input.event(), topic));
                    } else {
                        return Single.error(
                                createDnpError(new BadRequestException(err.getMessage(), err), input.event(), topic));
                    }
                });
    }

    @Deprecated
    private HandlerException createError(@Nonnull String errorCode,
                                         @Nonnull Throwable exception,
                                         @Nonnull Message<String> event,
                                         String topic) {
        HandlerReturn data = createErrorReturn(errorCode, exception, event, topic)
                .getOrElseGet(e -> new HandlerReturn(event, topic, Lists.newArrayList(e, exception),
                        e.getMessage(), InternalServerErrorException.class.getSimpleName()));
        return new HandlerException(data);
    }

    // TODO Backward Compatibility for Edison 2 need to remove this in Edison 3,
    @Deprecated
    private HandlerException createError(@Nonnull HttpCodedException exception,
                                         @Nonnull Message<String> event,
                                         String topic) {
        return createError(exception.getErrorCode(), exception, event, topic);
    }

    private HandlerException createDnpError(@Nonnull DnpException exception,
                                         @Nonnull Message<String> event,
                                         String topic) {
        HandlerReturn data = createDnpErrorReturn(exception, event, topic)
                .getOrElseGet(e -> new HandlerReturn(event, topic, Lists.newArrayList(e, exception),
                        e.getMessage(), InternalServerErrorException.class.getSimpleName()));
        return new HandlerException(data);
    }

    @Deprecated
    private Try<HandlerReturn> createErrorReturn(@Nonnull String errorCode,
                                                 @Nonnull Throwable exception,
                                                 @Nonnull Message<String> event,
                                                 String topic) {
        Try<Message<String>> nullCheck = Try.of(() -> errorCode)
                .filter(Objects::nonNull)
                .mapTry(() -> exception)
                .filter(Objects::nonNull)
                .mapTry(() -> event)
                .filter(Objects::nonNull);

        if (nullCheck.isFailure()) {
            return Try.failure(new IllegalArgumentException("Failed to generate error message, "
                    + "cannot have null arguments"));
        }

        return Try.of(() -> new HandlerReturn(event, topic, Lists.newArrayList(exception),
                exception.getMessage(), errorCode));
    }

    private Try<HandlerReturn> createDnpErrorReturn(@Nonnull DnpException exception,
                                                    @Nonnull Message<String> event,
                                                    String topic) {
        Try<Message<String>> nullCheck = Try.of(() -> exception)
                .filter(Objects::nonNull)
                .mapTry(() -> event)
                .filter(Objects::nonNull);
        if (nullCheck.isFailure()) {
            return Try.failure(new IllegalArgumentException("Failed to generate error message, "
                    + "cannot have null arguments"));
        }
        return Try.of(() -> new HandlerReturn(event, topic, Lists.newArrayList(exception),
                exception.getMessage(), exception));
    }

    private Try<HandlerReturn> createErrorReturnNoStack(@Nonnull String errorCode,
                                                        @Nonnull String message,
                                                        @Nonnull Message<String> event,
                                                        String topic) {
        Try<String> nullCheck = Try.of(() -> errorCode)
                .filter(Objects::nonNull)
                .mapTry(() -> event)
                .filter(Objects::nonNull)
                .mapTry(e -> message)
                .filter(Objects::nonNull);

        if (nullCheck.isFailure()) {
            return Try.failure(new IllegalArgumentException("Failed to generate error message, "
                    + "cannot have null arguments"));
        }

        return Try
                .of(() -> new HandlerReturn(event, topic, Lists.newArrayList(), message,
                        errorCode));
    }

    private HandlerException createErrorNoStackTrace(String errorCode, String message,
                                                     Message<String> event, String topic) {
        HandlerReturn data = createErrorReturnNoStack(errorCode, message, event, topic)
                .getOrElseGet(e -> new HandlerReturn(event, topic, Lists.newArrayList(e),
                        e.getMessage(), InternalServerErrorException.class.getSimpleName()));

        return new HandlerException(data);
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
    private Completable replyOnFailure(IntermediateRequest<String> input, Throwable replyException,
                                       String topic, String replyTopic) {
        return Single.just(createErrorMessage(replyException, topic, replyTopic, input.handlerContext().log()))
                .flatMapCompletable(msg ->
                        Completable.fromAction(() -> input.event().reply(msg.getRight(), msg.getLeft())))
                .doOnError(ex ->
                        input.handlerContext().log().error("Failed to reply for topic: "
                                + input.event().address(), ex))
                .onErrorComplete();
    }

    private Try<Pair<Context, String>> doesTopicMatch(Pair<Context, String> contextPayload,
                                                      Message<String> event,
                                                      String topic) {
        return Try.ofNullable(contextPayload.getLeft().eventHeaders())
                .map(EventHeaders::eventTopic)
                .filter(messageType -> StringUtils.isNotEmpty(messageType) && messageType
                        .equals(topic))
                .map(x -> contextPayload)
                .recover(e -> handleMismatchedTopic(contextPayload, event, topic));
    }

    private Single<String> retrieveBodyFromS3IfNecessary(Context eventContext, String payload) {
        // return messageHelper.retrieveBodyFromS3IfNecessary(jsonMessage, requestClazz);
        return Single.just(payload);
    }

    private void logRequest(ContextLogger logger, String topic, T request) {
        setBusinessContextLog(logger, requestClass, request);
        logger.info("handleEvent enter [{}] blocking?={}", topic, !useReactive);
    }

    private void logResponse(ContextLogger logger, String topic, V response) {
        setBusinessContextLog(logger, responseClass, response);
        logger.info("handleEvent exit [{}] success", topic);
    }

    private void logResponse(ContextLogger logger, String topic, Throwable ex) {
        logger.info("handleEvent exit [{}] error [{}]", topic, ex.getLocalizedMessage());
    }

    private void setBusinessContextLog(ContextLogger logger, TypeReferenceWrapper<?> type, Object payload) {
        List<BusinessContextConfiguration.Rule> logConfig = getLogConfig(type);
        if (!logConfig.isEmpty()) {
            DocumentContext context = PARSE_CONTEXT.parse(Json.encode(payload));
            List<String> businessContext =
                    logConfig.stream()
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
     * Get the class SimpleName without the trailing version marker.
     */
    private List<BusinessContextConfiguration.Rule> getLogConfig(TypeReferenceWrapper<?> type) {
        String[] parts = type.getType().getTypeName().split("\\.");
        String className = parts[parts.length - 1].replaceAll("^(.*)(V\\d)$", "$1");
        return businessContextCfg.getOrDefault(className, Lists.newArrayList());
    }
}
