package com.tracelink.dnp.sdk.events;

import com.github.fge.jsonschema.core.exceptions.ProcessingException;
import com.google.common.base.Strings;
import com.google.common.collect.Lists;
import com.google.common.collect.Maps;
import com.tracelink.dnp.api.TLEventHandler;
import com.tracelink.dnp.api.TLEventHandlerReactive;
import com.tracelink.dnp.api.TLObject;
import com.tracelink.dnp.api.annotation.TLHandler;
import com.tracelink.dnp.api.context.Context;
import com.tracelink.dnp.api.context.EventHeaders;
import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.api.exceptions.HandlerErrorCode;
import com.tracelink.dnp.api.exceptions.HttpCodedException;
import com.tracelink.dnp.pojos.headers.HeaderContextV2;
import com.tracelink.dnp.pojos.headers.internalrequestheaderv2.HeadersInternalRequestHeaderV2;
import com.tracelink.dnp.pojos.headers.internalresponseheaderv2.HeadersInternalResponseHeaderV2;
import com.tracelink.dnp.sdk.annotations.AnnotationProcessor;
import com.tracelink.dnp.sdk.authzclient.TLAuthzClient;
import com.tracelink.dnp.sdk.awsclient.TLAwsRegistry;
import com.tracelink.dnp.sdk.context.DefaultClients;
import com.tracelink.dnp.sdk.context.DefaultContext;
import com.tracelink.dnp.sdk.context.ModuleContext;
import com.tracelink.dnp.sdk.database.worldview.WorldviewClientsCache;
import com.tracelink.dnp.sdk.events.client.TLEventClient;
import com.tracelink.dnp.sdk.events.impl.HandlerReturn;
import com.tracelink.dnp.sdk.events.impl.IntermediateRequest;
import com.tracelink.dnp.sdk.exceptions.HandlerException;
import com.tracelink.dnp.sdk.logging.DnpLoggerFactory;
import com.tracelink.dnp.sdk.logging.DnpLoggerImpl;
import com.tracelink.dnp.sdk.prefixlookup.PrefixLookupRegistry;
import com.tracelink.dnp.sdk.utils.EventUtils;
import com.tracelink.dnp.sdk.utils.JsonSchemaManager;
import com.tracelink.dnp.sdk.utils.PropertiesUtils;
import com.tracelink.dnp.sdk.utils.TypeReferenceWrapper;
import com.tracelink.dnp.sdk.utils.Utils;
import com.tracelink.dnp.utils.RxUtils;
import com.tracelink.dnp.utils.functional.Try;
import com.tracelink.wv.common.model.tcp.DbConfig;
import io.reactivex.Completable;
import io.reactivex.Maybe;
import io.reactivex.Single;
import io.reactivex.disposables.Disposable;
import io.reactivex.schedulers.Schedulers;
import io.vertx.core.eventbus.DeliveryOptions;
import io.vertx.core.json.Json;
import io.vertx.core.json.JsonObject;
import io.vertx.core.json.jackson.JacksonCodec;
import io.vertx.core.logging.Logger;
import io.vertx.core.logging.LoggerFactory;
import io.vertx.reactivex.ContextScheduler;
import io.vertx.reactivex.core.RxHelper;
import io.vertx.reactivex.core.Vertx;
import io.vertx.reactivex.core.eventbus.EventBus;
import io.vertx.reactivex.core.eventbus.Message;
import io.vertx.reactivex.core.eventbus.MessageConsumer;
import org.apache.commons.lang3.StringUtils;
import org.apache.commons.lang3.tuple.Pair;

import javax.annotation.Nonnull;
import java.util.Date;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.UUID;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.atomic.AtomicReference;

import static com.tracelink.dnp.sdk.context.ModuleContext.getModuleContext;
import static java.lang.String.format;
import static java.util.Objects.nonNull;
import static org.apache.commons.lang3.StringUtils.splitByWholeSeparatorPreserveAllTokens;

public class TLEventProcessor<T extends TLObject, V extends TLObject> {

    public static final String TRANSPORT_SUCCESS_CODE_200 = HandlerErrorCode._200_OK.toString();
    public static final String TRANSPORT_ERROR_CODE_400 = HandlerErrorCode._400_BAD_REQUEST
            .toString();
    public static final String TRANSPORT_ERROR_CODE_401 = HandlerErrorCode._401_ACCESS_DENIED
            .toString();
    public static final String TRANSPORT_ERROR_CODE_403 = HandlerErrorCode._403_FORBIDDEN
            .toString();
    public static final String TRANSPORT_ERROR_CODE_404 = HandlerErrorCode._404_NOT_FOUND
            .toString();
    public static final String TRANSPORT_ERROR_CODE_500 = HandlerErrorCode._500_INTERNAL_SERVER_ERROR
            .toString();
    public static final String TRANSPORT_ERROR_CODE_501 = HandlerErrorCode._501_NOT_IMPLEMENTED
            .toString();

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
        this.moduleConfigMap = moduleConfigMap;
        this.defaultLogger = createLogger(licensePlate);
        this.eventUtils = new EventUtils(vertx);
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
            return Try.failure(annotationInfo.getCause());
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
                            ex -> handleExceptionForConsumer(ex, consumer));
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

    private void handleExceptionForConsumer(Throwable ex,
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
                .filter(x -> x.getCause() instanceof HandlerException)
                .map(obj -> (HandlerException) obj.getCause())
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
                .withErrCode(handlerException.map(HandlerException::getErrorCode)
                        .orElse(TRANSPORT_ERROR_CODE_500))
                .withErrMsg(getErrorMessageFromException(handlerException, exception))
                .withEventName(replyTopic)
                .withContext(contextV1)
                .withLicensePlate("")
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
                    return createError(TRANSPORT_ERROR_CODE_400,
                            new IllegalArgumentException(errMsg),
                            event, topic);
                })
                .orElse(
                        createError(TRANSPORT_ERROR_CODE_400,
                                new IllegalArgumentException(
                                        className + " can not handle event with no type."),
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
                    return Single.error(createError(TRANSPORT_ERROR_CODE_500, e, input.event(), topic));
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
                .flatMap(json -> eventUtils.validateJson(appName, json, topic)
                        .mapException(ex -> createError(TRANSPORT_ERROR_CODE_400, ex, input.event(), topic))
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
        } else {
            return createError(TRANSPORT_ERROR_CODE_500, exception, event, topic);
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
                .doOnSuccess(ign -> log.debug("Successfully handled non rx event: "
                        + input.event().address()))
                .doOnSuccess(iRequest -> log.debug("Created response: " + iRequest.payload()))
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
                .flatMap(payload -> buildRequest(input.event(), input.handlerContext(), payload))
                .doOnSuccess(ign -> input.handlerContext().log().debug("Successfully handled rx event: "
                        + input.event().address()))
                .doOnSuccess(iRequest -> input.handlerContext().log().debug("Created response: " + iRequest.payload()));

    }

    private Single<IntermediateRequest<V>> handleEvent(IntermediateRequest<String> input,
                                                       T request, String topic) {
        if (useReactive) {
            return handleRxEvent(input, request);
        } else {
            return handleBlocking(input, request, topic);
        }
    }

    private Single<IntermediateRequest<V>> invokeHandler(
            IntermediateRequest<String> input, String topic) {

        var log = input.handlerContext().log();
        return handleEvent(input,  JacksonCodec.decodeValue(input.payload(), requestClass), topic)
                .doOnError(ign -> log.error("Failed to handle event [{}][{}]",
                        input.event().headers().get("headerJson"),
                        input.event().body()))
                .doOnError(ex -> log.error("Failure message: " + ex.getMessage()))
                .doOnSuccess(ign -> log.info("Successfully handled event [{}][{}]",
                        input.event().headers().get("headerJson"),
                        input.event().body()))
                .onErrorResumeNext(err -> {
                    if (err instanceof HttpCodedException) {
                        return Single.error(createError((HttpCodedException) err,
                                input.event(), topic));
                    } else {
                        return Single.error(
                                createError(TRANSPORT_ERROR_CODE_400, err, input.event(), topic));
                    }
                });
    }

    private HandlerException createError(@Nonnull String errorCode,
                                         @Nonnull Throwable exception,
                                         @Nonnull Message<String> event,
                                         String topic) {
        HandlerReturn data = createErrorReturn(errorCode, exception, event, topic)
                .getOrElseGet(e -> new HandlerReturn(event, topic, Lists.newArrayList(e, exception),
                        e.getMessage(), TRANSPORT_ERROR_CODE_500));

        return new HandlerException(data);
    }

    private HandlerException createError(@Nonnull HttpCodedException exception,
                                         @Nonnull Message<String> event,
                                         String topic) {
        return createError(exception.getErrorCode(), exception, event, topic);
    }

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
                        e.getMessage(), TRANSPORT_ERROR_CODE_500));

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


}
