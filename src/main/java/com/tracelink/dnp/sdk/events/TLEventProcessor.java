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
import com.tracelink.dnp.sdk.database.worldview.WorldviewClientsCache;
import com.tracelink.dnp.sdk.events.client.TLEventClient;
import com.tracelink.dnp.sdk.events.impl.HandlerReturn;
import com.tracelink.dnp.sdk.events.impl.IntermediateRequest;
import com.tracelink.dnp.sdk.exceptions.HandlerException;
import com.tracelink.dnp.sdk.prefixlookup.PrefixLookupRegistry;
import com.tracelink.dnp.sdk.utils.JsonSchemaManager;
import com.tracelink.dnp.sdk.utils.PropertiesUtils;
import com.tracelink.dnp.sdk.utils.TypeReferenceWrapper;
import com.tracelink.dnp.utils.RxUtils;
import com.tracelink.dnp.utils.functional.Try;
import com.tracelink.wv.common.model.tcp.DbConfig;
import io.reactivex.Completable;
import io.reactivex.Maybe;
import io.reactivex.Single;
import io.reactivex.disposables.Disposable;
import io.vertx.core.eventbus.DeliveryOptions;
import io.vertx.core.json.Json;
import io.vertx.core.json.JsonObject;
import io.vertx.core.json.jackson.JacksonCodec;
import io.vertx.core.logging.Logger;
import io.vertx.core.logging.LoggerFactory;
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

import static java.lang.String.format;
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

    public Completable unregister() {
        return Completable.fromAction(() -> this.consumerDisposable.dispose());
    }

    public String getPrefix() {
        return prefix;
    }

    String prefix;
    private JsonSchemaManager schemaManager = JsonSchemaManager.getInstance();
    private PropertiesUtils propertiesUtils = new PropertiesUtils();
    private Logger logger = LoggerFactory.getLogger(TLEventProcessor.class);
    private final WorldviewClientsCache wvClients;
    protected final ExecutorService threadPool;
    private Map<String, Object> moduleConfigMap;

    /**
     * Constructor for TLEventProcessor,
     * for both non reactive handler and reactive handler
     *
     * @param vertx           - vertx context
     * @param threadPool      - thread pool for blocking content
     * @param moduleConfigMap - Configuration settings at the module level
     */
    TLEventProcessor(Vertx vertx, ExecutorService threadPool, Map<String, Object> moduleConfigMap) {
        this.vertx = vertx;
        this.threadPool = threadPool;
        this.className = getClass().getSimpleName();
        this.wvClients = WorldviewClientsCache.getInstance();
        this.eventBus = vertx.eventBus();
        this.moduleConfigMap = moduleConfigMap;
    }

    TLEventProcessor(Vertx vertx, ExecutorService threadPool) {
        this(vertx, threadPool, Maps.newHashMap());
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
                logger.info(String
                        .format("prefix is %s, topic is %s, the FQN is %s", prefix, topic.get(),
                                addressFQN));
                address = addressFQN;
            } else {
                logger.debug(String.format("Disabled routing, the FQN is %s", topic.get()));
                address = topic.get();
            }

            consumer = eventBus.consumer(address);
            consumerDisposable = consumer
                    .toObservable()
                    .doOnNext(x -> logger.debug("Received message [{}][{}]",
                            x.headers().get("headerJson"),
                            x.body()))
                    .flatMapCompletable(request -> processEvent(request, topic.get(), replyTopic.get()))
                    .subscribe(this::handleOnComplete,
                            ex -> handleExceptionForConsumer(ex, consumer));
            logger.info(format("Registered event handler [%s]", topic.get()));
            return Try.success(consumer);
        }
    }

    /**
     * Helper method to process an event coming on the event bus
     *
     * @param request Message Request which arrived to this consumer
     * @param topic topic
     * @param replyTopic reply topic
     * @return Completable
     */
    private Completable processEvent(Message<String> request, String topic, String replyTopic) {
        return extractHeadersAndBuildContext(request, topic)
                .flatMap((IntermediateRequest<String> intermediateRequest) ->
                        resolveS3PayloadIfNeeded(intermediateRequest, topic))
                .flatMap((IntermediateRequest<String> intermediateRequest) ->
                        eventValidation(intermediateRequest, topic))
                .flatMap((IntermediateRequest<String> intermediateRequest) ->
                        invokeHandler(intermediateRequest, topic))
                .flatMapCompletable(intermediateRequest ->
                        replyOnSuccess(intermediateRequest, replyTopic))
                .onErrorResumeNext(ex -> replyOnFailure(request, ex, topic, replyTopic));
    }

    private void handleExceptionForConsumer(Throwable ex,
                                            MessageConsumer<String> consumer) {
        logger.error("Something went wrong with handler {"
                + consumer.address() + "}, Error: ", ex);
    }

    private void handleOnComplete() {
        logger.debug("Closing EventConsumer");
    }

    /**
     * Helper method to create failure response
     *
     * @param exception Exception raised
     * @return Pair of DeliveryOptions and Payload
     */
    private Pair<DeliveryOptions, String> createErrorMessage(Throwable exception, String topic, String replyTopic) {
        Try<HandlerException> handlerException = Try.fromOptional(Optional.ofNullable(exception))
                .filter(x -> x instanceof HandlerException)
                .map(HandlerException.class::cast)
                .onFailure(() -> {
                    logger.error("Unknown event handling failure for topic [" + topic + "]",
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

        logger.info("Replying with error response {}", Json.encodePrettily(responseHeaderV1));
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

    /**
     * Helper method to get Headers payload from the event
     *
     * @param event Message
     * @return Single of Headers
     */
    private Single<HeadersInternalRequestHeaderV2> getHeaders(Message<String> event) {
        return Single.just(Optional.ofNullable(event.headers()))
                .flatMap(headersOptional -> {
                    if (headersOptional.isPresent()) {
                        return Single.just(Optional.ofNullable(headersOptional.get().get("headerJson")));
                    } else {
                        return Single.error(new ProcessingException("Header data missing from event"));
                    }
                })
                .flatMap(headerJson -> {
                    if (headerJson.isPresent()) {
                        return Single.just(headerJson.get());
                    } else {
                        return Single.error(new ProcessingException("headerJson missing from Header data"));
                    }
                })
                .filter(Objects::nonNull)
                .switchIfEmpty(Maybe.error(new ProcessingException("Invalid headers in request")))
                .map(JsonObject::new)
                .flatMapSingle(json -> schemaManager.validateJson("", json.toString(),
                        "headers:internal-request-header:v2")
                        .doOnError(ex -> logger.error("Header validation failed for: " + json.encodePrettily()))
                        .doOnComplete(() -> logger.debug("Passed header validation"))
                        .andThen(Single.just(json.toString())))
                .map(x -> Json.decodeValue(x, HeadersInternalRequestHeaderV2.class));
    }

    private Context handleMismatchedTopic(Context handlerContext, Message<String> event, String topic)
            throws HandlerException {
        throw Optional.ofNullable(handlerContext)
                .map(Context::eventHeaders)
                .map(EventHeaders::eventTopic)
                .filter(StringUtils::isNotEmpty)
                .map(eventTopic -> {
                    String errMsg = className + " can not handle the '" + eventTopic + "' event. "
                            + "Failed to match topic" ;
                    logger.warn(errMsg);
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

    private Single<Context> buildContext(HeadersInternalRequestHeaderV2 headers) {
        // TODO Build Context
        return Single.fromCallable(() -> new TLEventClient(vertx,
                PrefixLookupRegistry.getPrefixLookupManager(), headers))
                .doOnError(ex -> logger.error("Failed to construct TLEventClient: ", ex))
                .flatMap(tlEventClient -> TLAwsRegistry.getClient()
                        .flatMap(tlAwsClient -> {
                            String appName = headers.getContext().getAppName();
                            if (Strings.isNullOrEmpty(appName)) {
                                appName = StringUtils.substringBefore(headers.getEventName(), ":");
                            }
                            var dataspace = headers.getDataspace();
                            String dbName = String.format("%s-%s-db", appName, dataspace);
                            String finalAppName = appName;
                            DbConfig dbConfig = DbConfig.DbConfigBuilder.newInstance()
                                    .setAppName(finalAppName)
                                    .setDbName(dbName)
                                    .setDataspace(dataspace)
                                    .build();
                            return wvClients
                                    .getWvClient(dbConfig)
                                    .map(worldview -> DefaultClients.builder()
                                            .withEvents(tlEventClient)
                                            .withAWSClient(tlAwsClient)
                                            .withDatabase(worldview)
                                            .withAuthzClient(new TLAuthzClient(vertx,
                                                    headers.getContext().getAuthzToken(),
                                                    Optional.ofNullable(headers.getAdditionalProperties()
                                                            .get("fromMethod")).orElse(" ").toString()))
//                                                   headers.getAdditionalProperties().get("fromMethod").toString()))
                                            .build())
                                    .map(clients -> DefaultContext.builder()
                                            .withClients(clients)
                                            .withEventHeaders(headers)
                                            .withConfiguration(moduleConfigMap)
                                            .build())
                                    .map(Single::just)
                                    .getOrElseGet(Single::error);
                        }))
                .doOnError(ex -> logger.error("Failed to construct Context: ", ex))
                .cast(Context.class);
    }

    /**
     * Method which creates IntermediateRequest from Message event
     *
     * @param event   Message
     * @param headers Message headers
     * @return Single of IntermediateRequest
     */
    private Single<IntermediateRequest<String>> createIntermediateRequest(Message<String> event,
                                                                          HeadersInternalRequestHeaderV2 headers,
                                                                          String topic) {
        // Sanitize input and get body
        return Single.just(Optional.ofNullable(event).map(Message::body).orElse(""))
                .onErrorResumeNext(ex -> Single.error(new RuntimeException("Invalid "
                        + "event " + "received: " + event.toString())))
                .flatMap(payload -> buildContext(headers)
                        .flatMap(context -> doesTopicMatch(context, event, topic))
                        .flatMap(context -> buildRequest(event, context, payload)));
    }

    private Single<IntermediateRequest<String>> buildRequest(Message<String> event, Context context, String payload) {
        return Single.fromCallable(() -> IntermediateRequest.<String>builder()
                .withEvent(event)
                .withHandlerContext(context)
                .withPayload(payload)
                .build());
    }

    private Single<IntermediateRequest<V>> buildRequest(Message<String> event, Context context, V payload) {
        return Single.fromCallable(() -> IntermediateRequest.<V>builder()
                .withEvent(event)
                .withHandlerContext(context)
                .withPayload(payload)
                .build());
    }

    private Single<IntermediateRequest<String>> extractHeadersAndBuildContext(Message<String> event, String topic) {
        return getHeaders(event)
                .flatMap(headerV2 -> createIntermediateRequest(event, headerV2, topic))
                .doOnError(ex -> logger.error("Failed to handle event: " + topic, ex))
                .onErrorResumeNext(e -> {
                    String errMsg;
                    if (Objects.nonNull(e) && e instanceof ProcessingException) {
                        String validationError = ((ProcessingException) e).getProcessingMessage()
                                .getMessage();
                        errMsg = format(
                                "%s can not handle the '%s' event. Header validation failed [%s]",
                                className, topic, validationError);
                    } else {
                        errMsg =
                                className + " can not handle the '" + topic
                                        + "' event. " + e.getMessage();
                    }
                    logger.warn(errMsg);
                    return Single.error(createError(TRANSPORT_ERROR_CODE_400,
                            new IllegalArgumentException(errMsg),
                            event, topic));
                });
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

        return Single.fromCallable(() -> retrieveBodyFromS3IfNecessary(input.handlerContext(), input.payload()))
                .flatMap(payload -> buildRequest(input.event(), input.handlerContext(), payload))
                .onErrorResumeNext(e -> {
                    logger.error("Failed to retrieve large message body");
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
                .flatMap(json -> schemaManager.validateJson(appName, json, topic)
                        .doOnComplete(() -> logger.debug("Passed event validation"))
                        .doOnError(ign -> logger.error("Failed event validation"))
                        .onErrorResumeNext(ex ->
                                Completable.error(createError(TRANSPORT_ERROR_CODE_400, ex, input.event(), topic)))
                        .andThen(Single.just(input)));
    }


    private HandlerException handleException(Throwable exception, Message<String> event, String topic) {
        if (exception instanceof HttpCodedException) {
            HttpCodedException hce = (HttpCodedException) exception;
            if (hce.getCause() != null) {
                logger.error("Event handling failed for topic [" + topic + "]", exception);
                return createError(hce.getErrorCode(), hce.getCause(), event, topic);
            } else {
                return createErrorNoStackTrace(hce.getErrorCode(), hce.getErrorMessage(), event, topic);
            }
        } else if (exception instanceof HandlerException) {
            return (HandlerException) exception;
        } else {
            logger.error("Event handling failed for topic [" + topic + "]", exception);
            return createError(TRANSPORT_ERROR_CODE_500, exception, event, topic);
        }
    }


    private Single<Boolean> verifyPolicy(IntermediateRequest<String> input) {
        Boolean handlerEnforcement = Boolean.valueOf(moduleConfigMap
                .getOrDefault("enableHandlerEnforcement", false).toString());
        if (handlerEnforcement) {
            String policyName = input.handlerContext().eventHeaders().eventTopic().replace("-",".")
                    .replace(":",".");
            return input.handlerContext().client()
                    .authzClient().rxPolicyClient().verify(policyName,
                            input.handlerContext())
                    .doOnError(err -> logger.error("policy validation could not be performed"));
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
    private IntermediateRequest<V> handleNonRxEvent(IntermediateRequest<String> input, T request, String topic) {
        return verifyPolicy(input)
                .filter(val -> val)
                .switchIfEmpty(Single.error(new HttpCodedException(HandlerErrorCode._500_INTERNAL_SERVER_ERROR,
                        "Unauthorized to execute the action")))
                .flatMap(x -> Single.fromCallable(() -> handler.processEvent(input.handlerContext(), request))
                        .flatMap(payload -> buildRequest(input.event(), input.handlerContext(), payload))
                        .onErrorResumeNext(e -> Single.error(handleException(e, input.event(), topic)))
                        .doOnSuccess(ign -> logger.debug("Successfully handled non rx event: "
                                + input.event().address()))
                        .doOnSuccess(iRequest -> logger.debug("Created response: " + iRequest.payload())
                        )
                )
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
    private Single<IntermediateRequest<V>> handleRxEvent(IntermediateRequest<String> input, T request) {
        return verifyPolicy(input)
                .filter(val -> val)
                .switchIfEmpty(Single.error(new HttpCodedException(HandlerErrorCode._500_INTERNAL_SERVER_ERROR,
                        "Unauthorized to execute the action")))
                .flatMap(x -> handlerReactive.processEvent(input.handlerContext(), request)
                        .flatMap(payload -> buildRequest(input.event(), input.handlerContext(), payload)))
                .doOnSuccess(ign -> logger.debug("Successfully handled rx event: " + input.event().address()))
                .doOnSuccess(iRequest -> logger.debug("Created response: " + iRequest.payload()))
                .doOnError(err -> logger.info("Failed to apply the policy: " + err.getMessage()));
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

        return handleEvent(input,  JacksonCodec.decodeValue(input.payload(), requestClass), topic)
                .doOnError(ign -> logger.error("Failed to handle event [{}][{}]",
                        input.event().headers().get("headerJson"),
                        input.event().body()))
                .doOnError(ex -> logger.error("Failure message: " + ex.getMessage()))
                .doOnSuccess(ign -> logger.info("Successfully handled event [{}][{}]",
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
                .doOnError(ex -> logger.error("Failed to reply for topic: " + input.event().address(), ex))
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
    private Completable replyOnFailure(Message<String> input, Throwable replyException,
                                       String topic, String replyTopic) {
        return Single.just(createErrorMessage(replyException, topic, replyTopic))
                .flatMapCompletable(msg ->
                        Completable.fromAction(() -> input.reply(msg.getRight(), msg.getLeft())))
                .doOnError(ex -> logger.error("Failed to reply for topic: " + input.address(), ex))
                .onErrorComplete();
    }

    private Single<Context> doesTopicMatch(Context context, Message<String> event, String topic) {
        return Try.ofNullable(context.eventHeaders())
                .map(EventHeaders::eventTopic)
                .filter(messageType -> StringUtils.isNotEmpty(messageType) && messageType
                        .equals(topic))
                .map(x -> context)
                .recover(e -> handleMismatchedTopic(context, event, topic))
                .map(Single::just)
                .getOrElseGet(Single::error)
                .doOnError(ex -> logger.error("Failed to match topic: " + ex.getMessage()));
    }

    private String retrieveBodyFromS3IfNecessary(Context eventContext, String payload) {
        // return messageHelper.retrieveBodyFromS3IfNecessary(jsonMessage, requestClazz);
        return payload;
    }


}
