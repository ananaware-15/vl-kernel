package com.tracelink.tde.sdk.events;

import com.github.fge.jsonschema.core.exceptions.ProcessingException;
import com.google.common.base.Strings;
import com.google.common.collect.Lists;
import com.google.common.collect.Maps;
import com.tracelink.dnp.utils.functional.Try;
import com.tracelink.tde.api.TLEventHandler;
import com.tracelink.tde.api.TLEventHandlerReactive;
import com.tracelink.tde.api.TLObject;
import com.tracelink.tde.api.annotation.TLHandler;
import com.tracelink.tde.api.context.AWSClient;
import com.tracelink.tde.api.context.Context;
import com.tracelink.tde.api.context.EventHeaders;
import com.tracelink.tde.api.exceptions.HandlerErrorCode;
import com.tracelink.tde.api.exceptions.HttpCodedException;
import com.tracelink.tde.pojos.headers.HeaderContextV1;
import com.tracelink.tde.pojos.headers.internalrequestheaderv1.HeadersInternalRequestHeaderV1;
import com.tracelink.tde.pojos.headers.internalresponseheaderv1.HeadersInternalResponseHeaderV1;
import com.tracelink.tde.sdk.annotations.AnnotationProcessor;
import com.tracelink.tde.sdk.awsclient.TLAwsRegistry;
import com.tracelink.tde.sdk.context.DefaultClients;
import com.tracelink.tde.sdk.context.DefaultContext;
import com.tracelink.tde.sdk.database.worldview.WorldviewClientsCache;
import com.tracelink.tde.sdk.event.client.TLEventClient;
import com.tracelink.tde.sdk.exceptions.HandlerException;
import com.tracelink.tde.sdk.prefixlookup.PrefixLookupRegistry;
import com.tracelink.tde.sdk.utils.JsonSchemaManager;
import com.tracelink.tde.sdk.utils.PropertiesUtils;
import com.tracelink.tde.sdk.utils.TLLogger;
import com.tracelink.tde.sdk.utils.TypeReferenceWrapper;
import io.reactivex.Observable;
import io.vertx.core.eventbus.DeliveryOptions;
import io.vertx.core.json.Json;
import io.vertx.core.logging.Logger;
import io.vertx.core.logging.LoggerFactory;
import io.vertx.reactivex.core.Vertx;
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

import static java.lang.String.format;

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
    private final WorldviewClientsCache wvClients;
    private TLEventHandler<T, V> handler;
    private TLEventHandlerReactive<T, V> handlerReactive;
    private boolean useReactive = false;
    private TypeReferenceWrapper<T> requestClass;
    private TypeReferenceWrapper<V> responseClass;
    private String topic;
    private String replyTopic;
    private String className;
    private Vertx vertx;
    private String prefix;
    private JsonSchemaManager schemaManager = JsonSchemaManager.getInstance();
    private PropertiesUtils propertiesUtils = new PropertiesUtils();
    private Logger logger = LoggerFactory.getLogger(TLEventProcessor.class);

    /**
     * Constructor for TLEventProcessor,
     * for both non reactive handler and reactive handler
     *
     * @param vertx            - vertx context
     * @param eventHandlerData - event handler meta data
     */
    public TLEventProcessor(Vertx vertx, EventHandlerData eventHandlerData) {
        this.className = getClass().getSimpleName();
        this.prefix = eventHandlerData.getModuleContext().getPrefix();
        this.vertx = vertx;
        if (eventHandlerData.useReactive()) {
            this.handlerReactive = eventHandlerData.reactiveInstance();
            this.useReactive = true;
            this.requestClass = new TypeReferenceWrapper<>(handlerReactive.getRequestType());
            this.responseClass = new TypeReferenceWrapper<>(handlerReactive.getReponseType());
            TLLogger logger = new TLLogger(handlerReactive.getClass());
        } else {
            this.handler = eventHandlerData.syncInstance();
            this.useReactive = false;
            this.requestClass = new TypeReferenceWrapper<>(handler.getRequestType());
            this.responseClass = new TypeReferenceWrapper<>(handler.getReponseType());
            TLLogger logger = new TLLogger(handler.getClass());
        }

        this.wvClients = WorldviewClientsCache.getInstance();
    }


    /**
     * Constructor for non reactive handler
     *
     * @param vertx        - vertx context
     * @param eventHandler - event handler that services processor
     */

    public TLEventProcessor(Vertx vertx, TLEventHandler<T, V> eventHandler) {
        this.className = getClass().getSimpleName();
        this.handler = eventHandler;
        this.requestClass = new TypeReferenceWrapper<>(eventHandler.getRequestType());
        this.responseClass = new TypeReferenceWrapper<>(eventHandler.getReponseType());
        this.useReactive = false;
        TLLogger logger = new TLLogger(eventHandler.getClass());
        this.vertx = vertx;
        this.wvClients = WorldviewClientsCache.getInstance();
    }

    /**
     * Constructor for reactive handler
     *
     * @param vertx        - vertx context
     * @param eventHandler - event handler that services processor
     */

    public TLEventProcessor(Vertx vertx, TLEventHandlerReactive<T, V> eventHandler) {
        this.className = getClass().getSimpleName();
        this.handlerReactive = eventHandler;
        this.requestClass = new TypeReferenceWrapper<>(eventHandler.getRequestType());
        this.responseClass = new TypeReferenceWrapper<>(eventHandler.getReponseType());
        this.useReactive = true;
        TLLogger logger = new TLLogger(eventHandler.getClass());
        this.vertx = vertx;
        this.wvClients = WorldviewClientsCache.getInstance();
    }

    public String getPrefix() {
        return prefix;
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
     * Register processor with the event bus
     *
     * @return Registered topic
     */
    public Try<MessageConsumer<String>> register() {
        Try<TLHandler> annotationInfo = this.getAnnotationInformation();

        if (annotationInfo.isFailure()) {
            return Try.failure(annotationInfo.getCause());
        } else {

            annotationInfo.onSuccess(s -> {
                this.topic = annotationInfo.map(TLHandler::input).orElse("");
                this.replyTopic = annotationInfo.map(TLHandler::output).orElse("");
            });
            String addressFQN = prefix + topic;
            if (!propertiesUtils.disableRouting()) {
                logger.info(String
                        .format("prefix is %s, topic is %s, the FQN is %s", prefix, topic,
                                addressFQN));
            } else {
                logger.info(String.format("Disabled routing, the FQN is %s", topic));
            }

            final MessageConsumer<String> consumer;
            if (propertiesUtils.disableRouting()) {
                logger.debug("routing disabled, use event name to register address");
                consumer = vertx.eventBus().consumer(topic);
            } else {
                consumer = vertx.eventBus().consumer(addressFQN);
            }

            consumer
                    .toObservable()
                    .doOnEach(x -> logger.debug("Received message [{}][{}]",
                            x.getValue().headers().get("headerJson"),
                            x.getValue().body()))
                    .map(this::extractHeadersAndBuildContext)
                    .map(this::resolveS3PayloadIfNeeded)
                    .map(this::validateJson)
                    .flatMap(this::invokeHandler)
                    .doOnNext(this::reply)
                    .doOnError(Try::failure)
                    .subscribe(h -> {
                        if (h.isSuccess()) {
                            logger.debug("Done handling message");
                        } else {
                            logger.error("Error message", h.getCause());
                        }
                    },
                            e -> logger.error("Should never hit this, errors has been wrapped by Try", e),
                            () -> logger.info("ON COMPLETE SHOULD NEVER BE HIT"));
            logger.info(format("Registered event handler [%s]", topic));
            return Try.success(consumer);
        }
    }

    private Pair<DeliveryOptions, String> createErrorMessage(Throwable exception) {
        Try<HandlerException> handlerException = Try.fromOptional(Optional.ofNullable(exception))
                .filter(x -> x instanceof HandlerException)
                .map(HandlerException.class::cast)
                .onFailure(() -> {
                    logger.error("Unknown event handling failure for topic [" + topic + "]",
                            exception);
                });

        HeadersInternalResponseHeaderV1 responseHeaderV1 = new HeadersInternalResponseHeaderV1();
        HeaderContextV1 contextV1 = new HeaderContextV1();
        contextV1.withEventId(UUID.randomUUID().toString())
                .withOwnerId("")
                .withPublisher("")
                .withTimestamp(new Date().getTime());

        responseHeaderV1.withIsErr(true)
                .withErrCode(handlerException.map(HandlerException::getErrorCode)
                        .orElse(TRANSPORT_ERROR_CODE_500))
                .withErrMsg(getErrorMessageFromException(handlerException, exception))
                .withEventName(this.replyTopic)
                .withContext(contextV1)
                .withLicensePlate("")
                .withLocalizationCode("");

        DeliveryOptions options = new DeliveryOptions();
        options.addHeader("headerJson", Json.encode(responseHeaderV1));

        logger.info("Replying with error header {}", Json.encodePrettily(responseHeaderV1));
        return Pair.of(options, "");
    }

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

    private Try<HeadersInternalRequestHeaderV1> getHeaders(Message<String> event) {
        return Try.fromOptional(Optional.ofNullable(event.headers()))
                .map(multimap -> multimap.get("headerJson"))
                .filterTry(Objects::nonNull)
                .flatMapTry(
                        json -> schemaManager
                                .validateJson(json, "headers:internal-request-header:v1"))
                .mapTry(x -> Json.decodeValue(x, HeadersInternalRequestHeaderV1.class));
    }

    private Context handleMismatchedTopic(Context handlerContext, Message<String> event)
            throws HandlerException {
        throw Optional.ofNullable(handlerContext)
                .map(Context::eventHeaders)
                .map(EventHeaders::eventTopic)
                .filter(StringUtils::isNotEmpty)
                .map(eventTopic -> {
                    String errMsg = className + " can not handle the '" + eventTopic + "' event.";
                    logger.warn(errMsg);
                    return createError(TRANSPORT_ERROR_CODE_400,
                            new IllegalArgumentException(errMsg),
                            event);
                })
                .orElse(
                        createError(TRANSPORT_ERROR_CODE_400,
                                new IllegalArgumentException(
                                        className + " can not handle event with no type."),
                                event)
                );
    }

    private Try<Context> buildContext(HeadersInternalRequestHeaderV1 headers) {
        // TODO Build Context
        TLEventClient tlEventClient = new TLEventClient(vertx,
                PrefixLookupRegistry.getPrefixLookupManager());
        AWSClient awsClient = TLAwsRegistry.getClient();
        String appName = headers.getContext().getAppName();
        if (Strings.isNullOrEmpty(appName)) {
            appName = StringUtils.substringBefore(headers.getEventName(), ":");
        }
        var dataspace = headers.getDataspace();
        String dbName = String.format("%s-%s-db", appName, dataspace);

        var moduleConfigMap = Try.ofNullable(vertx.getOrCreateContext().config())
                .map(c -> c.getJsonObject("moduleConfigMap"))
                .filter(Objects::nonNull)
                .map(jsonObject -> jsonObject.mapTo(Map.class))
                .orElse(Maps.newHashMap());

        return wvClients
                .getWvClient(Pair.of(dbName, appName))
                .map(worldview -> new DefaultClients(tlEventClient, awsClient, worldview))
                .map(clients -> DefaultContext.builder()
                        .withClients(clients)
                        .withEventHeaders(headers)
                        .withConfiguration(moduleConfigMap)
                        .build());
    }

    private Try<IntermediateRequest<String>> createIntermediateRequest(Message<String> event,
                                                                       HeadersInternalRequestHeaderV1 headers) {
        // Sanitize input and get body
        String payload = Optional.ofNullable(event)
                .map(Message::body)
                .orElse("");

        return buildContext(headers)
                .flatMap(context -> doesTopicMatch(context, event))
                .map(context -> new IntermediateRequest<>(event, context, payload));
    }

    private Try<IntermediateRequest<String>> extractHeadersAndBuildContext(Message<String> event) {
        return getHeaders(event)
                .flatMap(h -> createIntermediateRequest(event, h))
                .recover(e -> {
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
                                        + "' event. No event header.";
                    }

                    logger.warn(errMsg);
                    throw createError(TRANSPORT_ERROR_CODE_400,
                            new IllegalArgumentException(errMsg),
                            event);
                });
    }

    private Try<IntermediateRequest<String>> resolveS3PayloadIfNeeded(
            Try<IntermediateRequest<String>> input) {

        return input.map(
                i -> Pair.of(i,
                        retrieveBodyFromS3IfNecessary(i.getHandlerContext(), i.getPayload())))
                .map(p -> new IntermediateRequest<>(p.getLeft().getEvent(),
                        p.getLeft().getHandlerContext(), p.getRight())
                )
                .recover(e -> {
                    logger.error("Failed to retrieve large message body", e);
                    throw createError(TRANSPORT_ERROR_CODE_500, e, input.get().getEvent());
                });
    }

    private Try<IntermediateRequest<String>> validateJson(Try<IntermediateRequest<String>> input) {
//        Try<String> validationResult = Try.fromOptional(Optional.ofNullable(input.get()))
//                .map(IntermediateRequest::getPayload)
//                .filterTry(Objects::nonNull)
//                .flatMapTry(json -> schemaManager.validateJson(json, topic));
//
//        if (validationResult.isSuccess()) {
//            return input;
//        } else {
//            return Try.failure(createError(TRANSPORT_ERROR_CODE_400, validationResult.getCause(),
//                    input.get().getEvent()));
//        }
        return input;
    }

    private IntermediateRequest<V> handleException(Throwable exception, Message<String> event)
            throws HandlerException {
        if (exception instanceof HttpCodedException) {
            HttpCodedException hce = (HttpCodedException) exception;
            if (hce.getCause() != null) {
                logger.error("Event handling failed for topic [" + topic + "]", exception);
                throw createError(hce.getErrorCode(), hce.getCause(), event);
            } else {
                throw createErrorNoStackTrace(hce.getErrorCode(), hce.getErrorMessage(), event);
            }
        } else if (exception instanceof HandlerException) {
            throw (HandlerException) exception;
        } else {
            logger.error("Event handling failed for topic [" + topic + "]", exception);
            throw createError(TRANSPORT_ERROR_CODE_500, exception, event);
        }
    }

    private Try<IntermediateRequest<V>> handleNonRxEvent(IntermediateRequest<String> input,
                                                         T request) {
        return Try.of(() -> handler.processEvent(input.getHandlerContext(), request))
                .map(response -> new IntermediateRequest<>(input.getEvent(),
                        input.getHandlerContext(),
                        response))
                .recover(e -> handleException(e, input.getEvent()));
    }

    private Observable<Try<IntermediateRequest<V>>> handleBlocking(
            IntermediateRequest<String> input, T request) {
        return vertx.<Try<IntermediateRequest<V>>>rxExecuteBlocking(future -> {
            var ret = handleNonRxEvent(input, request);
            ret.onSuccess(r -> future.complete(ret))
                    .onFailure(e -> future.complete(ret));
        }, false).toObservable();
    }

    private Observable<Try<IntermediateRequest<V>>> tryRxEvent(IntermediateRequest<String> input,
                                                               T request) {
        var result = Try.of(() -> handlerReactive.processEvent(input.getHandlerContext(), request));

        if (result.isSuccess()) {
            return result.get()
                    .map(response -> new IntermediateRequest<>(input.getEvent(),
                            input.getHandlerContext(), response))
                    .toObservable()
                    .map(Try::success);

        } else {
            return Observable.just(Try.failure(result.getCause()));
        }
    }

    private Observable<Try<IntermediateRequest<V>>> handleEvent(IntermediateRequest<String> input,
                                                                T request) {
        if (useReactive) {
            return tryRxEvent(input, request);
        } else {
            return handleBlocking(input, request);
        }
    }

    private Observable<Try<IntermediateRequest<V>>> invokeHandler(
            Try<IntermediateRequest<String>> input) {
        return input.map(i -> Pair.of(i, Json.decodeValue(i.getPayload(), requestClass)))
                .map(p -> handleEvent(p.getLeft(), p.getRight()))
                .getOrElseGet(e -> {
                    if (e instanceof HttpCodedException) {
                        return Observable.just(Try.failure(e));
                    } else {
                        return Observable.just(
                                //Try.failure(e));
                                Try.failure(
                                        createError(TRANSPORT_ERROR_CODE_400, e,
                                                input.get().getEvent())));
                    }
                })
                .onErrorReturn(e -> {
                    Throwable err;
                    if (e instanceof Try.NonFatalException) {
                        err = e.getCause();
                    } else {
                        err = e;
                    }
                    if (err instanceof HttpCodedException) {
                        return Try
                                .failure(createError((HttpCodedException) err,
                                        input.get().getEvent()));
                    } else {
                        return Try.failure(
                                createError(TRANSPORT_ERROR_CODE_400, err, input.get().getEvent()));
                    }
                });
    }

    private HandlerException createError(@Nonnull String errorCode, @Nonnull Throwable exception,
                                         @Nonnull Message<String> event) {
        HandlerReturn data = createErrorReturn(errorCode, exception, event)
                .getOrElseGet(e -> new HandlerReturn(event, topic, Lists.newArrayList(e, exception),
                        e.getMessage(), TRANSPORT_ERROR_CODE_500));

        return new HandlerException(data);
    }

    private HandlerException createError(@Nonnull HttpCodedException exception,
                                         @Nonnull Message<String> event) {
        return createError(exception.getErrorCode(), exception, event);
    }

    private Try<HandlerReturn> createErrorReturn(@Nonnull String errorCode,
                                                 @Nonnull Throwable exception,
                                                 @Nonnull Message<String> event) {
        Try<Message<String>> nullCheck = Try.of(() -> errorCode)
                .filter(Objects::nonNull)
                .mapTry(() -> exception)
                .filter(Objects::nonNull)
                .mapTry(() -> event)
                .filter(Objects::nonNull);

        if (nullCheck.isFailure()) {
            return Try.failure(new IllegalArgumentException("Cannot have null arguments"));
        }

        return Try.of(() -> new HandlerReturn(event, topic, Lists.newArrayList(exception),
                exception.getMessage(), errorCode));
    }

    private Try<HandlerReturn> createErrorReturnNoStack(@Nonnull String errorCode,
                                                        @Nonnull String message,
                                                        @Nonnull Message<String> event) {
        Try<String> nullCheck = Try.of(() -> errorCode)
                .filter(Objects::nonNull)
                .mapTry(() -> event)
                .filter(Objects::nonNull)
                .mapTry(e -> message)
                .filter(Objects::nonNull);

        if (nullCheck.isFailure()) {
            return Try.failure(new IllegalArgumentException("Cannot have null arguments"));
        }

        return Try
                .of(() -> new HandlerReturn(event, topic, Lists.newArrayList(), message,
                        errorCode));
    }

    private HandlerException createErrorNoStackTrace(String errorCode, String message,
                                                     Message<String> event) {
        HandlerReturn data = createErrorReturnNoStack(errorCode, message, event)
                .getOrElseGet(e -> new HandlerReturn(event, topic, Lists.newArrayList(e),
                        e.getMessage(), TRANSPORT_ERROR_CODE_500));

        return new HandlerException(data);
    }

    private Pair<DeliveryOptions, String> createSuccessMessage(IntermediateRequest<V> input) {
        HeadersInternalResponseHeaderV1 responseHeaderV1 = new HeadersInternalResponseHeaderV1();
        HeaderContextV1 contextV1 = new HeaderContextV1();
        contextV1.withEventId(UUID.randomUUID().toString())
                .withOwnerId(input.getHandlerContext().eventHeaders().ownerId())
                .withPublisher(input.getHandlerContext().eventHeaders().publisher())
                .withTimestamp(new Date().getTime());

        responseHeaderV1.withIsErr(false)
                .withEventName(this.replyTopic)
                .withContext(contextV1)
                .withLicensePlate(input.handlerContext.eventHeaders().licensePlate())
                .withLocalizationCode(input.handlerContext.eventHeaders().localizationCode())
                .withOwnerId(input.getHandlerContext().eventHeaders().ownerId());

        DeliveryOptions options = new DeliveryOptions();
        options.addHeader("headerJson", Json.encode(responseHeaderV1));

        return Pair.of(options, Json.encode(input.getPayload()));
    }

    private void reply(Try<IntermediateRequest<V>> input) {
        input.onSuccess(i -> {
            var msg = createSuccessMessage(i);
            i.getEvent().reply(msg.getRight(), msg.getLeft());
        }).onFailure(e -> {
            var msg = createErrorMessage(e);
            Try.ofNullable(e)
                    .filter(x -> x instanceof HandlerException)
                    .map(HandlerException.class::cast)
                    .onSuccess(except -> except.getEvent().reply(msg.getRight(), msg.getLeft()))
                    .onFailure(() -> logger
                            .error("Unknown event handling failure for topic [" + topic + "]", e));
        });
    }

    private Try<Context> doesTopicMatch(Context context, Message<String> event) {
        return Try.ofNullable(context.eventHeaders())
                .map(EventHeaders::eventTopic)
                .filter(messageType -> StringUtils.isNotEmpty(messageType) && messageType
                        .equals(topic))
                .map(x -> context)
                .recover(e -> handleMismatchedTopic(context, event));
    }

    private String retrieveBodyFromS3IfNecessary(Context eventContext, String payload) {
        // return messageHelper.retrieveBodyFromS3IfNecessary(jsonMessage, requestClazz);
        return payload;
    }

    public static class IntermediateRequest<X> {
        private final Message<String> event;
        private final Context handlerContext;
        private final X payload;

        IntermediateRequest(Message<String> event, Context handlerContext, X payload) {
            this.event = event;
            this.handlerContext = handlerContext;
            this.payload = payload;
        }

        Message<String> getEvent() {
            return event;
        }

        Context getHandlerContext() {
            return handlerContext;
        }

        X getPayload() {
            return payload;
        }
    }
}
