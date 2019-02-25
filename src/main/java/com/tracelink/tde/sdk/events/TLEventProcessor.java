package com.tracelink.tde.sdk.events;

import com.github.fge.jsonschema.core.exceptions.ProcessingException;
import com.google.common.collect.Lists;
import com.tracelink.tde.api.TLEventHandler;
import com.tracelink.tde.api.TLEventHandlerReactive;
import com.tracelink.tde.api.TLObject;
import com.tracelink.tde.api.annotation.TLHandler;
import com.tracelink.tde.api.context.AWSClient;
import com.tracelink.tde.api.context.Clients;
import com.tracelink.tde.api.context.Context;
import com.tracelink.tde.api.context.EventHeaders;
import com.tracelink.tde.api.context.S3Client;
import com.tracelink.tde.api.exceptions.HandlerErrorCode;
import com.tracelink.tde.api.exceptions.HttpCodedException;
import com.tracelink.tde.pojos.headers.HeaderContextV1;
import com.tracelink.tde.pojos.headers.internalrequestheaderv1.HeadersInternalRequestHeaderV1;
import com.tracelink.tde.pojos.headers.internalresponseheaderv1.HeadersInternalResponseHeaderV1;
import com.tracelink.tde.sdk.annotations.AnnotationProcessor;
import com.tracelink.tde.sdk.awsclient.TLAwsClient;
import com.tracelink.tde.sdk.context.DefaultClients;
import com.tracelink.tde.sdk.context.DefaultContext;
import com.tracelink.tde.sdk.event.client.TLEventClient;
import com.tracelink.tde.sdk.exceptions.HandlerException;
import com.tracelink.tde.sdk.functional.Try;
import com.tracelink.tde.sdk.awsclient.TLS3ClientRegistry;
import com.tracelink.tde.sdk.utils.JsonSchemaManager;
import com.tracelink.tde.sdk.utils.TLLogger;
import com.tracelink.tde.sdk.utils.TypeReferenceWrapper;
import io.reactivex.Maybe;
import io.reactivex.Observable;
import io.vertx.core.eventbus.DeliveryOptions;
import io.vertx.core.json.Json;
import io.vertx.core.logging.Logger;
import io.vertx.core.logging.LoggerFactory;
import io.vertx.reactivex.core.Vertx;
import io.vertx.reactivex.core.eventbus.Message;
import io.vertx.reactivex.core.eventbus.MessageConsumer;
import org.apache.commons.lang3.StringUtils;

import javax.annotation.Nonnull;
import java.util.Date;
import java.util.Objects;
import java.util.Optional;
import java.util.UUID;

import static java.lang.String.format;

public class TLEventProcessor<T extends TLObject, V extends TLObject> {

    public static final String TRANSPORT_SUCCESS_CODE_200 = HandlerErrorCode._200_OK.toString();
    public static final String TRANSPORT_ERROR_CODE_400 = HandlerErrorCode._400_BAD_REQUEST.toString();
    public static final String TRANSPORT_ERROR_CODE_401 = HandlerErrorCode._401_ACCESS_DENIED.toString();
    public static final String TRANSPORT_ERROR_CODE_403 = HandlerErrorCode._403_FORBIDDEN.toString();
    public static final String TRANSPORT_ERROR_CODE_404 = HandlerErrorCode._404_NOT_FOUND.toString();
    public static final String TRANSPORT_ERROR_CODE_500 = HandlerErrorCode._500_INTERNAL_SERVER_ERROR.toString();
    public static final String TRANSPORT_ERROR_CODE_501 = HandlerErrorCode._501_NOT_IMPLEMENTED.toString();

    private TLEventHandler<T, V> handler;
    private TLEventHandlerReactive<T, V> handlerReactive;
    private boolean useReactive = false;
    private TypeReferenceWrapper<T> requestClass;
    private TypeReferenceWrapper<V> responseClass;
    private String topic;
    private String replyTopic;
    private String className;
    private Vertx vertx;
    private JsonSchemaManager schemaManager = JsonSchemaManager.getInstance();
    private Logger logger = LoggerFactory.getLogger(TLEventProcessor.class);

    /**
     * Constructor for non reactive handler
     * @param vertx - vertx context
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
    }

    /**
     * Constructor for reactive handler
     * @param vertx - vertx context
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
    }

    private Try<TLHandler> getAnnotationInformation() {
        Class<?> handlerClass;
        if (useReactive) {
            handlerClass = handlerReactive.getClass();
        } else {
            handlerClass = handler.getClass();
        }
        AnnotationProcessor annotationProcessor = new AnnotationProcessor(this.getClass().getClassLoader());
        return annotationProcessor.getAnnotation(handlerClass, TLHandler.class);
    }

    /**
     * Register processor with the event bus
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
            final MessageConsumer<String> consumer = vertx.eventBus().<String>consumer(topic);
            consumer
                    .toObservable()
                    .doOnEach(x -> logger.info("Received message"))
                    .map(this::extractHeadersAndBuildContext)
                    .map(this::resolveS3PayloadIfNeeded)
                    .map(this::validateJson)
                    .flatMap(this::invokeHandler)
                    .doOnNext(this::replySuccess)
                    .doOnError(this::handleError)
                    .subscribe();
            logger.info(format("Registered event handler [%s]", topic));
            return Try.success(consumer);
        }
    }

    private Try<HandlerException> handleError(Throwable exception) {
        Try<HandlerException> handlerException = Try.fromOptional(Optional.ofNullable(exception))
                .filter(x -> x instanceof HandlerException)
                .map(HandlerException.class::cast)
                .onFailure(() -> logger.error("Unknown event handling failure for topic [" + topic + "]",
                        exception));

        if (handlerException.isFailure()) {
            return handlerException;
        }

        HeadersInternalResponseHeaderV1 responseHeaderV1 = new HeadersInternalResponseHeaderV1();
        HeaderContextV1 contextV1 = new HeaderContextV1();
        contextV1.withEventId(UUID.randomUUID().toString())
                .withOwnerId("")
                .withPublisher("")
                .withTimestamp(new Date().getTime());

        responseHeaderV1.withIsErr(true)
                .withErrCode(handlerException.get().getErrorCode())
                .withErrMsg(handlerException.get().getResponseMsg())
                .withEventName(this.replyTopic)
                .withEventVersion(StringUtils.substringAfterLast(this.replyTopic, ":"))
                .withContext(contextV1)
                .withLicensePlate("")
                .withLocalizationCode("");

        DeliveryOptions options = new DeliveryOptions();
        options.addHeader("headerJson", Json.encode(responseHeaderV1));

        handlerException.get().getEvent().reply("", options);
        return handlerException;
    }

    private Try<HeadersInternalRequestHeaderV1> getHeaders(Message<String> event) {
        return Try.fromOptional(Optional.ofNullable(event.headers()))
                .map(multimap -> multimap.get("headerJson"))
                .filterTry(Objects::nonNull)
                .flatMapTry(json -> schemaManager.validateJson(json, "headers--internal-request-header--v1"))
                .mapTry(x -> Json.decodeValue(x, HeadersInternalRequestHeaderV1.class));
    }

    private HandlerException handleMismatchedTopic(Context handlerContext, Message<String> event) {
        return Optional.ofNullable(handlerContext)
                .map(Context::eventHeaders)
                .map(EventHeaders::eventTopic)
                .filter(StringUtils::isNotEmpty)
                .map(eventTopic -> {
                    String errMsg = className + " can not handle the '" + eventTopic + "' event.";
                    logger.warn(errMsg);
                    return createError(TRANSPORT_ERROR_CODE_400, new IllegalArgumentException(errMsg), event);
                })
                .orElse(
                        createError(TRANSPORT_ERROR_CODE_400,
                                new IllegalArgumentException(className + " can not handle event with no type."), event)
                );
    }

    private IntermediateRequest<String> extractHeadersAndBuildContext(Message<String> event) throws HandlerException {

        // Try to get headers
        HeadersInternalRequestHeaderV1 headers = getHeaders(event)
                .orElseThrow(e -> {
                    String errMsg;
                    if (Objects.nonNull(e) && e instanceof ProcessingException) {
                        String validationError = ((ProcessingException) e).getProcessingMessage().getMessage();
                        errMsg = format("%s can not handle the '%s' event. Header validation failed [%s]",
                                className, topic, validationError);
                    } else {
                        errMsg = className + " can not handle the '" + topic + "' event. No event header.";
                    }

                    logger.warn(errMsg);
                    return createError(TRANSPORT_ERROR_CODE_400, new IllegalArgumentException(errMsg), event);
                });

        // Sanitize input and get body
        String payload = Optional.ofNullable(event)
                .map(Message::body)
                .orElse("");

        // TODO Build Context
        TLEventClient tlEventClient = new TLEventClient(vertx);
        AWSClient awsClient = new TLAwsClient();
        Clients clients = new DefaultClients(tlEventClient, awsClient, null);
        Context handlerContext = new DefaultContext(headers, clients);


        // Check topic is correct
        return Optional.ofNullable(handlerContext.eventHeaders())
                .map(EventHeaders::eventTopic)
                .filter(this::doesTopicMatch)
                .map(x -> new IntermediateRequest<>(event, handlerContext, payload))
                .orElseThrow(() -> handleMismatchedTopic(handlerContext, event));
    }

    private IntermediateRequest<String> resolveS3PayloadIfNeeded(IntermediateRequest<String> input)
        throws HandlerException {

        String resolvedPayload = Try.of(() -> retrieveBodyFromS3IfNecessary(input.getHandlerContext(),
                input.getPayload()))
                .orElseThrow(e -> {
                    logger.error("Failed to retrieve large message body", e);
                    return createError(TRANSPORT_ERROR_CODE_500, e, input.getEvent());
                });

        return new IntermediateRequest<>(input.getEvent(), input.getHandlerContext(), resolvedPayload);
    }

    private IntermediateRequest<String> validateJson(IntermediateRequest<String> input) throws HandlerException {
        // TODO Enable validate JSON
        //        Try.run(() -> JsonSchemaManager.validateJson(input.getPayload(), topic))
        //                .orElseThrow(e -> createError(TRANSPORT_ERROR_CODE_400, e, input.getEvent()));
        return input;
    }

    private HandlerException handleException(Throwable exception, Message<String> event) {
        if (exception instanceof HttpCodedException) {
            HttpCodedException hce = (HttpCodedException) exception;
            if (hce.getCause() != null) {
                logger.error("Event handling failed for topic [" + topic + "]", exception);
                return createError(hce.getErrorCode(), hce.getCause(), event);
            } else {
                return createErrorNoStackTrace(hce.getErrorCode(), hce.getErrorMessage(), event);
            }
        } else if (exception instanceof HandlerException) {
            return (HandlerException) exception;
        } else {
            logger.error("Event handling failed for topic [" + topic + "]", exception);
            return createError(TRANSPORT_ERROR_CODE_500, exception, event);
        }
    }

    private Observable<IntermediateRequest<V>> invokeHandler(IntermediateRequest<String> input)
        throws HandlerException {

        T request = Try.of(() -> Json.decodeValue(input.getPayload(), requestClass))
                .orElseThrow(e -> createError(TRANSPORT_ERROR_CODE_400, e, input.getEvent()));

        if (useReactive) {
            return Maybe.fromCallable(() -> handlerReactive.processEvent(input.getHandlerContext(), request))
                    .map(response -> new IntermediateRequest<>(input.getEvent(), input.getHandlerContext(), response))
                    .onErrorResumeNext(e -> {
                        return Maybe.error(handleException(e, input.getEvent()));
                    })
                    .toObservable();
        } else {
            return vertx.<IntermediateRequest<V>>rxExecuteBlocking(future ->
                    Try.of(() -> handler.processEvent(input.getHandlerContext(), request))
                            .onSuccess(response -> future.complete(new IntermediateRequest<>(input.getEvent(),
                                    input.getHandlerContext(), response)))
                            .onFailure(e -> future.fail(handleException(e, input.getEvent()))), false)
                    .toObservable();
        }
    }

    private HandlerException createError(@Nonnull String errorCode, @Nonnull Throwable exception,
                                  @Nonnull Message<String> event) {
        HandlerReturn data = createErrorReturn(errorCode, exception, event)
                .getOrElseGet(e -> new HandlerReturn(event, topic, Lists.newArrayList(e, exception),
                        e.getMessage(), TRANSPORT_ERROR_CODE_500));

        return new HandlerException(data);
    }

    private Try<HandlerReturn> createErrorReturn(@Nonnull String errorCode, @Nonnull Throwable exception,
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

    private Try<HandlerReturn> createErrorReturnNoStack(@Nonnull String errorCode, @Nonnull String message,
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

        return Try.of(() -> new HandlerReturn(event, topic, Lists.newArrayList(), message, errorCode));
    }

    private HandlerException createErrorNoStackTrace(String errorCode, String message, Message<String> event) {
        HandlerReturn data = createErrorReturnNoStack(errorCode, message, event)
                .getOrElseGet(e -> new HandlerReturn(event, topic, Lists.newArrayList(e),
                        e.getMessage(), TRANSPORT_ERROR_CODE_500));

        return new HandlerException(data);
    }

    private void replySuccess(IntermediateRequest<V> input) {
        // TODO build header
        HeadersInternalResponseHeaderV1 responseHeaderV1 = new HeadersInternalResponseHeaderV1();
        HeaderContextV1 contextV1 = new HeaderContextV1();
        contextV1.withEventId(UUID.randomUUID().toString())
                .withOwnerId(input.getHandlerContext().eventHeaders().ownerId())
                .withPublisher(input.getHandlerContext().eventHeaders().publisher())
                .withTimestamp(new Date().getTime());

        responseHeaderV1.withIsErr(false)
                .withEventName(this.replyTopic)
                .withEventVersion(StringUtils.substringAfterLast(this.replyTopic, ":"))
                .withContext(contextV1)
                .withLicensePlate(input.handlerContext.eventHeaders().licensePlate())
                .withLocalizationCode(input.handlerContext.eventHeaders().localizationCode())
                .withOwnerId(input.getHandlerContext().eventHeaders().ownerId());

        DeliveryOptions options = new DeliveryOptions();
        options.addHeader("headerJson", Json.encode(responseHeaderV1));
        input.getEvent().reply(Json.encode(input.getPayload()), options);
    }

    private boolean doesTopicMatch(String messageType) {
        return StringUtils.isNotEmpty(messageType) && messageType.equals(topic);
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
