package com.tracelink.tde.sdk.events;

import com.google.common.collect.Lists;
import com.google.common.collect.Sets;
import com.tracelink.tde.api.TLEventHandler;
import com.tracelink.tde.api.TLEventHandlerReactive;
import com.tracelink.tde.api.TLObject;
import com.tracelink.tde.api.context.Context;
import com.tracelink.tde.api.exceptions.HandlerErrorCode;
import com.tracelink.tde.api.exceptions.HttpCodedException;
import com.tracelink.tde.sdk.context.DefaultContext;
import com.tracelink.tde.sdk.exceptions.HandlerException;
import com.tracelink.tde.sdk.functional.Try;
import com.tracelink.tde.sdk.models.RequestHeaderV1;
import com.tracelink.tde.sdk.utils.JsonSchemaManager;
import io.reactivex.Maybe;
import io.reactivex.Observable;
import io.reactivex.Observer;
import io.reactivex.disposables.Disposable;
import io.vertx.core.json.Json;
import io.vertx.core.logging.Logger;
import io.vertx.core.logging.LoggerFactory;
import io.vertx.reactivex.core.Vertx;
import io.vertx.reactivex.core.eventbus.Message;
import org.apache.commons.lang3.StringUtils;
import org.apache.commons.lang3.tuple.Pair;
import org.apache.commons.lang3.tuple.Triple;

import java.util.Optional;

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
    private Class<T> requestClass;
    private Class<V> responseClass;
    private String topic;
    private String className;
    private Vertx vertx;
    private Logger logger = LoggerFactory.getLogger(TLEventProcessor.class);

    public TLEventProcessor(Vertx vertx, TLEventHandler<T, V> eventHandler, String topic, Class<T> requestClass, Class<V> responseClass) {
        this.className = getClass().getSimpleName();
        this.topic = topic;
        this.handler = eventHandler;
        this.requestClass = requestClass;
        this.responseClass = responseClass;
        this.useReactive = false;
        this.vertx = vertx;
    }

    public TLEventProcessor(Vertx vertx, TLEventHandlerReactive<T, V> eventHandler, String topic, Class<T> requestClass, Class<V> responseClass) {
        this.className = getClass().getSimpleName();
        this.topic = topic;
        this.handlerReactive = eventHandler;
        this.requestClass = requestClass;
        this.responseClass = responseClass;
        this.useReactive = true;
        this.vertx = vertx;
    }

    public void register() {
        vertx.eventBus().<String>consumer(topic)
                .toObservable()
                .map(this::extractHeadersAndBuildContext)
                .map(this::resolveS3PayloadIfNeeded)
                .map(this::validateJson)
                .flatMap(this::invokeHandler)
                .doOnNext(this::replySuccess)
                .doOnError(this::handleError)

                .subscribe();
    }

    private void handleError(Throwable e) {
        if (e instanceof HandlerException) {
            ((HandlerException) e).getEvent().reply(((HandlerException) e).getResponseMsg());
        } else {
            logger.error("Unknown event handling failure for topic [" + topic + "]", e);
        }
    }

    private Try<RequestHeaderV1> getHeaders(Message<String> event) {
        String headerJson = Optional.ofNullable(event.headers())
                .map(multimap -> multimap.get("headerJson"))
                .orElse("");
        return Try.of(() -> Json.decodeValue(headerJson, RequestHeaderV1.class));
    }

    public Triple<Message<String>, Context, String> extractHeadersAndBuildContext(Message<String> event) throws HandlerException {
        try {
            String payload = event.body();
            Try<RequestHeaderV1> headers = getHeaders(event);
            if (headers.isFailure()) {
                String errMsg = className + " can not handle the '" + topic + "' event. No event header.";
                logger.warn(errMsg);
                throwError(TRANSPORT_ERROR_CODE_400, new IllegalArgumentException(errMsg), event);
            }

            Context handlerContext = new DefaultContext(headers.get());
            if (doesTopicMatch(handlerContext.eventHeaders().eventTopic())) {
                return Triple.of(event, handlerContext, payload);
//            retVal = processRawEvent(handlerContext, payload);
            } else if (StringUtils.isNotEmpty(handlerContext.eventHeaders().eventTopic())) {
                String errMsg = className + " can not handle the '" + topic + "' event.";
                logger.warn(errMsg);
                throwError(TRANSPORT_ERROR_CODE_400, new IllegalArgumentException(errMsg), event);
            } else {
                String errMsg = className + " can not handle event with no type.";
                logger.warn(errMsg);
                throwError(TRANSPORT_ERROR_CODE_400, new IllegalArgumentException(errMsg), event);
            }

            String errMsg = className + " Failed to handle message.";
            throwError(TRANSPORT_ERROR_CODE_500, new IllegalArgumentException(errMsg), event);
        } catch (Exception e) {
            if (e instanceof HandlerException) {
                throw e;
            } else {
                throwError(TRANSPORT_ERROR_CODE_500, e, event);
            }
        }

        return null;
    }

    public Triple<Message<String>, Context, String> resolveS3PayloadIfNeeded(Triple<Message<String>, Context, String> input) throws HandlerException {
        try {
            String resolvedPayload = Try.of(() -> retrieveBodyFromS3IfNecessary(input.getMiddle(), input.getRight()))
                    .onFailure(e -> logger.error("Failed to retrieve large message body", e))
                    .orElse("");

            return Triple.of(input.getLeft(), input.getMiddle(), resolvedPayload);
        } catch (Exception e) {
            if (e instanceof HandlerException) {
                throw e;
            } else {
                throwError(TRANSPORT_ERROR_CODE_500, e, input.getLeft());
            }
        }
        return null;
    }

    public Triple<Message<String>, Context, String> validateJson(Triple<Message<String>, Context, String> input) throws HandlerException {
//        try {
//            JsonSchemaManager.validateJson(input.getRight(), topic);
//        } catch (Exception e) {
//            logger.error("Error validating json for topic [" + topic + "]", e);
//            throwError(TRANSPORT_ERROR_CODE_400, e, input.getLeft());
//        }

        return input;
    }

    public Observable<Triple<Message<String>, Context, V>> invokeHandler(Triple<Message<String>, Context, String> input) throws HandlerException {
        try {
            String payload = input.getRight();
            Message<String> event = input.getLeft();
            Context handlerContext = input.getMiddle();

            T request = Json.decodeValue(payload, requestClass);
            Maybe<Triple<Message<String>, Context, V>> output = Maybe.empty();
            if (useReactive) {
                    output = Maybe.fromCallable(() -> handlerReactive.processEvent(handlerContext, request))
                            .map(response -> Triple.of(event, handlerContext, response))
                            .onErrorResumeNext(e -> {
                                if (e instanceof HttpCodedException) {
                                    HttpCodedException hce = (HttpCodedException) e;
                                    if (hce.getCause() != null) {
                                        logger.error("Event handling failed for topic [" + topic + "]", e);
                                        return Maybe.error(createError(hce.getErrorCode(), hce.getCause(), input.getLeft()));
                                    } else {
                                        return Maybe.error(createErrorNoStackTrace(hce.getErrorCode(), hce.getErrorMessage(), input.getLeft()));
                                    }
                                } else if (e instanceof HandlerException) {
                                    return Maybe.error(e);
                                } else {
                                    return Maybe.error(createError(TRANSPORT_ERROR_CODE_500, e, input.getLeft()));
                                }
                            });

            } else {

                output = vertx.rxExecuteBlocking(future -> {
                    try {
                        V response = handler.processEvent(handlerContext, request);
                        future.complete(Triple.of(event, handlerContext, response));
                    } catch (Exception e) {
                        if (e instanceof HttpCodedException) {
                            HttpCodedException hce = (HttpCodedException) e;
                            if (hce.getCause() != null) {
                                logger.error("Event handling failed for topic [" + topic + "]", e);
                                future.fail(createError(hce.getErrorCode(), hce.getCause(), event));
                            } else {
                                future.fail(createErrorNoStackTrace(hce.getErrorCode(), hce.getErrorMessage(), event));
                            }
                        } else if (e instanceof HandlerException) {
                            future.fail(e);
                        } else {
                            future.fail(createError(TRANSPORT_ERROR_CODE_500, e, input.getLeft()));
                        }
                    }

                });
            }

            return output.toObservable();
        } catch (Exception e) {
            if (e instanceof HttpCodedException) {
                HttpCodedException hce = (HttpCodedException) e;
                if (hce.getCause() != null) {
                    logger.error("Event handling failed for topic [" + topic + "]", e);
                    throwError(hce.getErrorCode(), hce.getCause(), input.getLeft());
                } else {
                    throwErrorNoStackTrace(hce.getErrorCode(), hce.getErrorMessage(), input.getLeft());
                }
            } else if (e instanceof HandlerException) {
                throw e;
            } else {
                throwError(TRANSPORT_ERROR_CODE_500, e, input.getLeft());
            }
        }

        return null;
    }

    //    protected Try<String> validateJson(String messageBody, String messageType) {
//        return Try.run(() -> JsonSchemaManager.validateJson(messageBody, messageType))
//                .map(() -> Try.success(messageBody))
//                .getOrElseGet(Try::failure);
//    }

    private HandlerException createError(String errorCode, Throwable exception, Message<String> event) {
        HandlerReturn handlerReturn = new HandlerReturn(event, topic, Lists.newArrayList(exception), exception.getMessage(), errorCode);
        return new HandlerException(handlerReturn);
    }

    private HandlerException createErrorNoStackTrace(String errorCode, String message, Message<String> event) {
        HandlerReturn handlerReturn = new HandlerReturn(event, topic, Lists.newArrayList(), message, errorCode);
        return new HandlerException(handlerReturn);
    }

    private void throwErrorNoStackTrace(String errorCode, String message, Message<String> event) throws HandlerException {
        throw createErrorNoStackTrace(errorCode, message, event);
    }

    private void throwError(String errorCode, Throwable exception, Message<String> event) throws HandlerException {
        throw createError(errorCode, exception, event);
    }

    private void replySuccess(Triple<Message<String>, Context, V> input) {
        // TODO build header
        input.getLeft().reply(Json.encode(input.getRight()));
    }

    protected boolean doesTopicMatch(String messageType) {
        return StringUtils.isNotEmpty(messageType) && messageType.equals(topic);
    }

    private String retrieveBodyFromS3IfNecessary(Context eventContext, String payload) {
//        return messageHelper.retrieveBodyFromS3IfNecessary(jsonMessage, requestClazz);
        return payload;
    }
}
