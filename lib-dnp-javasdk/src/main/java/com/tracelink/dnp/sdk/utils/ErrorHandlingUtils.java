package com.tracelink.dnp.sdk.utils;

import com.google.common.collect.Lists;
import com.google.common.collect.Maps;
import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.api.exceptions.AccessDeniedException;
import com.tracelink.dnp.api.exceptions.BadGatewayException;
import com.tracelink.dnp.api.exceptions.BadRequestException;
import com.tracelink.dnp.api.exceptions.ConflictException;
import com.tracelink.dnp.api.exceptions.DnpException;
import com.tracelink.dnp.api.exceptions.ForbiddenException;
import com.tracelink.dnp.api.exceptions.GatewayTimeoutException;
import com.tracelink.dnp.api.exceptions.InternalServerErrorException;
import com.tracelink.dnp.api.exceptions.NotFoundException;
import com.tracelink.dnp.api.exceptions.ServiceTemporaryUnavailableException;
import com.tracelink.dnp.pojos.headers.HeaderContextV2;
import com.tracelink.dnp.pojos.headers.internalresponseheaderv2.HeadersInternalResponseHeaderV2;
import com.tracelink.dnp.sdk.events.impl.HandlerReturn;
import com.tracelink.dnp.sdk.exceptions.HandlerException;
import com.tracelink.dnp.utils.functional.Try;
import com.tracelink.wv.client.exception.WvClientException;
import io.vertx.core.eventbus.DeliveryOptions;
import io.vertx.core.json.Json;
import io.vertx.reactivex.core.eventbus.Message;
import java.util.Map;
import org.apache.commons.lang3.StringUtils;
import org.apache.commons.lang3.tuple.Pair;

import javax.annotation.Nonnull;
import java.util.Objects;
import java.util.UUID;

import static com.tracelink.dnp.utils.DnpUtils.utcNow;

public class ErrorHandlingUtils {

    public ErrorHandlingUtils() {
    }

    /**
     * Helper Function For Creating DNP Style Exception
     *
     * @param exception DNP Exception Encountered defined in api-dnp-java
     * @param event     Name Of the Event
     * @param topic     FQN
     * @return HandlerException
     */
    public HandlerException createDnpError(@Nonnull DnpException exception,
                                           @Nonnull Message<String> event,
                                           String topic) {
        HandlerReturn data = createDnpErrorReturn(exception, event, topic)
                .getOrElseGet(e -> new HandlerReturn(event, topic, Lists.newArrayList(e, exception),
                        e.getMessage(), InternalServerErrorException.class.getSimpleName()));
        return new HandlerException(data);
    }


    /**
     * Helper Function For Creating DNP Style Exception
     *
     * @param exception DNP Exception Encountered defined in api-dnp-java
     * @param event     Name Of the Event
     * @param topic     FQN
     * @return HandlerReturn
     */
    public Try<HandlerReturn> createDnpErrorReturn(@Nonnull DnpException exception,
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

    /**
     * Helper method to create failure response
     *
     * @param exception  Exception raised
     * @param topic      request topic
     * @param replyTopic replyTopic
     * @param log        ContextLogger
     * @return Pair of DeliveryOptions and Payload
     */
    public Pair<DeliveryOptions, String> createErrorMessage(Throwable exception, String topic, String replyTopic,
                                                            ContextLogger log) {
        Try<HandlerException> handlerException = Try.ofNullable(exception)
                .filter(x -> x instanceof HandlerException || x.getCause() instanceof HandlerException)
                .map(obj -> {
                    if (obj instanceof HandlerException) {
                        return (HandlerException) obj;
                    } else {
                        return (HandlerException) obj.getCause();
                    }
                })
                .onFailure(() -> log.error("Unknown event handling failure for topic [" + topic + "]", exception))
                .recover(ex -> new HandlerException(exception));

        HeaderContextV2 contextV1 = new HeaderContextV2()
                .withEventId(UUID.randomUUID().toString())
                .withOwnerId("")
                .withPublisher("")
                .withTimestamp(utcNow());

        HeadersInternalResponseHeaderV2 responseHeaderV1 = new HeadersInternalResponseHeaderV2()
                .withIsErr(true)
                .withExceptionName(handlerException
                        .map(HandlerException::getExceptionName)
                        .orElse(InternalServerErrorException.class.getSimpleName()))
                .withErrCode(handlerException
                        .map(HandlerException::getErrorCode)
                        .orElse(InternalServerErrorException.class.getSimpleName()))
                .withErrArgs(handlerException.map(HandlerException::getErrorArguments)
                        .orElse(Maps.newHashMap()))
                .withErrMsg(getErrorMessageFromException(handlerException, exception))
                .withErrResourceKey(handlerException
                        .map(HandlerException::getErrResourceKey)
                        .orElse(StringUtils.EMPTY))
                .withEventName(replyTopic)
                .withContext(contextV1)
                .withLicensePlate(log.getLicensePlate())
                .withLocalizationCode("");

        String headerJson = Json.encode(responseHeaderV1);
        DeliveryOptions options = new DeliveryOptions();
        options.addHeader("headerJson", headerJson);

        log.info("Replying with error response {}", headerJson);
        return Pair.of(options, "");
    }

    /**
     * Helper method that takes an internal response header with isErr and converts it to a DnpException.
     *
     * @param header    Internal header
     * @param logger    Logger
     * @param throwable Exception that occurred if header is null
     * @return DnpException, or null if header not isErr
     */
    public DnpException convertHeaderToException(HeadersInternalResponseHeaderV2 header,
                                                 ContextLogger logger,
                                                 Throwable throwable) {
        DnpException dnpException;
        if (header != null && header.getIsErr()) {
            String exceptionClassName;
            String exceptionName = header.getExceptionName();
            if (StringUtils.isEmpty(exceptionName)) {
                // Determine exception name based on error code
                // Support backwards compatibility with old style NNN_ERROR_TEXT
                String code = header.getErrCode().split("_")[0];
                switch (code) {
                    case "400":
                        exceptionClassName = BadRequestException.class.getName();
                        break;
                    case "401":
                        exceptionClassName = AccessDeniedException.class.getName();
                        break;
                    case "403":
                        exceptionClassName = ForbiddenException.class.getName();
                        break;
                    case "404":
                        exceptionClassName = NotFoundException.class.getName();
                        break;
                    case "409":
                        exceptionClassName = ConflictException.class.getName();
                        break;
                    case "500":
                        exceptionClassName = InternalServerErrorException.class.getName();
                        break;
                    case "502":
                        exceptionClassName = BadGatewayException.class.getName();
                        break;
                    case "503":
                        exceptionClassName = ServiceTemporaryUnavailableException.class.getName();
                        break;
                    case "504":
                        exceptionClassName = GatewayTimeoutException.class.getName();
                        break;
                    default:
                        logger.warn("Missing exception mapping for code: " + code);
                        exceptionClassName = InternalServerErrorException.class.getName();
                        break;
                }
            } else {
                exceptionClassName = "com.tracelink.dnp.api.exceptions." + exceptionName;
            }

            dnpException = Try.of(() -> Class.forName(exceptionClassName))
                    .mapTry(clazz -> {
                        if (StringUtils.isNotEmpty(header.getErrResourceKey())) {
                            var con = clazz.getConstructor(String.class, Map.class);
                            return con.newInstance(header.getErrResourceKey(), header.getErrArgs());
                        } else {
                            var con = clazz.getConstructor(String.class);
                            return con.newInstance(header.getErrMsg());
                        }
                    })
                    .mapTry(ex -> (DnpException) ex)
                    .getOrElseGet(ex -> {
                        String msg = String.format("Unable to convert internal header to DnpException, "
                                        + "code=[%s] name=[%s] msg=[%s]",
                                header.getErrCode(), header.getExceptionName(), header.getErrMsg());
                        logger.error(msg, ex);
                        return new InternalServerErrorException(header.getErrMsg());
                    });
        } else {
            dnpException = new InternalServerErrorException(throwable.getMessage(), throwable);
        }

        return dnpException;
    }

    /**
     * Helper method that takes a Throwable and returns its error code.
     *
     * @param ex Throwable
     * @return errorCode
     */
    public static String getErrorCode(Throwable ex) {
        if (ex instanceof BadRequestException) {
            return "400";
        } else if (ex instanceof AccessDeniedException) {
            return "401";
        } else if (ex instanceof ForbiddenException) {
            return "403";
        } else if (ex instanceof NotFoundException) {
            return "404";
        } else if (ex instanceof ConflictException) {
            return "409";
        } else if (ex instanceof WvClientException || ex instanceof InternalServerErrorException) {
            return "500";
        } else if (ex instanceof BadGatewayException) {
            return "502";
        } else if (ex instanceof ServiceTemporaryUnavailableException) {
            return "503";
        } else if (ex instanceof GatewayTimeoutException) {
            return "504";
        } else {
            return "400";
        }
    }

    /**
     * Map an exception name to a DnpException.
     *
     * @param exception - Exception name
     * @param msg       - Exception message
     * @param logger    - Logger
     * @return DnpException for exception name; InternalServerErrorException if exception name is not found
     */
    public DnpException mapException(String exception, String msg, ContextLogger logger) {
        return mapException(exception, msg)
                .onFailure(ex -> logger.error("Failed to map DnpException from: " + exception, ex))
                .getOrElseGet(ex -> new InternalServerErrorException(msg, new ClassCastException(exception)));
    }

    /**
     * Map an exception name to a DnpException.
     *
     * @param exception - Exception name
     * @param msg       - Exception message
     * @return DnpException for exception name; Try.Failure if exception name is not found
     */
    public static Try<DnpException> mapException(String exception, String msg) {
        return mapException("com.tracelink.dnp.api.exceptions.", exception, msg)
                .recoverWith(ex -> mapException("com.tracelink.dnp.sdk.exceptions.", exception, msg));
    }

    /**
     * Map an exception name to a DnpException.
     *
     * @param packageName - Package name
     * @param exception   - Exception name
     * @param msg         - Exception message
     * @return DnpException for exception name; Try.Failure if exception name is not found
     */
    private static Try<DnpException> mapException(String packageName, String exception, String msg) {
        return Try.of(() -> Class.forName(packageName + exception))
                .mapTry(cls -> cls.getConstructor(String.class))
                .mapTry(con -> (DnpException) con.newInstance(msg));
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


}
