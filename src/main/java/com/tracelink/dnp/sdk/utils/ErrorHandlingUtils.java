package com.tracelink.dnp.sdk.utils;

import com.google.common.collect.Lists;
import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.api.exceptions.DnpException;
import com.tracelink.dnp.api.exceptions.HttpCodedException;
import com.tracelink.dnp.api.exceptions.InternalServerErrorException;
import com.tracelink.dnp.sdk.events.impl.HandlerReturn;
import com.tracelink.dnp.sdk.exceptions.HandlerException;
import com.tracelink.dnp.utils.functional.Try;
import io.vertx.reactivex.core.eventbus.Message;

import javax.annotation.Nonnull;
import java.util.Objects;

public class ErrorHandlingUtils {
    private ContextLogger defaultLogger;

    public ErrorHandlingUtils(ContextLogger defaultLogger) {
        this.defaultLogger = defaultLogger;
    }

    /**
     * Helper Function For Creating HTTPCoded Style Exception
     * Deprecated WIll be removed in Edison 3
     * Use DNPError
     * @param errorCode Handler Error Code
     * @param exception Exception Encountered
     * @param event Name Of the Event
     * @param topic FQN
     * @return HandlerException
     */
    @Deprecated
    public HandlerException createError(@Nonnull String errorCode,
                                        @Nonnull Throwable exception,
                                        @Nonnull Message<String> event,
                                        String topic) {
        HandlerReturn data = createErrorReturn(errorCode, exception, event, topic)
                .getOrElseGet(e -> new HandlerReturn(event, topic, Lists.newArrayList(e, exception),
                        e.getMessage(), InternalServerErrorException.class.getSimpleName()));
        return new HandlerException(data);
    }

    /**
     * Helper Function For Creating HTTPCoded Style Exception
     * Deprecated WIll be removed in Edison 3
     * Use DNPError
     * @param exception Exception Encountered
     * @param event Name Of the Event
     * @param topic FQN
     * @return HandlerException
     */
    // TODO Backward Compatibility for Edison 2 need to remove this in Edison 3,
    @Deprecated
    public HandlerException createError(@Nonnull HttpCodedException exception,
                                        @Nonnull Message<String> event,
                                        String topic) {
        return createError(exception.getErrorCode(), exception, event, topic);
    }

    /**
     * Helper Function For Creating DNP Style Exception
     * @param exception DNP Exception Encountered defined in api-dnp-java
     * @param event Name Of the Event
     * @param topic FQN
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
     * Helper Function For Creating HTTPCoded Style Exception
     * Deprecated WIll be removed in Edison 3
     * Use DNPError
     * @param errorCode Handler Error Code
     * @param exception Exception Encountered
     * @param event Name Of the Event
     * @param topic FQN
     * @return HandlerReturn
     */
    @Deprecated
    public Try<HandlerReturn> createErrorReturn(@Nonnull String errorCode,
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

    /**
     * Helper Function For Creating DNP Style Exception
     * @param exception DNP Exception Encountered defined in api-dnp-java
     * @param event Name Of the Event
     * @param topic FQN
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
     * Helper Function For Creating HTTPCoded Style Exception Without Stack Trace
     * Deprecated WIll be removed in Edison 3
     * Use DNPError
     * @param errorCode Handler Error Code
     * @param message Error Message
     * @param event Name Of the Event
     * @param topic FQN
     * @return HandlerReturn
     */
    @Deprecated
    public Try<HandlerReturn> createErrorReturnNoStack(@Nonnull String errorCode,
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

    /**
     * Helper Function For Creating HTTPCoded Style Exception Without Stack Trace
     * Deprecated WIll be removed in Edison 3
     * Use DNPError
     * @param errorCode Handler Error Code
     * @param message Error Message
     * @param event Name Of the Event
     * @param topic FQN
     * @return HandlerReturn
     */
    @Deprecated
    public HandlerException createErrorNoStackTrace(String errorCode, String message,
                                                    Message<String> event, String topic) {
        HandlerReturn data = createErrorReturnNoStack(errorCode, message, event, topic)
                .getOrElseGet(e -> new HandlerReturn(event, topic, Lists.newArrayList(e),
                        e.getMessage(), InternalServerErrorException.class.getSimpleName()));

        return new HandlerException(data);
    }

}
