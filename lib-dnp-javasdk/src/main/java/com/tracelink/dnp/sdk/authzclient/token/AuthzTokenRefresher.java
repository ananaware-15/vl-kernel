package com.tracelink.dnp.sdk.authzclient.token;

import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.api.context.transport.rx.EventClientRx;
import com.tracelink.dnp.api.exceptions.DnpException;
import com.tracelink.dnp.api.exceptions.NotFoundException;
import com.tracelink.dnp.pojos.authorizationmanager.refreshtokenresponsev1.AuthorizationManagerRefreshTokenResponseV1;
import com.tracelink.dnp.pojos.authorizationmanager.refreshtokenv1.AuthorizationManagerRefreshTokenV1;
import com.tracelink.dnp.sdk.context.DnpContextBuilder;
import com.tracelink.dnp.sdk.context.transport.rx.EventClientRxImpl;
import com.tracelink.dnp.sdk.utils.CallStackUtils;
import com.tracelink.dnp.utils.ExponentialRetryRx;
import io.reactivex.Flowable;
import io.reactivex.Single;
import io.reactivex.functions.Function;
import org.apache.commons.lang3.ObjectUtils;
import org.apache.commons.lang3.RegExUtils;
import org.apache.commons.lang3.StringUtils;
import org.reactivestreams.Publisher;

import java.util.NoSuchElementException;
import java.util.Optional;

class AuthzTokenRefresher {
    static final String AUTHORIZATION_MANAGER_APP_NAME = "authorization-manager";
    static final String REFRESH_TOKEN_EVENT_NAME = AUTHORIZATION_MANAGER_APP_NAME + ":refresh-token:v1";
    static final int REFRESH_TOKEN_RETRIES = 3;
    static final long REFRESH_TOKEN_RETRY_DELAY_MS = 500L;

    private final ContextLogger logger;
    private final EventClientRx eventClient;

    AuthzTokenRefresher(DnpContextBuilder contextBuilder) {
        var builderClone = cloneAndPrepareStack(contextBuilder);
        this.logger = builderClone.getLogger();
        this.eventClient = new EventClientRxImpl(builderClone);
    }

    static DnpContextBuilder cloneAndPrepareStack(DnpContextBuilder contextBuilder) {
        var builderClone = contextBuilder.clone();
        builderClone.withLogger(builderClone.getLogger().createChildLogger(AuthzTokenRefresher.class.getName()));
        var mctx = builderClone.getModuleContext();
        var newStack = CallStackUtils.buildCallStackStartup(builderClone.getModuleContext(), builderClone.getLogger());
        newStack.compute("0", (key, val) -> {
            var newVal = RegExUtils.replaceFirst((String) val, mctx.getApplicationName(), "forwarding");
            return RegExUtils.replaceFirst(newVal, mctx.getModuleName(), "kernel");
        });
        builderClone.getHeader().setStack(newStack);
        return builderClone;
    }

    public Single<String> refreshToken(String expiredToken) {
        return Single.defer(() -> eventClient.send(
                        REFRESH_TOKEN_EVENT_NAME,
                        AUTHORIZATION_MANAGER_APP_NAME,
                        new AuthorizationManagerRefreshTokenV1().withToken(expiredToken),
                        AuthorizationManagerRefreshTokenResponseV1.class))
                .map(this::extractRefreshedToken)
                .retryWhen(generateDefaultRetry(
                        REFRESH_TOKEN_RETRY_DELAY_MS,
                        1.0,
                        REFRESH_TOKEN_RETRIES,
                        logger))
                .doOnError(error -> logger.error("Failed to refresh the token.", error));
    }

    private String extractRefreshedToken(AuthorizationManagerRefreshTokenResponseV1 response) {
        return Optional.ofNullable(response)
                .map(AuthorizationManagerRefreshTokenResponseV1::getRefreshToken)
                .filter(StringUtils::isNotBlank)
                .orElseThrow(() -> new RuntimeException(
                        "Authorization manager refresh token response did not contain a token"));
    }

    /**
     * If throwable is NotFoundException or NoSuchElementException return true
     *
     * @param th throwable
     * @return boolean
     */
    public static boolean isNotFoundException(Throwable th) {
        return th instanceof NotFoundException || th instanceof NoSuchElementException;
    }

    /**
     * @param initialDelay  initial retry delay in milliseconds
     * @param multiplier    multiplier for each retry
     * @param maxRetryCount maximum number of retries
     * @param logger        the logger to log the retries
     * @return a retry handler
     */
    public static Function<? super Flowable<Throwable>, ? extends Publisher<?>> generateDefaultRetry(
            Long initialDelay,
            Double multiplier,
            Integer maxRetryCount,
            ContextLogger logger) {
        var retryInitialDelay = ObjectUtils.getIfNull(initialDelay, 20L);
        var retryMultiplier = ObjectUtils.getIfNull(multiplier, 2.0);
        var maximumRetryCount = ObjectUtils.getIfNull(maxRetryCount, 3);
        return ExponentialRetryRx.builder()
                .withExponentialDelay(retryInitialDelay, retryMultiplier)
                .withMaximumRetryCount(maximumRetryCount)
                .withFailOnExceptionCheck(DnpException.class, ex -> !(isNotFoundException(ex)))
                .withDoOnError((error, count) -> {
                    if (count == 0) {
                        logger.warn("Error:{}. Request will be retried.",
                                error.getMessage());
                    } else if (count < maximumRetryCount) {
                        logger.warn("Error:{}. Retried attempts:[{}]. Request will be retried.",
                                error.getMessage(), count);
                    } else {
                        logger.warn("Error:{}. Retried attempts:[{}]. "
                                        + "Exhausted all {} maximum retry attempts. "
                                        + "The request will not be retried anymore.",
                                error.getMessage(), count, maximumRetryCount);
                    }
                })
                .build();
    }
}
