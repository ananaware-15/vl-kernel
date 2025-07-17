package com.tracelink.dnp.sdk.featureflags;

import com.google.common.annotations.VisibleForTesting;
import com.tracelink.dnp.api.exceptions.BadRequestException;
import com.tracelink.dnp.featureflags.FeatureFlagClient;
import com.tracelink.dnp.featureflags.FeatureFlagClientProvider;
import com.tracelink.dnp.featureflags.FeatureFlagClientRegistry;
import com.tracelink.dnp.polyglot.annotations.PolyglotHostAccess;
import com.tracelink.dnp.polyglot.js.EmptyPromise;
import com.tracelink.dnp.polyglot.js.JavaScriptErrorUtils;
import com.tracelink.dnp.sdk.context.js.DnpContextJs;
import io.reactivex.Completable;
import org.apache.commons.lang3.StringUtils;
import org.graalvm.polyglot.Value;

public class PolyglotFeatureFlagClientProvider {

    private static final Object LOCK = new Object();
    private static FeatureFlagClientProvider provider;
    private static volatile FeatureFlagClient featureFlagClient;

    static {
        provider = FeatureFlagClientRegistry.getProvider();
    }

    /**
     * Initialize the PolyglotFeatureFlagClientProvider.  To be called from JavaScript.
     *
     * @param context - Opus context
     * @return An empty promise
     */
    @PolyglotHostAccess
    public static Value initialize(DnpContextJs context) {
        Completable result = Completable.complete();
        if (featureFlagClient == null) {
            synchronized (LOCK) {
                if (featureFlagClient == null) {
                    result = provider.createRx(context.contextRx())
                            .doOnSuccess(client -> featureFlagClient = client)
                            .ignoreElement();
                }
            }
        }

        var promise = new EmptyPromise(context.getPolyglotContext(), context.log(), result);
        return promise.toPromise();
    }

    /**
     * Check if provided feature flag is enabled or disabled.
     *
     * @param key          – The unique key of the feature flag
     * @param defaultValue – The default value of the flag, to be used if the key is not found
     * @param context      - DNP context
     * @return variation value
     */
    @PolyglotHostAccess
    public static boolean check(String key, boolean defaultValue, DnpContextJs context) {
        if (featureFlagClient == null) {
            var ex = new BadRequestException("Feature Flag client not initialized");
            var value = JavaScriptErrorUtils.javaExceptionToError(
                    context.getPolyglotContext(), context.log(), ex, StringUtils.EMPTY);
            throw value.throwException();
        }
        return featureFlagClient.check(key, defaultValue, context.contextRx());
    }

    /**
     * Check if provided feature flag exists.
     *
     * @param key     – The unique key of the feature flag
     * @param context - DNP context
     * @return true, if exists, false otherwise
     */
    @PolyglotHostAccess
    public static boolean isExist(String key, DnpContextJs context) {
        if (featureFlagClient == null) {
            var ex = new BadRequestException("Feature Flag client not initialized");
            var value = JavaScriptErrorUtils.javaExceptionToError(
                    context.getPolyglotContext(), context.log(), ex, StringUtils.EMPTY);
            throw value.throwException();
        }
        return featureFlagClient.isExist(context.contextRx(), key);
    }

    @VisibleForTesting
    static void setFeatureFlagClientProvider(FeatureFlagClientProvider clientProvider) {
        provider = clientProvider;
        featureFlagClient = null;
    }
}
