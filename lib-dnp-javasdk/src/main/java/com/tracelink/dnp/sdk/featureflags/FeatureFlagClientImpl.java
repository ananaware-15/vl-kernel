package com.tracelink.dnp.sdk.featureflags;

import com.launchdarkly.sdk.server.LDClient;
import com.launchdarkly.sdk.server.LDConfig;
import com.tracelink.dnp.polyglot.annotations.PolyglotHostAccess;
import com.tracelink.dnp.sdk.context.js.DnpContextJs;

import java.util.function.BiFunction;

/**
 * This class is LEGACY and only provided to interop with JavaScript library
 * {@code @tracelink/lib-feature-toggle} (lib-js-feature-toggle) 1.9.0 and before.
 */
public class FeatureFlagClientImpl extends LaunchDarklyFeatureFlagClient {

    private static FeatureFlagClientImpl INSTANCE;

    @PolyglotHostAccess
    public FeatureFlagClientImpl(String sdkKey, String clientKey) {
        super(sdkKey, clientKey);
    }

    FeatureFlagClientImpl(String sdkKey,
                          String clientKey,
                          BiFunction<String, LDConfig, LDClient> ldClientFactory) {
        super(sdkKey, clientKey, ldClientFactory);
    }

    /**
     * Helper method to save client
     * This is needed so that JS FeatureToggle library can get the static client
     *
     * @return FeatureFlagClientImpl
     */
    @PolyglotHostAccess
    public static FeatureFlagClientImpl getInstance() {
        return INSTANCE;
    }

    /**
     * Helper method to get client
     * This is needed so that JS FeatureToggle library can save the client as static
     *
     * @param instance FeatureFlagClientImpl
     * @return FeatureFlagClientImpl
     */
    @PolyglotHostAccess
    public static FeatureFlagClientImpl setInstance(FeatureFlagClientImpl instance) {
        INSTANCE = instance;
        return INSTANCE;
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
    public boolean check(String key, boolean defaultValue, DnpContextJs context) {
        return super.check(key, defaultValue, context.contextRx());
    }
}
