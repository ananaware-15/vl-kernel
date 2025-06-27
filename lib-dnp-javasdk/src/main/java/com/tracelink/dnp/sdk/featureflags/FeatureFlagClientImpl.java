package com.tracelink.dnp.sdk.featureflags;

import com.tracelink.dnp.polyglot.annotations.PolyglotHostAccess;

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
}
