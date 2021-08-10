package com.tracelink.dnp.sdk.featureflags;

import com.launchdarkly.sdk.LDUser;
import com.launchdarkly.sdk.server.LDClient;
import com.tracelink.dnp.api.context.rx.DnpContextRx;
import com.tracelink.dnp.featureflags.FeatureFlagClient;
import com.tracelink.dnp.sdk.context.js.DnpContextJs;
import org.graalvm.polyglot.HostAccess;

public class FeatureFlagClientImpl implements FeatureFlagClient {

    private final LDClient ldClient;

    /**
     * Constructor for FeatureFlagClientImpl
     *
     * @param sdkKey launchDarkly sdk key
     */
    @HostAccess.Export
    public FeatureFlagClientImpl(String sdkKey) {
        this.ldClient = new LDClient(sdkKey);
    }

    /**
     * Check if provided feature flag is enabled or disabled
     *
     * @param key          – The unique key of the feature flag.
     * @param defaultValue – The default value of the flag, to be used if the value is not available from LaunchDarkly.
     * @param context      - java dnp context
     * @return variation value
     */
    @Override
    @HostAccess.Export
    public boolean check(String key, boolean defaultValue, DnpContextRx context) {
        LDUser ldUser = new LDUser
                .Builder(context.headers().event().ownerId())
                .name(context.headers().event().ownerId())
                .build();
        return this.ldClient.boolVariation(key, ldUser, defaultValue);
    }

    /**
     * Check if provided feature flag is enabled or disabled
     *
     * @param key          – The unique key of the feature flag.
     * @param defaultValue – The default value of the flag, to be used if the value is not available from LaunchDarkly.
     * @param context      - js dnp context
     * @return variation value
     */
    @HostAccess.Export
    public boolean check(String key, boolean defaultValue, DnpContextJs context) {
        LDUser ldUser = new LDUser
                .Builder(context.headers().event().ownerId())
                .name(context.headers().event().ownerId())
                .build();
        return this.ldClient.boolVariation(key, ldUser, defaultValue);
    }
}
