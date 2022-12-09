package com.tracelink.dnp.sdk.featureflags;

import com.launchdarkly.sdk.LDUser;
import com.launchdarkly.sdk.server.Components;
import com.launchdarkly.sdk.server.LDClient;
import com.launchdarkly.sdk.server.LDConfig;
import com.launchdarkly.sdk.server.integrations.Redis;
import com.tracelink.dnp.api.context.DnpContext;
import com.tracelink.dnp.api.context.headers.Headers;
import com.tracelink.dnp.api.context.rx.DnpContextRx;
import com.tracelink.dnp.featureflags.FeatureFlagClient;
import com.tracelink.dnp.sdk.context.js.DnpContextJs;
import com.tracelink.redisclient.utils.RedisEnvironment;
import org.graalvm.polyglot.HostAccess;

import java.net.URI;

import static com.tracelink.dnp.sdk.featureflags.FeatureFlagClientProviderImpl.CLIENT_PREFIX;
import static com.tracelink.dnp.sdk.featureflags.FeatureFlagClientProviderImpl.DELIMITER;
import static com.tracelink.dnp.sdk.featureflags.FeatureFlagClientProviderImpl.REDIS_PREFIX;

public class FeatureFlagClientImpl implements FeatureFlagClient {

    private final LDClient ldClient;
    private static FeatureFlagClientImpl INSTANCE;

    /**
     * Helper method to save client
     * This is needed so that JS FeatureToggle library can get the static client
     *
     * @return FeatureFlagClientImpl
     */
    @HostAccess.Export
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
    @HostAccess.Export
    public static FeatureFlagClientImpl setInstance(FeatureFlagClientImpl instance) {
        INSTANCE = instance;
        return INSTANCE;
    }

    /**
     * Constructor for FeatureFlagClientImpl
     *
     * @param sdkKey launchDarkly sdk key
     * @param clientKey relay proxy client key
     */
    @HostAccess.Export
    public FeatureFlagClientImpl(String sdkKey, String clientKey) {
        String prefix = CLIENT_PREFIX + clientKey;
        // relay Proxy is using Redis for cache/store
        String redisUri = REDIS_PREFIX + RedisEnvironment.getRedisAddr() + DELIMITER + RedisEnvironment.getRedisPort();
        LDConfig config = new LDConfig.Builder()
                .dataSource(Components.externalUpdatesOnly())
                .dataStore(Components.persistentDataStore(Redis.dataStore()
                        .uri(URI.create(redisUri))
                        .prefix(prefix)))
                .build();
        this.ldClient = new LDClient(sdkKey, config);
    }

    /**
     * Check if provided feature flag is enabled or disabled
     *
     * @param key          – The unique key of the feature flag.
     * @param defaultValue – The default value of the flag, to be used if the value is not available from LaunchDarkly.
     * @param context      - java dnp rx context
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
     * @param headers      - headers which has the eventHeaders set up
     * @return variation value
     */
    public boolean check(String key, boolean defaultValue, Headers headers) {
        LDUser ldUser = new LDUser
                .Builder(headers.event().ownerId())
                .name(headers.event().ownerId())
                .build();
        return this.ldClient.boolVariation(key, ldUser, defaultValue);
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
    public boolean check(String key, boolean defaultValue, DnpContext context) {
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
