package com.tracelink.dnp.sdk.featureflags;

import com.launchdarkly.sdk.LDUser;
import com.launchdarkly.sdk.server.Components;
import com.launchdarkly.sdk.server.LDClient;
import com.launchdarkly.sdk.server.LDConfig;
import com.launchdarkly.sdk.server.integrations.DynamoDb;
import com.tracelink.dnp.api.context.DnpContext;
import com.tracelink.dnp.api.context.TLContext;
import com.tracelink.dnp.api.context.rx.DnpContextRx;
import com.tracelink.dnp.featureflags.FeatureFlagClient;
import com.tracelink.dnp.polyglot.annotations.PolyglotHostAccess;
import com.tracelink.dnp.sdk.context.js.DnpContextJs;
import com.tracelink.dnp.sdk.utils.EnvironmentUtils;
import io.reactivex.Single;

import java.util.function.BiFunction;

public class LaunchDarklyFeatureFlagClient implements FeatureFlagClient {

    private static final String CLIENT_PREFIX = "ld-flags-";
    private static final String TABLE_NAME_SUFFIX = "ld-relay";
    private static final String DELIMITER = "-";
    private final LDClient ldClient;

    /**
     * Constructor for LaunchDarklyFeatureFlagClient
     *
     * @param sdkKey    launchDarkly sdk key
     * @param clientKey relay proxy client key
     */
    public LaunchDarklyFeatureFlagClient(String sdkKey, String clientKey) {
        this(sdkKey, clientKey, LDClient::new);
    }

    LaunchDarklyFeatureFlagClient(String sdkKey,
                                  String clientKey,
                                  BiFunction<String, LDConfig, LDClient> ldClientFactory) {
        String namespacePrefix = CLIENT_PREFIX + clientKey;
        // relay proxy is using dynamoDB for accessing cached feature flags
        // every environment will have its own table, example table name - devkubvir-devtest03-ld-relay
        String tableName = EnvironmentUtils.getCluster() + DELIMITER
                + EnvironmentUtils.getNamespace() + DELIMITER + TABLE_NAME_SUFFIX;

        LDConfig config = new LDConfig.Builder()
                .dataSource(Components.externalUpdatesOnly())
                .dataStore(Components.persistentDataStore(DynamoDb.dataStore(tableName)
                        .prefix(namespacePrefix)))
                .build();

        this.ldClient = ldClientFactory.apply(sdkKey, config);
    }

    /**
     * Check if provided feature flag is enabled or disabled.
     *
     * @param key          – The unique key of the feature flag
     * @param defaultValue – The default value of the flag, to be used if the key is not found
     * @param context      - DNP context
     * @return variation value
     */
    @Override
    public Single<Boolean> checkRx(String key, boolean defaultValue, DnpContextRx context) {
        return Single.fromCallable(() -> checkKey(key, defaultValue, context));
    }

    /**
     * Check if provided feature flag is enabled or disabled.
     *
     * @param key          – The unique key of the feature flag
     * @param defaultValue – The default value of the flag, to be used if the key is not found
     * @param context      - DNP context
     * @return variation value
     */
    @Override
    public boolean check(String key, boolean defaultValue, DnpContextRx context) {
        return checkKey(key, defaultValue, context);
    }

    /**
     * Check if provided feature flag is enabled or disabled.
     *
     * @param key          – The unique key of the feature flag
     * @param defaultValue – The default value of the flag, to be used if the key is not found
     * @param context      - DNP context
     * @return variation value
     */
    @Override
    public boolean check(String key, boolean defaultValue, DnpContext context) {
        return checkKey(key, defaultValue, context);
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
        return checkKey(key, defaultValue, context.contextRx());
    }

    private boolean checkKey(String key, boolean defaultValue, TLContext context) {
        LDUser ldUser = new LDUser
                .Builder(context.headers().event().ownerId())
                .name(context.headers().event().ownerId())
                .build();
        return this.ldClient.boolVariation(key, ldUser, defaultValue);
    }

    /**
     * Check if provided feature flag exists.
     *
     * @param context - DNP context
     * @param key     – The unique key of the feature flag
     * @return true, if exists, false otherwise
     */
    @Override
    public Single<Boolean> isExistRx(DnpContextRx context, String key) {
        return Single.fromCallable(() -> isExist(context, key));
    }

    /**
     * Check if provided feature flag exists.
     *
     * @param context - DNP context
     * @param key     – The unique key of the feature flag
     * @return true, if exists, false otherwise
     */
    @Override
    public boolean isExist(DnpContextRx context, String key) {
        context.log().debug("Checking if feature flag [{}] exists in LD", key);
        return this.ldClient.isFlagKnown(key);
    }

    @PolyglotHostAccess
    public boolean isExist(DnpContextJs context, String key) {
        return isExist(context.contextRx(), key);
    }
}
