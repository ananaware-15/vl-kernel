package com.tracelink.dnp.sdk.featureflags;

import com.google.auto.service.AutoService;
import com.google.common.annotations.VisibleForTesting;
import com.tracelink.dnp.adminutils.redis.RedissonClientRegistry;
import com.tracelink.dnp.adminutils.redis.TLRedisClientConfig;
import com.tracelink.dnp.api.context.DnpContext;
import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.api.context.rx.DnpContextRx;
import com.tracelink.dnp.featureflags.FeatureFlagClient;
import com.tracelink.dnp.featureflags.FeatureFlagClientProvider;
import com.tracelink.dnp.sdk.utils.PropertiesUtils;
import com.tracelink.dnp.utils.functional.Try;
import hu.akarnokd.rxjava3.bridge.RxJavaBridge;
import io.reactivex.Completable;
import io.reactivex.Maybe;
import io.reactivex.Single;
import io.reactivex.schedulers.Schedulers;
import org.redisson.api.RBucketRx;

@AutoService(FeatureFlagClientProvider.class)
public class FeatureFlagClientProviderImpl implements FeatureFlagClientProvider {
    static final String USE_AWS_APP_CONFIG_REDIS_KEY = "OpusFeatureFlagsAWS";
    static final Boolean USE_AWS_APP_CONFIG_DEFAULT = Boolean.FALSE;

    private static FeatureFlagClientProvider provider;
    private static TLRedisClientConfig redisClientConfig = new TLRedisClientConfig();

    /**
     * Initialize the FeatureFlagClientProvider.
     *
     * @param logger - Context logger
     * @return Completable
     */
    public static synchronized Completable initialize(ContextLogger logger) {
        if (provider == null) {
            if (PropertiesUtils.isLocal()) {
                return Completable.fromAction(() -> provider = new LocalClientProvider());
            } else {
                return RedissonClientRegistry.getProvider().getClient(redisClientConfig)
                        .flatMapMaybe(client -> {
                            RBucketRx<Object> bucket = client.getBucket(USE_AWS_APP_CONFIG_REDIS_KEY);
                            return RxJavaBridge.toV2Maybe(bucket.get()).map(result -> {
                                if (result instanceof Boolean) {
                                    return (Boolean) result;
                                } else {
                                    String msg = String.format("Unexpected key value [%s] type [%s]",
                                            result, result.getClass().getName());
                                    throw new IllegalArgumentException(msg);
                                }
                            });
                        })
                        .observeOn(Schedulers.io())
                        .switchIfEmpty(Maybe.fromCallable(() -> {
                            logger.info(
                                    "FeatureFlagClientProvider Redis key [{}] not found, falling back to default [{}]",
                                    USE_AWS_APP_CONFIG_REDIS_KEY,
                                    USE_AWS_APP_CONFIG_DEFAULT);
                            return USE_AWS_APP_CONFIG_DEFAULT;
                        }))
                        .onErrorResumeNext(ex -> {
                            String msg = String.format("FeatureFlagClientProvider failed to read Redis key [%s], "
                                            + "falling back to default [%s]",
                                    USE_AWS_APP_CONFIG_REDIS_KEY, USE_AWS_APP_CONFIG_DEFAULT);
                            logger.warn(msg, ex);
                            return Maybe.just(USE_AWS_APP_CONFIG_DEFAULT);
                        })
                        .flatMapCompletable(useAWS ->
                                Completable.fromAction(() -> provider = createProvider(useAWS)));
            }
        } else {
            return Completable.complete();
        }
    }

    @Override
    public Single<FeatureFlagClient> createRx(DnpContextRx context) {
        if (provider == null) {
            throw new IllegalStateException("FeatureFlagClientProvider not initialized");
        }

        context.log().info("FeatureToggleClient: creating client using rx context");
        return provider.createRx(context);
    }

    @Override
    public Try<FeatureFlagClient> create(DnpContext context) {
        if (provider == null) {
            throw new IllegalStateException("FeatureFlagClientProvider not initialized");
        }

        context.log().info("FeatureToggleClient: creating client using non-rx context");
        return provider.create(context);
    }

    @VisibleForTesting
    static void setRedisClientConfig(TLRedisClientConfig config) {
        redisClientConfig = config;
    }

    @VisibleForTesting
    static void reset() {
        provider = null;
    }

    @VisibleForTesting
    static FeatureFlagClientProvider getProvider() {
        return provider;
    }

    private static FeatureFlagClientProvider createProvider(boolean useAWS) {
        return useAWS ? new AppConfigClientProvider() : new LaunchDarklyClientProvider();
    }
}
