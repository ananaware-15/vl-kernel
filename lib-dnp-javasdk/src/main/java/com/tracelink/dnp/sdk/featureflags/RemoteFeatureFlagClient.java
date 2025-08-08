package com.tracelink.dnp.sdk.featureflags;

import com.google.common.annotations.VisibleForTesting;
import com.google.common.cache.Cache;
import com.google.common.cache.CacheBuilder;
import com.tracelink.dnp.adminutils.redis.RedissonClientRegistry;
import com.tracelink.dnp.adminutils.redis.TLRedisClientConfig;
import com.tracelink.dnp.api.context.DnpContext;
import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.api.context.rx.DnpContextRx;
import com.tracelink.dnp.featureflags.FeatureFlagClient;
import com.tracelink.dnp.featureflags.FeatureFlagClientProvider;
import hu.akarnokd.rxjava3.bridge.RxJavaBridge;
import io.reactivex.Maybe;
import io.reactivex.Single;
import io.reactivex.schedulers.Schedulers;
import io.vertx.core.impl.VertxThread;
import org.redisson.api.RBucketRx;

import java.time.Duration;
import java.util.function.Function;

public class RemoteFeatureFlagClient implements FeatureFlagClient {
    static final String USE_AWS_APP_CONFIG_REDIS_KEY = "OpusFeatureFlagsAWS";
    static final Boolean USE_AWS_APP_CONFIG_DEFAULT = Boolean.FALSE;

    private static final String CACHE_KEY = "cache_key";
    private static final Cache<String, FeatureFlagClient> CLIENT_CACHE;
    private final TLRedisClientConfig redisClientConfig;
    private final Function<Boolean, FeatureFlagClientProvider> providerFactory;

    static {
        CLIENT_CACHE = CacheBuilder.newBuilder().expireAfterWrite(Duration.ofMinutes(5)).build();
    }

    RemoteFeatureFlagClient() {
        this(new TLRedisClientConfig(), RemoteFeatureFlagClient::createProvider);
    }

    RemoteFeatureFlagClient(TLRedisClientConfig redisClientConfig,
                            Function<Boolean, FeatureFlagClientProvider> providerFactory) {
        this.redisClientConfig = redisClientConfig;
        this.providerFactory = providerFactory;
    }

    @Override
    public Single<Boolean> checkRx(String flag, boolean defaultValue, DnpContextRx context) {
        return getDelegate(context).checkRx(flag, defaultValue, context);
    }

    @Override
    public boolean check(String flag, boolean defaultValue, DnpContextRx context) {
        return getDelegate(context).check(flag, defaultValue, context);
    }

    @Override
    public boolean check(String flag, boolean defaultValue, DnpContext context) {
        return getDelegate(context).check(flag, defaultValue, context);
    }

    @Override
    public Single<Boolean> isExistRx(DnpContextRx context, String flag) {
        return getDelegate(context).isExistRx(context, flag);
    }

    @Override
    public boolean isExist(DnpContextRx context, String flag) {
        return getDelegate(context).isExist(context, flag);
    }

    @VisibleForTesting
    static void reset() {
        CLIENT_CACHE.invalidateAll();
    }

    private FeatureFlagClient getDelegate(DnpContextRx context) {
        try {
            return CLIENT_CACHE.get(CACHE_KEY, () ->
                    createFeatureFlagClient(context.log(), provider -> provider.createRx(context)));
        } catch (Exception ex) {
            throw new RuntimeException("Failed to create FeatureFlagClient", ex);
        }
    }

    private FeatureFlagClient getDelegate(DnpContext context) {
        try {
            return CLIENT_CACHE.get(CACHE_KEY, () ->
                    createFeatureFlagClient(context.log(), provider -> provider.create(context).toSingle()));
        } catch (Exception ex) {
            throw new RuntimeException("Failed to create FeatureFlagClient", ex);
        }
    }

    private FeatureFlagClient createFeatureFlagClient(
            ContextLogger logger,
            Function<FeatureFlagClientProvider, Single<FeatureFlagClient>> clientFactory) {

        Thread thread = Thread.currentThread();
        if (thread instanceof VertxThread) {
            VertxThread vertxThread = (VertxThread) thread;
            if (!vertxThread.isWorker()) {
                throw new IllegalStateException(String.format("Operation would block [%s]", thread.getName()));
            }
        }

        return getProvider(logger)
                .flatMap(clientFactory::apply)
                .blockingGet();
    }

    private Single<FeatureFlagClientProvider> getProvider(ContextLogger logger) {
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
                .toSingle()
                .onErrorResumeNext(ex -> {
                    String msg = String.format("FeatureFlagClientProvider failed to read Redis key [%s], "
                                    + "falling back to default [%s]",
                            USE_AWS_APP_CONFIG_REDIS_KEY, USE_AWS_APP_CONFIG_DEFAULT);
                    logger.warn(msg, ex);
                    return Single.just(USE_AWS_APP_CONFIG_DEFAULT);
                })
                .map(providerFactory::apply)
                .doOnSuccess(provider -> logger.info("Created new FeatureFlagClientProvider [{}]",
                        provider.getClass().getSimpleName()));
    }

    private static FeatureFlagClientProvider createProvider(boolean useAWS) {
        return useAWS ? new AppConfigClientProvider() : new LaunchDarklyClientProvider();
    }
}
