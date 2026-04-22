package com.tracelink.dnp.sdk.featureflags;

import com.google.auto.service.AutoService;
import com.google.common.annotations.VisibleForTesting;
import com.tracelink.dnp.api.context.DnpContext;
import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.api.context.rx.DnpContextRx;
import com.tracelink.dnp.featureflags.FeatureFlagClient;
import com.tracelink.dnp.featureflags.FeatureFlagClientProvider;
import com.tracelink.dnp.sdk.utils.PropertiesUtils;
import com.tracelink.dnp.utils.functional.Try;
import io.reactivex.Completable;
import io.reactivex.Single;

@AutoService(FeatureFlagClientProvider.class)
public class FeatureFlagClientProviderImpl implements FeatureFlagClientProvider {
    private static FeatureFlagClientProvider provider;

    /**
     * Initialize the FeatureFlagClientProvider.
     *
     * @param logger - Context logger
     * @return Completable
     */
    public static synchronized Completable initialize(ContextLogger logger) {
        if (provider != null) {
            return Completable.complete();
        } else {
            Single<FeatureFlagClientProvider> providerSingle = PropertiesUtils.isLocal()
                    ? Single.fromCallable(LocalClientProvider::new)
                    : Single.fromCallable(AppConfigClientProvider::new);

            return providerSingle
                    .doOnSuccess(clientProvider -> provider = clientProvider)
                    .doOnSuccess(clientProvider -> logger.info("Created new FeatureFlagClientProvider [{}]",
                            clientProvider.getClass().getSimpleName()))
                    .ignoreElement();
        }
    }

    @Override
    public Single<FeatureFlagClient> createRx() {
        if (provider == null) {
            throw new IllegalStateException("FeatureFlagClientProvider not initialized");
        }

        return provider.createRx();
    }

    @Override
    public Single<FeatureFlagClient> createRx(DnpContextRx context) {
        return createRx();
    }

    @Override
    public Try<FeatureFlagClient> create() {
        if (provider == null) {
            throw new IllegalStateException("FeatureFlagClientProvider not initialized");
        }

        return provider.create();
    }

    @Override
    public Try<FeatureFlagClient> create(DnpContext context) {
        return create();
    }

    @VisibleForTesting
    static void reset() {
        provider = null;
    }

    @VisibleForTesting
    static FeatureFlagClientProvider getProvider() {
        return provider;
    }
}
