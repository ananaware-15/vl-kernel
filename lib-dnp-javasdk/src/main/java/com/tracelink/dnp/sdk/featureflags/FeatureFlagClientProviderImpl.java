package com.tracelink.dnp.sdk.featureflags;

import com.google.auto.service.AutoService;
import com.google.common.annotations.VisibleForTesting;
import com.tracelink.dnp.api.context.DnpContext;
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
     * @return Completable
     */
    public static synchronized Completable initialize() {
        if (provider == null) {
            if (PropertiesUtils.isLocal()) {
                return Completable.fromAction(() -> provider = new LocalClientProvider());
            } else {
                // TODO: TL-74448 check Redis flag to know if AWS AppConfig or LD
                return Completable.fromAction(() -> provider = new LaunchDarklyClientProvider());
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
    static void reset() {
        provider = null;
    }

    @VisibleForTesting
    static FeatureFlagClientProvider getProvider() {
        return provider;
    }
}
