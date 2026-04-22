package com.tracelink.dnp.sdk.featureflags;

import com.tracelink.dnp.api.context.DnpContext;
import com.tracelink.dnp.api.context.rx.DnpContextRx;
import com.tracelink.dnp.featureflags.FeatureFlagClient;
import com.tracelink.dnp.featureflags.FeatureFlagClientProvider;
import com.tracelink.dnp.utils.functional.Try;
import io.reactivex.Single;

class LocalClientProvider implements FeatureFlagClientProvider {

    @Override
    public Single<FeatureFlagClient> createRx() {
        return Single.just(new LocalFeatureFlagClient());
    }

    @Override
    public Single<FeatureFlagClient> createRx(DnpContextRx context) {
        return Single.just(new LocalFeatureFlagClient());
    }

    @Override
    public Try<FeatureFlagClient> create() {
        return Try.success(new LocalFeatureFlagClient());
    }

    @Override
    public Try<FeatureFlagClient> create(DnpContext context) {
        return Try.success(new LocalFeatureFlagClient());
    }
}
