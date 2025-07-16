package com.tracelink.dnp.sdk.featureflags;

import com.tracelink.dnp.api.context.DnpContext;
import com.tracelink.dnp.api.context.rx.DnpContextRx;
import com.tracelink.dnp.featureflags.FeatureFlagClient;
import com.tracelink.dnp.featureflags.FeatureFlagClientProvider;
import com.tracelink.dnp.utils.functional.Try;
import io.reactivex.Single;

public class RemoteClientProvider implements FeatureFlagClientProvider {

    @Override
    public Single<FeatureFlagClient> createRx(DnpContextRx dnpContextRx) {
        return Single.fromCallable(RemoteFeatureFlagClient::new);
    }

    @Override
    public Try<FeatureFlagClient> create(DnpContext dnpContext) {
        return Try.of(RemoteFeatureFlagClient::new);
    }
}
