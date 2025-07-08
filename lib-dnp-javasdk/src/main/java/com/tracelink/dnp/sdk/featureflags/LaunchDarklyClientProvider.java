package com.tracelink.dnp.sdk.featureflags;

import com.tracelink.dnp.api.context.DnpContext;
import com.tracelink.dnp.api.context.rx.DnpContextRx;
import com.tracelink.dnp.featureflags.FeatureFlagClient;
import com.tracelink.dnp.featureflags.FeatureFlagClientProvider;
import com.tracelink.dnp.utils.functional.Try;
import io.reactivex.Single;

class LaunchDarklyClientProvider implements FeatureFlagClientProvider {
    static final String LD_KEY_PATH = "ld";
    static final String LD_KEY = "sdk_key";
    static final String CLIENT_KEY = "client_key";

    @Override
    public Single<FeatureFlagClient> createRx(DnpContextRx context) {
        return context.secret().getGlobalSecret(LD_KEY_PATH, LD_KEY)
                .flatMap(sdkKey -> context.secret().getGlobalSecret(LD_KEY_PATH, CLIENT_KEY)
                        .map(clientKey -> new LaunchDarklyFeatureFlagClient(sdkKey, clientKey)));
    }

    @Override
    public Try<FeatureFlagClient> create(DnpContext context) {
        return context.secret().getGlobalSecret(LD_KEY_PATH, LD_KEY)
                .flatMap(sdkKey -> context.secret().getGlobalSecret(LD_KEY_PATH, CLIENT_KEY)
                        .map(clientKey -> new LaunchDarklyFeatureFlagClient(sdkKey, clientKey)));
    }
}
