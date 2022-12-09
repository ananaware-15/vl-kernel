package com.tracelink.dnp.sdk.featureflags;

import com.tracelink.dnp.api.context.DnpContext;
import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.api.context.rx.DnpContextRx;
import com.tracelink.dnp.api.context.secret.rx.SecretClientRx;
import com.tracelink.dnp.featureflags.FeatureFlagClient;
import com.tracelink.dnp.featureflags.FeatureFlagClientProvider;
import com.tracelink.dnp.utils.functional.Try;
import io.reactivex.Single;
import org.graalvm.polyglot.HostAccess;

public class FeatureFlagClientProviderImpl implements FeatureFlagClientProvider {
    public static final String LD_KEY_PATH = "ld";
    public static final String LD_KEY = "sdk_key";
    public static final String CLIENT_KEY = "client_key";
    public static final String CLIENT_PREFIX = "ld-flags-";
    public static final String REDIS_PREFIX = "redis://";
    public static final String DELIMITER = ":";

    @Override
    @HostAccess.Export
    public Single<FeatureFlagClient> createRx(DnpContextRx context) {
        context.log().info("FeatureToggleClient: initializing rx client using context");
        return context.secret().getGlobalSecret(LD_KEY_PATH, LD_KEY)
                .flatMap(sdkyKey -> context.secret().getGlobalSecret(LD_KEY_PATH, CLIENT_KEY)
                    .map(clientKey -> new FeatureFlagClientImpl(sdkyKey, clientKey)));
    }

    @Override
    @HostAccess.Export
    public Try<FeatureFlagClient> create(DnpContext context) {
        context.log().info("FeatureToggleClient: initializing non-rx client using context");
        return context.secret().getGlobalSecret(LD_KEY_PATH, LD_KEY)
                .flatMap(sdkyKey -> context.secret().getGlobalSecret(LD_KEY_PATH, CLIENT_KEY)
                        .map(clientKey -> new FeatureFlagClientImpl(sdkyKey, clientKey)));
    }
}
