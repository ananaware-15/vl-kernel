package com.tracelink.dnp.sdk.authzclient.token;

import com.tracelink.dnp.pojos.headers.HeaderContextV2;
import com.tracelink.dnp.pojos.headers.internalrequestheaderv2.HeadersInternalRequestHeaderV2;
import com.tracelink.dnp.sdk.context.DnpContextBuilder;
import com.tracelink.dnp.sdk.metrics.DefaultMetricRegistry;
import com.tracelink.dnp.sdk.utils.PropertiesUtils;
import io.micrometer.core.instrument.Timer;
import io.reactivex.Single;

import java.util.Objects;
import java.util.Optional;

/**
 * The Authz Token Factory
 */
public class TLAuthzTokenFactory {

    private static final TLAuthzTokenFactory INSTANCE = new TLAuthzTokenFactory();
    private final AuthzTokenClientFactory clientFactory;
    private Timer createTokenClientTimer;

    /**
     * Construct TLAuthzTokenFactory.
     */
    TLAuthzTokenFactory() {
        clientFactory = PropertiesUtils.isLocal()
                ? new LocalAuthzTokenClientFactory()
                : new RemoteAuthzTokenClientFactory();
    }

    /**
     * Get the global instance of the factory.
     *
     * @return Global TLAuthzTokenFactory
     */
    public static TLAuthzTokenFactory getInstance() {
        return INSTANCE;
    }

    /**
     * Returns a Authz Token Client instance based on the runtime environment.
     * For local development, set local property is true. This will configure the use of the local authz token client.
     * @param builder - The dnp context builder.
     * @return - The authz token client for decoding tokens.
     */
    public Single<TLAuthzTokenClient> getTokenClient(DnpContextBuilder builder) {
        if (Objects.isNull(this.createTokenClientTimer)) {
            DefaultMetricRegistry metricRegistry = DefaultMetricRegistry.instance(builder.getModuleContext());
            this.createTokenClientTimer = metricRegistry.timer(this.getClass(), "parseToken");
        }
        var timerStart = Timer.start();
        return clientFactory.getInstance(builder.getLogger(), getAuthzToken(builder), builder.getVaultKeyLoader())
                .doOnEvent((cl, th) -> timerStart.stop(createTokenClientTimer));
    }

    private String getAuthzToken(DnpContextBuilder builder) {
        return Optional.ofNullable(builder)
                .map(DnpContextBuilder::getHeader)
                .map(HeadersInternalRequestHeaderV2::getContext)
                .map(HeaderContextV2::getAuthzToken)
                .orElse("<Token Not Found>");
    }
}
