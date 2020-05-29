package com.tracelink.dnp.sdk.authzclient.token;

import com.tracelink.dnp.sdk.context.DnpContextBuilder;
import com.tracelink.dnp.sdk.utils.PropertiesUtils;

/**
 * The Authz Token Factory
 */
public class TLAuthzTokenFactory {

    private PropertiesUtils propertiesUtils;

    public TLAuthzTokenFactory() {
        propertiesUtils = new PropertiesUtils();
    }

    /**
     * Returns a Authz Token Client instance based on the runtime environment.
     * For local development, set local property is true. This will configure the use of the local authz token client.
     * @param builder - The dnp context builder.
     * @return - The authz token client for decoding tokens.
     */
    public TLAuthzTokenClient getTokenClient(DnpContextBuilder builder) {
        if (propertiesUtils.isLocal()) {
            LocalAuthzTokenClientFactory tokenProvider = new LocalAuthzTokenClientFactory();
            return tokenProvider.getInstance(builder.getLogger());
        }

        RemoteAuthzTokenClientFactory remoteAuthzTokenClientFactory = new RemoteAuthzTokenClientFactory();
        return remoteAuthzTokenClientFactory.getInstance(
                builder.getLogger(),
                builder.getHeader().getContext().getAuthzToken());
    }
}
