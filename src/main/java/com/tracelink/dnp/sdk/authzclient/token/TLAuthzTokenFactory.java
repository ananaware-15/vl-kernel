package com.tracelink.dnp.sdk.authzclient.token;

import com.tracelink.dnp.sdk.context.DnpContextBuilder;
import org.apache.commons.lang3.StringUtils;

/**
 * The Authz Token Factory
 */
public class TLAuthzTokenFactory {
    private static TLAuthzTokenClient singleInstance = null;

    private TLAuthzTokenFactory() {}

    /**
     * Returns a Authz Token Client instance based on the runtime environment.
     * For local development, set local property is true. This will configure the use of the local authz token client.
     * @param builder - The dnp context builder.
     * @return - The authz token client for decoding tokens.
     */
    public static TLAuthzTokenClient getTokenClient(DnpContextBuilder builder) {
        if (singleInstance != null) {
            return singleInstance;
        }

        String useLocalPublicKey = System.getProperty("local", "false");
        if (StringUtils.isNotEmpty(useLocalPublicKey) && Boolean.getBoolean(useLocalPublicKey)) {
            LocalAuthzTokenClientFactory tokenProvider = new LocalAuthzTokenClientFactory();

            singleInstance = tokenProvider.getInstance(builder);
            return singleInstance;
        }

        RemoteAuthzTokenClientFactory remoteAuthzTokenClientFactory = new RemoteAuthzTokenClientFactory();
        singleInstance = remoteAuthzTokenClientFactory.getInstance(builder);
        return singleInstance;
    }
}
