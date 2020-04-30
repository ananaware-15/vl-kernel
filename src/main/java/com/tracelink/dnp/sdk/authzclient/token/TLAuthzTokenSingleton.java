package com.tracelink.dnp.sdk.authzclient.token;

import com.tracelink.dnp.sdk.context.DnpContextBuilder;
import org.apache.commons.lang3.StringUtils;

public class TLAuthzTokenSingleton {
    private static TLAuthzTokenClient singleInstance = null;

    private TLAuthzTokenSingleton() {}

    public static TLAuthzTokenClient getTokenClient(DnpContextBuilder builder) {
        if (singleInstance != null) {
            return singleInstance;
        }

        String useLocalPublicKey = System.getProperty("local", "false");
        if (StringUtils.isNotEmpty(useLocalPublicKey) && Boolean.getBoolean(useLocalPublicKey)) {
            LocalAuthzTokenClientProvider tokenProvider = new LocalAuthzTokenClientProvider();

            singleInstance = tokenProvider.getInstance(builder);
            return singleInstance;
        }

        RemoteAuthzTokenClientProvider remoteAuthzTokenClientProvider = new RemoteAuthzTokenClientProvider();
        singleInstance = remoteAuthzTokenClientProvider.getInstance(builder);
        return singleInstance;
    }
}
