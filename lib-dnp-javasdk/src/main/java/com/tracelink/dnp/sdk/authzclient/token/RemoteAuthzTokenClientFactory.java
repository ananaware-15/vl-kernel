package com.tracelink.dnp.sdk.authzclient.token;

import com.tracelink.dnp.sdk.context.DnpContextBuilder;
import io.reactivex.Single;

/**
 * The remote authz client factory.
 */
class RemoteAuthzTokenClientFactory implements AuthzTokenClientFactory {

    /**
     * Returns an instance of TLAuthzTokenClient configured for remote deployment.
     *
     * @param builder    the context builder
     * @param authzToken - AuthZ token
     * @return An initialized TLAuthzTokenClient instance
     */
    public Single<TLAuthzTokenClient> getInstance(DnpContextBuilder builder, String authzToken) {
        return new TLAuthzTokenClient(builder)
                .initialize(authzToken);
    }
}
