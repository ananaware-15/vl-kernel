package com.tracelink.dnp.sdk.authzclient.token;

import com.tracelink.dnp.sdk.context.DnpContextBuilder;
import io.reactivex.Single;

interface AuthzTokenClientFactory {

    /**
     * Returns a new instance of TLAuthzTokenClient.
     *
     * @param builder    - The Context builder
     * @param authzToken - AuthZ token
     * @return An initialized TLAuthzTokenClient instance
     */
    Single<TLAuthzTokenClient> getInstance(DnpContextBuilder builder, String authzToken);
}
