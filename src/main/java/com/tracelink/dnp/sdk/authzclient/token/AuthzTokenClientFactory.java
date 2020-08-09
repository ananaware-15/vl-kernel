package com.tracelink.dnp.sdk.authzclient.token;

import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.sdk.authzclient.VaultKeyLoader;
import com.tracelink.dnp.utils.functional.Try;
import io.reactivex.Single;

interface AuthzTokenClientFactory {

    /**
     * Returns a new instance of TLAuthzTokenClient.
     *
     * @param logger     - Context logger
     * @param authzToken - AuthZ token
     * @param vaultKeyLoader - the secret key loader
     * @return An initialized TLAuthzTokenClient instance
     */
    Single<TLAuthzTokenClient> getInstance(ContextLogger logger, String authzToken, VaultKeyLoader vaultKeyLoader);
}
