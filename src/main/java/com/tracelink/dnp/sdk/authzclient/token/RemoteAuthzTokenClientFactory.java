package com.tracelink.dnp.sdk.authzclient.token;

import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.sdk.authzclient.VaultKeyLoader;
import io.reactivex.Single;

/**
 * The remote authz client factory.
 */
class RemoteAuthzTokenClientFactory implements AuthzTokenClientFactory {

    /**
     * Returns an instance of TLAuthzTokenClient configured for remote deployment.
     *
     * @param logger         - Context logger
     * @param authzToken     - AuthZ token
     * @param vaultKeyLoader - the secret key loader
     * @return An initialized TLAuthzTokenClient instance
     */
    public Single<TLAuthzTokenClient> getInstance(ContextLogger logger,
                                                  String authzToken,
                                                  VaultKeyLoader vaultKeyLoader) {
        return new TLAuthzTokenClient(vaultKeyLoader, logger)
                .initialize(authzToken);
    }
}
