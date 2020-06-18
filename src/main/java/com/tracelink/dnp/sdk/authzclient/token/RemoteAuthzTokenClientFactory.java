package com.tracelink.dnp.sdk.authzclient.token;

import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.sdk.authzclient.VaultKeyLoader;
import com.tracelink.dnp.utils.functional.Try;

import java.security.PublicKey;

/**
 * The remote authz client factory.
 */
class RemoteAuthzTokenClientFactory implements AuthzTokenClientFactory {

    /**
     * Returns an instance of TLAuthzTokenClient configured for remote deployment.
     *
     * @param logger     - Context logger
     * @param authzToken - AuthZ token
     * @return An initialized TLAuthzTokenClient instance
     */
    public Try<TLAuthzTokenClient> getInstance(ContextLogger logger, String authzToken) {
        return new TLAuthzTokenClient(this::getCachedKeyFactory, this::getRefreshKeyFactory, logger)
                .initialize(authzToken);
    }

    private Try<PublicKey> getCachedKeyFactory() {
        return VaultKeyLoader.getInstance().getPublicKey();
    }

    private Try<PublicKey> getRefreshKeyFactory() {
        return VaultKeyLoader.getInstance().reloadSecretFromVault();
    }
}
