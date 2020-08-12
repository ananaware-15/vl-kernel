package com.tracelink.dnp.sdk.authzclient.token;

import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.sdk.authzclient.VaultKeyLoader;
import com.tracelink.dnp.utils.functional.Try;
import io.reactivex.Single;
import org.apache.commons.lang3.tuple.Pair;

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
     * @param vaultKeyLoader - the secret key loader
     * @return An initialized TLAuthzTokenClient instance
     */
    public Single<TLAuthzTokenClient> getInstance(ContextLogger logger, String authzToken,
                VaultKeyLoader vaultKeyLoader) {
        return new TLAuthzTokenClient(this::getCachedKeyFactory, this::getRefreshKeyFactory, vaultKeyLoader, logger)
                .initialize(authzToken);
    }

    private Single<PublicKey> getCachedKeyFactory(VaultKeyLoader vaultKeyLoader) {
        return vaultKeyLoader.getPublicKey().toSingle();
    }

    private Single<PublicKey> getRefreshKeyFactory(VaultKeyLoader vaultKeyLoader) {
        return vaultKeyLoader.loadSecretFromVault();
    }
}
