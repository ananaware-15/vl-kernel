package com.tracelink.dnp.sdk.authzclient.token;

import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.sdk.authzclient.VaultKeyLoader;

import java.util.Optional;

/**
 * The remote authz client factory.
 */
class RemoteAuthzTokenClientFactory {

    /**
     * Returns an instance of TLAuthzTokenClient configured for remote deployment.
     * @param logger - The dnp context logger.
     * @param authzToken -
     * @return - TLAuthzTokenClient
     */
    public TLAuthzTokenClient getInstance(ContextLogger logger, String authzToken) {
        return new TLAuthzTokenClient(
                () -> Optional.ofNullable(VaultKeyLoader.getInstance().getPublicKey())
                        .orElseThrow(() -> new IllegalArgumentException("Vault Public Key not found")),
                authzToken,
                logger
        );
    }
}
