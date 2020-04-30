package com.tracelink.dnp.sdk.authzclient.vault;

import com.tracelink.dnp.sdk.authzclient.VaultKeyLoader;

import java.security.PublicKey;
import java.util.Optional;

/**
 * The vault public key factory.
 */
public class VaultPublicKeyFactory implements PublicKeyFactory {
    /**
     * Returns the public key from vault.
     * @return the public key.
     * @throws IllegalArgumentException - Throws if the public key is missing.
     */
    @Override
    public PublicKey getPublicKey() throws IllegalArgumentException {
        return Optional.ofNullable(VaultKeyLoader.getInstance().getPublicKey())
                .orElseThrow(() -> new IllegalArgumentException("Vault Public Key not found"));
    }
}
