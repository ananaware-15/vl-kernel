package com.tracelink.dnp.sdk.authzclient.vault;

import java.security.PublicKey;

/**
 * The public key factory
 */
public interface PublicKeyFactory {
    /**
     * Returns a public key.
     * @return PublicKey the public key.
     * @throws IllegalArgumentException - Throws if the public key is missing.
     */
    PublicKey getPublicKey() throws IllegalArgumentException;
}
