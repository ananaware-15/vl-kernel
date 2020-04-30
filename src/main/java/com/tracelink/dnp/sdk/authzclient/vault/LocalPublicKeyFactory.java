package com.tracelink.dnp.sdk.authzclient.vault;

import java.security.PublicKey;

/**
 * The local public key factory
 */
public class LocalPublicKeyFactory implements PublicKeyFactory {
    /**
     * Returns the public key from the local file system.
     * This should only be used for local development!
     * @return the public key.
     * @throws IllegalArgumentException - Throws if the public key is missing.
     */
    @Override
    public PublicKey getPublicKey() throws IllegalArgumentException {
        // TODO: Generate a Public/Private key pair
        return null;
    }
}
