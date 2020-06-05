package com.tracelink.dnp.sdk.authzclient.vault;

import com.tracelink.dnp.utils.functional.Try;

import java.security.PublicKey;

/**
 * The public key factory
 */
public interface PublicKeyFactory {

    /**
     * Returns a public key.
     *
     * @return PublicKey - The public key
     */
    Try<PublicKey> getPublicKey();
}
