package com.tracelink.dnp.sdk.authzclient;

import com.tracelink.dnp.utils.functional.Try;
import io.reactivex.Single;

import java.security.PublicKey;

public interface VaultKeyLoader {

    /**
     * Loader initialization, must be called before any other
     *
     * @return Public key
     */
    Single<PublicKey> initialize();

    /**
     * Get the current public key.
     *
     * @return Public key
     */
    Try<PublicKey> getPublicKey();

    /**
     * Load public key from vault.
     *
     * @return The newly loaded public key
     */
    Single<PublicKey> loadSecretFromVault();
}
