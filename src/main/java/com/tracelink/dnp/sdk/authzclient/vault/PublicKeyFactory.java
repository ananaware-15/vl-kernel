package com.tracelink.dnp.sdk.authzclient.vault;

import com.tracelink.dnp.sdk.authzclient.VaultKeyLoader;
import com.tracelink.dnp.utils.functional.Try;
import io.reactivex.Single;

import java.security.PublicKey;

/**
 * The public key factory
 */
public interface PublicKeyFactory {

    /**
     * Returns a public key.
     *
     * @param vaultKeyLoader - the secret key loader
     * @return PublicKey - The public key
     */
    Single<PublicKey> getPublicKey(VaultKeyLoader vaultKeyLoader);
}
