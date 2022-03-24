package com.tracelink.dnp.sdk.authzclient;

import io.jsonwebtoken.JwtParser;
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
     * Gets the token parser.
     *
     * @return The JwtParser that already uses the loaded vault public key
     */
    Single<JwtParser> getTokenParser();

    /**
     * Reloads the token parser.
     *
     * @return The JwtParser with updated vault public key
     */
    Single<JwtParser> reload();
}
