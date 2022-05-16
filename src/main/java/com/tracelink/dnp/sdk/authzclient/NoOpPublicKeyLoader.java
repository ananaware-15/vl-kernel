package com.tracelink.dnp.sdk.authzclient;

import com.tracelink.dnp.utils.functional.Try;
import io.jsonwebtoken.JwtParser;
import io.reactivex.Single;
import org.apache.commons.lang3.NotImplementedException;

import java.security.PublicKey;

public class NoOpPublicKeyLoader implements VaultKeyLoader {

    @Override
    public Single<PublicKey> initialize() {
        return Single.error(
                new NotImplementedException("Attempted VaultKeyLoader initialize before loaded by verticle"));
    }

    @Override
    public Single<JwtParser> getTokenParser() {
        return Single.error(
                new NotImplementedException("Attempted VaultKeyLoader getTokenParser before loaded by verticle"));
    }

    @Override
    public Single<JwtParser> reload() {
        return Single.error(
                new NotImplementedException("Attempted VaultKeyLoader reload before loaded by verticle"));
    }
}
