package com.tracelink.dnp.sdk.authzclient;

import com.tracelink.dnp.utils.functional.Try;
import io.reactivex.Single;
import org.apache.commons.lang3.NotImplementedException;

import java.security.PublicKey;

public class NoOpPublicKeyLoader implements VaultKeyLoader {

    @Override
    public Single<PublicKey> initialize() {
        return Single.error(new NotImplementedException("NoOpPublicKeyLoader does not implement initialize"));
    }

    @Override
    public Try<PublicKey> getPublicKey() {
        return Try.failure(new NotImplementedException("NoOpPublicKeyLoader does not implement getPublicKey"));
    }

    @Override
    public Single<PublicKey> loadSecretFromVault() {
        return Single.error(new NotImplementedException("NoOpPublicKeyLoader does not implement loadSecretFromVault"));
    }
}
