package com.tracelink.dnp.sdk.context.secret;

import com.tracelink.dnp.api.context.secret.SecretClient;
import com.tracelink.dnp.utils.functional.Try;
import org.apache.commons.lang3.NotImplementedException;

public class SecretClientImpl implements SecretClient {

    private static final String EXCEPTION_MSG = "SecretClient not supported for non-Rx clients";

    @Override
    public Try<String> getGlobalSecret(String secretPath, String key) {
        return Try.failure(new NotImplementedException(EXCEPTION_MSG));
    }

    @Override
    public Try<String> getSecret(String secretPath, String key) {
        return Try.failure(new NotImplementedException(EXCEPTION_MSG));
    }

    @Override
    public Try<String> createSecret(String secretPath, String key, String val) {
        return Try.failure(new NotImplementedException(EXCEPTION_MSG));
    }

    @Override
    public Try<String> updateSecret(String secretPath, String key, String val) {
        return Try.failure(new NotImplementedException(EXCEPTION_MSG));
    }

    @Override
    public Try<String> deleteSecret(String secretPath, String key) {
        return Try.failure(new NotImplementedException(EXCEPTION_MSG));
    }
}
