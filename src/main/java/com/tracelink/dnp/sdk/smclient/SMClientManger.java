package com.tracelink.dnp.sdk.smclient;

import com.tracelink.dnp.api.context.SecretClient;

public class SMClientManger {
    private static SecretClient secretClient = null;

    public static SecretClient getSecretClient() {
        return secretClient;
    }

    public static void setSecretClient(SecretClient secretClient) {
        SMClientManger.secretClient = secretClient;
    }
}
