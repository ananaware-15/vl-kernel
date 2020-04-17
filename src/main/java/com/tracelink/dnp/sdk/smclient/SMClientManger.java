package com.tracelink.dnp.sdk.smclient;

import com.tracelink.dnp.api.context.secret.rx.SecretClientRx;

public class SMClientManger {
    private static SecretClientRx secretClientRx = null;

    public static SecretClientRx getSecretClientRx() {
        return secretClientRx;
    }

    public static void setSecretClientRx(SecretClientRx secretClientRx) {
        SMClientManger.secretClientRx = secretClientRx;
    }
}
