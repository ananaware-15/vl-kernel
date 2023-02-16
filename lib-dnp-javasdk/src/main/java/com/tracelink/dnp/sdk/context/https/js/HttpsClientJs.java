package com.tracelink.dnp.sdk.context.https.js;

import com.tracelink.dnp.api.context.https.rx.HttpsClientRx;

public class HttpsClientJs {

    private final HttpsClientRx delegate;

    public HttpsClientJs(HttpsClientRx delegate) {
        this.delegate = delegate;
    }
}
