package com.tracelink.dnp.sdk.context.worldview.js.elasticsearch;

import com.tracelink.dnp.api.context.worldview.rx.ElasticSearchClientRx;
import com.tracelink.dnp.api.context.worldview.rx.S3ClientRx;
import com.tracelink.dnp.sdk.context.js.JsJava;

public class ElasticSearchClientJs {

    private final ElasticSearchClientRx delegate;
    private final JsJava jsJava;

    public ElasticSearchClientJs(ElasticSearchClientRx delegate, JsJava jsJava) {
        this.delegate = delegate;
        this.jsJava = jsJava;
    }
}
