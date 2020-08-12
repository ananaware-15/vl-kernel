package com.tracelink.dnp.sdk.context.worldview.js.tldb;

import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.api.context.worldview.rx.TLDBClientRx;

public class TLDBClientJs {
    private TLDBClientRx tldbClient;
    private final ContextLogger logger;

    public TLDBClientJs(TLDBClientRx tldbClientRx, ContextLogger log) {
        this.tldbClient = tldbClient;
        this.logger = log;
    }

    // TODO: Expose tldb methods

    // TODO: TLDBReadContext to ReadContext
    // TODO: TLDBWriteContext to WriteContext
    // TODO: Single to JsPromise
}
