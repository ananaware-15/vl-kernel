package com.tracelink.dnp.sdk.context.worldview.js.tldb;

import com.tracelink.dnp.api.context.worldview.rx.TLDBClientRx;
import com.tracelink.dnp.api.context.worldview.tldb.context.ReadContext;
import com.tracelink.dnp.api.exceptions.DnpException;
import com.tracelink.dnp.sdk.context.js.JsPromisify;
import org.graalvm.polyglot.Value;
import org.graalvm.polyglot.HostAccess;

/**
 * The TLDB javascript client.
 */
public class TLDBClientJs {
    private TLDBClientRx tldbClient;
    private final JsPromisify jsPromisify;

    /**
     * Initializes the TLDB javascript client.
     * @param tldbClientRx - The Rx TLDB client.
     * @param jsPromisify - The javascript promise transformer.
     */
    public TLDBClientJs(
            TLDBClientRx tldbClientRx,
            JsPromisify jsPromisify) {
        this.tldbClient = tldbClientRx;
        this.jsPromisify = jsPromisify;
    }

    @HostAccess.Export
    public Value createReadContext() {
        return Value.asValue(new TLDBReadContext());
    }

    @HostAccess.Export
    public Value getOne(String value, TLDBReadContext readContext) throws DnpException {
        var result = this.tldbClient.getOne(value, toReadContext(readContext));
        return jsPromisify.toPromiseJson(result);
    }

    private ReadContext toReadContext(TLDBReadContext tldbContext) throws DnpException {
        // Converts external TLDB Context to internal
        return ReadContext.builder()
                .setKeyOnly(tldbContext.isKeyOnly())
                .setResultFields(tldbContext.getResultFields())
                .build();
    }

    // TODO: Expose tldb methods
    // TODO: TLDBWriteContext to WriteContext
}
