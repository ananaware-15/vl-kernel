package com.tracelink.dnp.sdk.context.worldview.js.tldb;

import com.tracelink.dnp.api.context.rx.DnpContextRx;
import com.tracelink.dnp.api.context.worldview.rx.TLDBClientRx;
import com.tracelink.dnp.api.context.worldview.tldb.context.ReadContext;
import com.tracelink.dnp.api.exceptions.DnpException;
import com.tracelink.dnp.sdk.context.js.DnpContextJs;
import com.tracelink.dnp.sdk.context.js.JsClient;
import org.graalvm.polyglot.Value;
import org.graalvm.polyglot.HostAccess;

/**
 * The TLDB javascript client.
 */
public class TLDBClientJs extends JsClient {
    private TLDBClientRx tldbClient;
    private final DnpContextRx delegate;

    /**
     * Initializes the TLDB javascript client.
     * @param tldbClientRx - The Rx TLDB client.
     * @param createPromiseFunction - The create promise function.
     * @param delegate - The DNP Rx context delegate.
     */
    public TLDBClientJs(
            TLDBClientRx tldbClientRx,
            DnpContextJs.CreatePromiseFunction createPromiseFunction,
            DnpContextRx delegate) {
        super(createPromiseFunction);
        this.tldbClient = tldbClientRx;
        this.delegate = delegate;
    }

    @HostAccess.Export
    public Value getOne(String value, TLDBReadContext readContext) throws DnpException {
        var result = this.tldbClient.getOne(value, toReadContext(readContext));
        return this.toPromiseJson(result);
    }

    private ReadContext toReadContext(TLDBReadContext tldbContext) throws DnpException {
        // Converts external TLDB Context to internal
        return ReadContext.builder(delegate)
                .setKeyOnly(tldbContext.isKeyOnly())
                .setResultFields(tldbContext.getResultFields())
                .build();
    }

    // TODO: Expose tldb methods
    // TODO: TLDBWriteContext to WriteContext
}
