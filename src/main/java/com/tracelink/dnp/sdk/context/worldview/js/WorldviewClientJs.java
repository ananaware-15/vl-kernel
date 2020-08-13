package com.tracelink.dnp.sdk.context.worldview.js;

import com.tracelink.dnp.api.context.rx.DnpContextRx;
import com.tracelink.dnp.api.context.worldview.rx.WorldviewClientRx;
import com.tracelink.dnp.sdk.context.js.DnpContextJs;
import com.tracelink.dnp.sdk.context.worldview.js.tldb.TLDBClientJs;
import org.graalvm.polyglot.HostAccess;

/**
 * Worldview client for js.
 */
public class WorldviewClientJs {
    private final TLDBClientJs tldbClient;

    /**
     * Constructor for worldview js client.
     * @param worldview - The Rx worldview client instance.
     * @param createPromiseFunction - The create promise function.
     * @param delegate - The DnpContextRx delegate.
     */
    public WorldviewClientJs(
            WorldviewClientRx worldview,
            DnpContextJs.CreatePromiseFunction createPromiseFunction,
            DnpContextRx delegate) {
        this.tldbClient = new TLDBClientJs(worldview.tldb(), createPromiseFunction, delegate);
    }

    /**
     * The TLDB client.
     * @return TLDB client instance.
     */
    @HostAccess.Export
    public TLDBClientJs tldb() {
        return tldbClient;
    }
}
