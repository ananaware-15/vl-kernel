package com.tracelink.dnp.sdk.context.worldview.js;

import com.tracelink.dnp.api.context.worldview.rx.WorldviewClientRx;
import com.tracelink.dnp.sdk.context.js.JsPromisify;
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
     * @param jsPromisify - The javascript promise transformer.
     */
    public WorldviewClientJs(
            WorldviewClientRx worldview,
            JsPromisify jsPromisify) {
        this.tldbClient = new TLDBClientJs(worldview.tldb(), jsPromisify);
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
