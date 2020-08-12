package com.tracelink.dnp.sdk.context.worldview.js;

import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.api.context.worldview.rx.WorldviewClientRx;
import com.tracelink.dnp.sdk.context.worldview.js.tldb.TLDBClientJs;
import org.graalvm.polyglot.HostAccess;

public class WorldviewClientJs {
    private final TLDBClientJs tldbClient;

    public WorldviewClientJs(WorldviewClientRx worldview, ContextLogger log) {
        this.tldbClient = new TLDBClientJs(worldview.tldb(), log);
    }

    @HostAccess.Export
    public TLDBClientJs tldb() {
        return tldbClient;
    }
}
