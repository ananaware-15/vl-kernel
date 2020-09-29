package com.tracelink.dnp.sdk.context.transport.js;

import com.tracelink.dnp.api.context.transport.rx.TransportClientRx;
import com.tracelink.dnp.sdk.context.js.DnpContextJs.CreatePromiseFunction;
import com.tracelink.dnp.sdk.context.js.JsJava;
import org.graalvm.polyglot.HostAccess;

public class TransportClientJs {

    private final EventClientJs eventClient;

    public TransportClientJs(TransportClientRx delegate, JsJava jsJava) {
        this.eventClient = new EventClientJs(delegate.events(), jsJava);
    }

    @HostAccess.Export
    public EventClientJs events() {
        return eventClient;
    }
}
