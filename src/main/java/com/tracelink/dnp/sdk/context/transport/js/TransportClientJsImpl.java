package com.tracelink.dnp.sdk.context.transport.js;

import com.tracelink.dnp.api.context.transport.rx.TransportClientRx;
import com.tracelink.dnp.sdk.context.js.DnpContextJsImpl.CreatePromiseFunction;
import org.graalvm.polyglot.HostAccess;

public class TransportClientJsImpl {

    private final EventClientJsImpl eventClient;

    public TransportClientJsImpl(TransportClientRx delegate, CreatePromiseFunction createPromiseFunction) {
        this.eventClient = new EventClientJsImpl(delegate.events(), createPromiseFunction);
    }

    @HostAccess.Export
    public EventClientJsImpl events() {
        return eventClient;
    }
}
