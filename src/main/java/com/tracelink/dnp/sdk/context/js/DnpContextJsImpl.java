package com.tracelink.dnp.sdk.context.js;

import com.tracelink.dnp.api.context.rx.DnpContextRx;
import com.tracelink.dnp.sdk.context.transport.js.TransportClientJsImpl;
import org.graalvm.polyglot.Context;
import org.graalvm.polyglot.HostAccess;
import org.graalvm.polyglot.Value;

public class DnpContextJsImpl {

    @FunctionalInterface
    public interface CreatePromiseFunction {
        Value create(JsPromise jsPromise);
    }

    private final TransportClientJsImpl transportClient;
    private Value createPromiseFunction;

    public DnpContextJsImpl(DnpContextRx delegate) {
        this.transportClient = new TransportClientJsImpl(delegate.transport(), this::createPromise);
    }

    public DnpContextJsImpl init(Context context) {
        this.createPromiseFunction = context.getBindings("js").getMember("_tlAwaitExecutor");
        return this;
    }

    @HostAccess.Export
    public TransportClientJsImpl transport() {
        return transportClient;
    }

    private Value createPromise(JsPromise jsPromise) {
        return createPromiseFunction.execute(jsPromise);
    }
}
