package com.tracelink.dnp.sdk.context.js;

import com.tracelink.dnp.api.context.headers.Headers;
import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.api.context.rx.DnpContextRx;
import com.tracelink.dnp.sdk.context.logging.js.ContextLoggerJsImpl;
import com.tracelink.dnp.sdk.context.transport.js.TransportClientJsImpl;
import org.graalvm.polyglot.Context;
import org.graalvm.polyglot.HostAccess;
import org.graalvm.polyglot.Value;

public class DnpContextJsImpl {

    @FunctionalInterface
    public interface CreatePromiseFunction {
        Value create(JsPromise jsPromise);
    }

    private final Headers headers;
    private final ContextLogger logger;
    private final TransportClientJsImpl transportClient;
    private Value createPromiseFunction;

    public DnpContextJsImpl(DnpContextRx delegate) {
        this.headers = delegate.headers();
        this.logger = new ContextLoggerJsImpl(delegate.log());
        this.transportClient = new TransportClientJsImpl(delegate.transport(), this::createPromise);
    }

    public DnpContextJsImpl init(Context context) {
        this.createPromiseFunction = context.getBindings("js").getMember("_tlAwaitExecutor");
        return this;
    }

    @HostAccess.Export
    public Headers headers() {
        return headers;
    }

    @HostAccess.Export
    public ContextLogger log() {
        return logger;
    }

    @HostAccess.Export
    public TransportClientJsImpl transport() {
        return transportClient;
    }

    private Value createPromise(JsPromise jsPromise) {
        return createPromiseFunction.execute(jsPromise);
    }
}
