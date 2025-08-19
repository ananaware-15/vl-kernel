package com.tracelink.dnp.sdk.context.transport.js;

import com.tracelink.dnp.api.context.headers.Headers;
import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.api.context.transport.rx.MemoClientRx;
import com.tracelink.dnp.api.models.TLJsonObject;
import com.tracelink.dnp.polyglot.PolyglotInterop;
import com.tracelink.dnp.polyglot.docs.annotations.JsClass;
import com.tracelink.dnp.polyglot.docs.annotations.JsFunction;
import com.tracelink.dnp.polyglot.docs.annotations.JsParameter;
import com.tracelink.dnp.polyglot.docs.annotations.JsReturnType;
import com.tracelink.dnp.polyglot.js.Promise;
import com.tracelink.dnp.sdk.context.transport.rx.MemoClientRxImpl;
import com.tracelink.dnp.sdk.models.GenericTLObject;
import io.reactivex.Single;
import org.graalvm.polyglot.HostAccess;
import org.graalvm.polyglot.Value;

@JsClass(displayName = "MemoClient")
public class MemoClientJs {

    private final MemoClientRx delegate;
    private final PolyglotInterop polyglotInterop;

    MemoClientJs(MemoClientRx delegate, PolyglotInterop polyglotInterop) {
        this.delegate = delegate;
        this.polyglotInterop = polyglotInterop;
    }

    MemoClientJs(MemoClientJs clientJs, Headers headers, ContextLogger logger) {
        this.delegate = new MemoClientRxImpl(clientJs.delegate, headers, logger);
        this.polyglotInterop = clientJs.polyglotInterop;
    }

    @JsFunction(description = "Publishes the payload to all listeners on the given topic.",
            parameters = {
                    @JsParameter(name = "topic",
                            type = String.class,
                            description = "Name of the topic"),
                    @JsParameter(name = "payload",
                            type = GenericTLObject.class,
                            description = "Data to send")
            },
            returnType = @JsReturnType(type = Promise.class, genericType = Void.class))
    @HostAccess.Export
    public Value dispatch(String topic, TLJsonObject payload) {
        var result = delegate.dispatch(topic, payload);
        return polyglotInterop.toAsyncEmpty(result);
    }

    @JsFunction(description = "Publishes the payload to all listeners on the given topic.",
            parameters = {
                    @JsParameter(name = "topic",
                            type = String.class,
                            description = "Name of the topic"),
                    @JsParameter(name = "listener",
                            type = GenericTLObject.class,
                            description = "Memo listener")
            },
            returnType = @JsReturnType(type = Promise.class, genericType = String.class, description = "Listener ID"))
    @HostAccess.Export
    public Value addListener(String topic, Value listener) {
        return polyglotInterop.toAsyncString(Single.just(""));
    }

    @JsFunction(description = "Remove the topic listener.",
            parameters = {},
            returnType = @JsReturnType(type = Promise.class, genericType = Void.class))
    @HostAccess.Export
    public Value removeListener(String listenerId) {
        var result = delegate.removeListener(listenerId);
        return polyglotInterop.toAsyncEmpty(result);
    }
}
