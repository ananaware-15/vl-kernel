package com.tracelink.dnp.sdk.context.solution.js;

import com.tracelink.dnp.api.context.solution.rx.SolutionClientRx;
import com.tracelink.dnp.sdk.context.js.JsJava;
import com.tracelink.dnp.sdk.context.js.JsPromise;
import com.tracelink.dnp.sdk.context.js.JsPromiseString;
import org.graalvm.polyglot.HostAccess;
import org.graalvm.polyglot.Value;

public class SolutionClientJs {

    private final SolutionClientRx delegate;
    private final JsJava jsJava;

    public SolutionClientJs(SolutionClientRx delegate, JsJava jsJava) {
        this.delegate = delegate;
        this.jsJava = jsJava;
    }

    /**
     * Retrieve the ID of the Solution associated with this context.
     *
     * @return The Solution ID
     */
    @HostAccess.Export
    public Value id() {
        JsPromise executor = new JsPromiseString(delegate.id(), jsJava.getModuleContext());
        return jsJava.createPromise(executor);
    }
}
