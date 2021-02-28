package com.tracelink.dnp.sdk.context.solution.js;

import com.tracelink.dnp.api.context.solution.SolutionClient;
import com.tracelink.dnp.sdk.context.js.JsJava;
import io.reactivex.Single;
import org.graalvm.polyglot.HostAccess;
import org.graalvm.polyglot.Value;

@Deprecated
public class SolutionClientJs {

    private final SolutionClient delegate;
    private final JsJava jsJava;

    public SolutionClientJs(SolutionClient delegate, JsJava jsJava) {
        this.jsJava = jsJava;
        this.delegate = delegate;
    }

    /**
     * Retrieve the ID of the Solution associated with this context.
     *
     * @return The Solution ID
     */
    @HostAccess.Export
    public String id() {
        return delegate.id();
    }

    /**
     * Retrieve the ID of the Solution associated with this context (Single implementation)x.
     *
     * @return The Solution ID
     */
    @Deprecated
    @HostAccess.Export
    public Value idSingle() {
        Single<String> result = delegate.idSingle();
        return jsJava.toPromiseJsonFromString(result);
    }
}
