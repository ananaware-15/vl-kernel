package com.tracelink.dnp.sdk.context.solution.js;

import com.tracelink.dnp.api.context.solution.rx.SolutionClientRx;
import org.graalvm.polyglot.HostAccess;

public class SolutionClientJs {

    private final SolutionClientRx delegate;

    public SolutionClientJs(SolutionClientRx delegate) {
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
}
