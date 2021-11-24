package com.tracelink.dnp.sdk.context.solution;

import com.tracelink.dnp.api.context.solution.SolutionClient;
import com.tracelink.dnp.sdk.annotations.js.JsClass;
import com.tracelink.dnp.sdk.annotations.js.JsFunction;
import com.tracelink.dnp.sdk.annotations.js.JsReturnType;
import org.graalvm.polyglot.HostAccess;

@JsClass(displayName = "SolutionClient")
public class SolutionClientImpl implements SolutionClient {

    private final String solutionId;

    /**
     * Construct a SolutionClientImpl.
     *
     * @param solutionId - Solution IDD
     */
    public SolutionClientImpl(String solutionId) {
        this.solutionId = solutionId;
    }

    /**
     * Retrieve the ID of the Solution associated with this context.
     *
     * @return The Solution ID
     */
    @Override
    @JsFunction(description = "Retrieve the ID of the Solution associated with this context",
            parameters = {},
            returnType = @JsReturnType(type = String.class, description = "Solution ID"))
    @HostAccess.Export
    public String id() {
        return solutionId;
    }

    @Override
    public String id(String serviceId) {
        //TODO: override this with implementation from https://bitbucket.org/tracelinkinc/lib-tde-javasdk/pull-requests/1699;
        return null;
    }
}
