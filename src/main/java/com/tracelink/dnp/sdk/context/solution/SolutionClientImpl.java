package com.tracelink.dnp.sdk.context.solution;

import com.tracelink.dnp.api.context.solution.SolutionClient;
import org.graalvm.polyglot.HostAccess;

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
    @HostAccess.Export
    public String id() {
        return solutionId;
    }
}
