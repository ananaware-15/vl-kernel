package com.tracelink.dnp.sdk.context.solution;

import com.tracelink.dnp.api.context.solution.SolutionClient;
import com.tracelink.dnp.pojos.headers.HeaderContextV2;
import com.tracelink.dnp.pojos.headers.internalrequestheaderv2.HeadersInternalRequestHeaderV2;
import com.tracelink.dnp.sdk.context.DnpContextBuilder;
import com.tracelink.dnp.sdk.networkadminclient.SolutionIdCache;
import org.graalvm.polyglot.HostAccess;

public class SolutionClientImpl implements SolutionClient {

    private final String id;

    public SolutionClientImpl(String solutionId) {
        this.id = solutionId;
    }

    /**
     * Retrieve the ID of the Solution associated with this context.
     *
     * @return The Solution ID
     */
    @Override
    @HostAccess.Export
    public String id() {
        return id;
    }
}
