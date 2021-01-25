package com.tracelink.dnp.sdk.context.solution.rx;

import com.tracelink.dnp.api.context.solution.rx.SolutionClientRx;
import com.tracelink.dnp.pojos.headers.HeaderContextV2;
import com.tracelink.dnp.pojos.headers.internalrequestheaderv2.HeadersInternalRequestHeaderV2;
import com.tracelink.dnp.sdk.context.DnpContextBuilder;
import com.tracelink.dnp.sdk.networkadminclient.SolutionIdCache;

public class SolutionClientRxImpl implements SolutionClientRx {

    private final String id;

    public SolutionClientRxImpl(String solutionId) {
        this.id = solutionId;
    }

    /**
     * Retrieve the ID of the Solution associated with this context.
     *
     * @return The Solution ID
     */
    @Override
    public String id() {
        return id;
    }
}
