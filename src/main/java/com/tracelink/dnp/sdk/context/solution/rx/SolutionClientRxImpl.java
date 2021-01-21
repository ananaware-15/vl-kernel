package com.tracelink.dnp.sdk.context.solution.rx;

import com.tracelink.dnp.api.context.solution.rx.SolutionClientRx;
import com.tracelink.dnp.pojos.headers.HeaderContextV2;
import com.tracelink.dnp.pojos.headers.internalrequestheaderv2.HeadersInternalRequestHeaderV2;
import com.tracelink.dnp.sdk.context.DnpContextBuilder;
import com.tracelink.dnp.sdk.utils.SolutionIdService;

public class SolutionClientRxImpl implements SolutionClientRx {

    private final String id;

    public SolutionClientRxImpl(DnpContextBuilder builder) {
        id = getSolutionId(builder.getHeader());
    }

    private String getSolutionId(HeadersInternalRequestHeaderV2 header) {
        HeaderContextV2 headerContext = header.getContext();
        return SolutionIdService.getSolutionId(headerContext.getAppName(),
                                               headerContext.getOwnerId(),
                                               header.getProcessNetworkId())
                                .orElseThrow(ex -> new RuntimeException("Failed to retrieve Solution ID", ex));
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
