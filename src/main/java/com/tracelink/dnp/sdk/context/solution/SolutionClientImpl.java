package com.tracelink.dnp.sdk.context.solution;

import com.tracelink.dnp.api.context.solution.SolutionClient;
import com.tracelink.dnp.api.context.transport.EventClient;
import com.tracelink.dnp.pojos.headers.HeaderContextV2;
import com.tracelink.dnp.pojos.headers.internalrequestheaderv2.HeadersInternalRequestHeaderV2;
import com.tracelink.dnp.sdk.context.DnpContextBuilder;
import com.tracelink.dnp.sdk.networkadminclient.SolutionIdCache;
import com.tracelink.dnp.utils.functional.Try;
import org.graalvm.polyglot.HostAccess;

public class SolutionClientImpl implements SolutionClient {

    private String id; // TODO remove
    private String processNetworkId;
    private String appName;
    private String ownerId;
    private EventClient eventClient; // TODO change to be final

    // TODO remove if no longer needed
    public SolutionClientImpl(String solutionId) {
        this.id = solutionId;
    }

    public SolutionClientImpl(HeadersInternalRequestHeaderV2 header, EventClient eventClient) {
        this.processNetworkId = header.getProcessNetworkId();
        HeaderContextV2 headerContext = header.getContext();
        this.appName = headerContext.getAppName();
        this.ownerId = headerContext.getOwnerId();
        this.eventClient = eventClient;
    }

    /**
     * Retrieve the ID of the Solution associated with this context.
     *
     * @return The Solution ID
     */
    @Override
    @HostAccess.Export
    public Try<String> id() {
        return SolutionIdCache.getSolutionId(appName, ownerId, processNetworkId, eventClient);
    }
}
