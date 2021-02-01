package com.tracelink.dnp.sdk.context.solution;

import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.api.context.solution.SolutionClient;
import com.tracelink.dnp.api.context.transport.EventClient;
import com.tracelink.dnp.pojos.headers.HeaderContextV2;
import com.tracelink.dnp.pojos.headers.internalrequestheaderv2.HeadersInternalRequestHeaderV2;
import com.tracelink.dnp.sdk.networkadminclient.SolutionIdCache;
import com.tracelink.dnp.utils.functional.Try;
import org.graalvm.polyglot.HostAccess;

public class SolutionClientImpl implements SolutionClient {

    private final String processNetworkId;
    private final String appName;
    private final String ownerId;
    private final EventClient eventClient;
    private final ContextLogger logger;

    /**
     * Construct a SolutionClientImpl.
     *
     * @param header        - Internal request header
     * @param eventClient   - Event client (Non-RX)
     * @param logger        - Context logger
     */
    public SolutionClientImpl(HeadersInternalRequestHeaderV2 header,
                              EventClient eventClient,
                              ContextLogger logger) {
        this.processNetworkId = header.getProcessNetworkId();
        HeaderContextV2 headerContext = header.getContext();
        this.appName = headerContext.getAppName();
        this.ownerId = headerContext.getOwnerId();
        this.eventClient = eventClient;
        this.logger = logger;
    }

    /**
     * Retrieve the ID of the Solution associated with this context.
     *
     * @return The Solution ID
     */
    @Override
    @HostAccess.Export
    public Try<String> id() {
        return SolutionIdCache.getSolutionId(appName, ownerId, processNetworkId, eventClient, logger);
    }
}
