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

    private final String PROCESS_NETWORK_ID;
    private final String APP_NAME;
    private final String OWNER_ID;
    private final EventClient EVENT_CLIENT;
    private final ContextLogger LOGGER;

    public SolutionClientImpl(HeadersInternalRequestHeaderV2 header,
                              EventClient eventClient,
                              ContextLogger logger) {
        this.PROCESS_NETWORK_ID = header.getProcessNetworkId();
        HeaderContextV2 headerContext = header.getContext();
        this.APP_NAME = headerContext.getAppName();
        this.OWNER_ID = headerContext.getOwnerId();
        this.EVENT_CLIENT = eventClient;
        this.LOGGER = logger;
    }

    /**
     * Retrieve the ID of the Solution associated with this context.
     *
     * @return The Solution ID
     */
    @Override
    @HostAccess.Export
    public Try<String> id() {
        return SolutionIdCache.getSolutionId(APP_NAME, OWNER_ID, PROCESS_NETWORK_ID, EVENT_CLIENT, LOGGER);
    }
}
