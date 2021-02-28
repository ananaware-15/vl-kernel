package com.tracelink.dnp.sdk.context.solution.rx;

import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.api.context.solution.rx.SolutionClientRx;
import com.tracelink.dnp.api.context.transport.rx.EventClientRx;
import com.tracelink.dnp.pojos.headers.HeaderContextV2;
import com.tracelink.dnp.pojos.headers.internalrequestheaderv2.HeadersInternalRequestHeaderV2;
import com.tracelink.dnp.sdk.context.solution.SolutionIdCache;
import io.reactivex.Single;
import org.graalvm.polyglot.HostAccess;

@Deprecated
public class SolutionClientRxImpl implements SolutionClientRx {

    private final String processNetworkId;
    private final String appName;
    private final String ownerId;
    private final EventClientRx eventClientRx;
    private final ContextLogger logger;

    /**
     * Construct a SolutionClientRxImpl.
     *
     * @param header        - Internal request header
     * @param eventClientRx - Event client (RX)
     * @param logger        - Context logger
     */
    public SolutionClientRxImpl(HeadersInternalRequestHeaderV2 header,
                                EventClientRx eventClientRx,
                                ContextLogger logger) {
        this.processNetworkId = header.getProcessNetworkId();
        HeaderContextV2 headerContext = header.getContext();
        this.appName = headerContext.getAppName();
        this.ownerId = headerContext.getOwnerId();
        this.eventClientRx = eventClientRx;
        this.logger = logger;
    }

    /**
     * Retrieve the ID of the Solution associated with this context.
     *
     * @return The Solution ID
     */
    @Override
    @HostAccess.Export
    public Single<String> id() {
        return SolutionIdCache.getSolutionId(appName, ownerId, processNetworkId, eventClientRx, logger);
    }
}
