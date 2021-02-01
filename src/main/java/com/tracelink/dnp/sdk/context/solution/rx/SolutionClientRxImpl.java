package com.tracelink.dnp.sdk.context.solution.rx;

import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.api.context.solution.rx.SolutionClientRx;
import com.tracelink.dnp.api.context.transport.rx.EventClientRx;
import com.tracelink.dnp.pojos.headers.HeaderContextV2;
import com.tracelink.dnp.pojos.headers.internalrequestheaderv2.HeadersInternalRequestHeaderV2;
import com.tracelink.dnp.sdk.networkadminclient.SolutionIdCache;
import io.reactivex.Single;
import org.graalvm.polyglot.HostAccess;

public class SolutionClientRxImpl implements SolutionClientRx {

    private final String PROCESS_NETWORK_ID;
    private final String APP_NAME;
    private final String OWNER_ID;
    private final EventClientRx EVENT_CLIENT_RX;
    private final ContextLogger LOGGER;

    public SolutionClientRxImpl(HeadersInternalRequestHeaderV2 header,
                                EventClientRx eventClientRx,
                                ContextLogger logger) {
        this.PROCESS_NETWORK_ID = header.getProcessNetworkId();
        HeaderContextV2 headerContext = header.getContext();
        this.APP_NAME = headerContext.getAppName();
        this.OWNER_ID = headerContext.getOwnerId();
        this.EVENT_CLIENT_RX = eventClientRx;
        this.LOGGER = logger;
    }

    /**
     * Retrieve the ID of the Solution associated with this context.
     *
     * @return The Solution ID
     */
    @Override
    @HostAccess.Export
    public Single<String> id() {
        return SolutionIdCache.getSolutionId(APP_NAME, OWNER_ID, PROCESS_NETWORK_ID, EVENT_CLIENT_RX, LOGGER);
    }
}
