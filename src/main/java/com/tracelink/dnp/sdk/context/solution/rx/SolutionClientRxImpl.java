package com.tracelink.dnp.sdk.context.solution.rx;

import com.tracelink.dnp.api.context.solution.rx.SolutionClientRx;
import com.tracelink.dnp.api.context.transport.rx.EventClientRx;
import com.tracelink.dnp.pojos.headers.HeaderContextV2;
import com.tracelink.dnp.pojos.headers.internalrequestheaderv2.HeadersInternalRequestHeaderV2;
import com.tracelink.dnp.sdk.networkadminclient.SolutionIdCache;
import io.reactivex.Single;
import org.graalvm.polyglot.HostAccess;

public class SolutionClientRxImpl implements SolutionClientRx {

    private EventClientRx eventClientRx; // TODO change to be final
    private String processNetworkId;
    private String appName;
    private String ownerId;

    public SolutionClientRxImpl(HeadersInternalRequestHeaderV2 header, EventClientRx eventClientRx) {
        this.processNetworkId = header.getProcessNetworkId();
        HeaderContextV2 headerContext = header.getContext();
        this.appName = headerContext.getAppName();
        this.ownerId = headerContext.getOwnerId();
        this.eventClientRx = eventClientRx;
    }

    /**
     * Retrieve the ID of the Solution associated with this context.
     *
     * @return The Solution ID
     */
    @Override
    @HostAccess.Export
    public Single<String> id() {
        return SolutionIdCache.getSolutionId(appName, ownerId, processNetworkId, eventClientRx).toSingle();
    }
}
