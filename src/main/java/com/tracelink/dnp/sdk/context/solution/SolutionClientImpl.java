package com.tracelink.dnp.sdk.context.solution;

import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.api.context.solution.SolutionClient;
import com.tracelink.dnp.api.context.transport.EventClient;
import com.tracelink.dnp.api.context.transport.rx.EventClientRx;
import com.tracelink.dnp.sdk.annotations.js.JsClass;
import com.tracelink.dnp.sdk.annotations.js.JsFunction;
import com.tracelink.dnp.sdk.annotations.js.JsParameter;
import com.tracelink.dnp.sdk.annotations.js.JsReturnType;
import com.tracelink.dnp.sdk.utils.ScheduledRxUtils;
import org.apache.commons.lang3.StringUtils;
import org.apache.commons.lang3.tuple.Triple;
import org.graalvm.polyglot.HostAccess;

import java.util.Objects;

@JsClass(displayName = "SolutionClient")
public class SolutionClientImpl implements SolutionClient {

    private final String solutionId;
    private final Triple<String,String,String> cacheTriple;
    private EventClient eventClient;
    private EventClientRx eventClientRx;
    private final ContextLogger logger;

    /**
     * Construct a SolutionClientImpl.
     *
     * @param solutionId    - Solution ID
     * @param eventClientRx - Rx eventClient
     * @param logger   - Context Logger
     * @param cacheTriple - Triple containing ProcessNetworkId, AppName and ownerID
     */

    public SolutionClientImpl(String solutionId, EventClientRx eventClientRx, ContextLogger logger,
                              Triple<String,String,String> cacheTriple) {
        this.solutionId = solutionId;
        this.eventClientRx = eventClientRx;
        this.logger = logger;
        this.cacheTriple = cacheTriple;
    }

    /**
     * Construct a SolutionClientImpl.
     *
     * @param solutionId  - Solution ID
     * @param eventClient - nonRxEventClient
     * @param logger   - Context Logger
     * @param cacheTriple - Triple containing ProcessNetworkId, AppName and ownerID
     */
    public SolutionClientImpl(String solutionId, EventClient eventClient, ContextLogger logger,
                              Triple<String,String,String> cacheTriple) {
        this.solutionId = solutionId;
        this.eventClient = eventClient;
        this.logger = logger;
        this.cacheTriple = cacheTriple;
    }

    /**
     * Retrieve the ID of the Solution associated with this context.
     *
     * @return The Solution ID
     */
    @Override
    @JsFunction(description = "Retrieve the ID of the Solution associated with this context",
            parameters = {},
            returnType = @JsReturnType(type = String.class, description = "Solution ID"))
    @HostAccess.Export
    public String id() {
        return solutionId;
    }

    /**
     * Retrieve the ID of the Solution associated using ServiceID
     *
     * @return The Solution ID
     */
    @Override
    @JsFunction(description = "Retrieve the ID of the Solution using serviceId",
            parameters = {@JsParameter(type = String.class,
                    name = "serviceId",
                    description = "ServiceId")},
            returnType = @JsReturnType(type = String.class, description = "Solution ID"))
    @HostAccess.Export
    public String idUsingServiceId(String serviceId) {
        if (Objects.nonNull(eventClientRx)) {
            return ScheduledRxUtils.tryFromSingle(SolutionIdCache
                            .getSolutionIdForServiceId(serviceId, eventClientRx, logger, cacheTriple))
                    .onFailure(exception -> logger
                            .error("TLNK-42484 Error occured when fetching solutionId for serviceID: {}, with {}",
                                    serviceId, exception))
                    .orElse(StringUtils.EMPTY);
        } else if (Objects.nonNull(eventClient)) {
            return SolutionIdCache.getSolutionIdForServiceId(serviceId, eventClient, logger, cacheTriple)
                    .onFailure(exception -> logger
                            .error("Error occured when fetching solutionId for serviceID TLNK-42484: {}, with {}",
                                    serviceId, exception))
                    .orElse(StringUtils.EMPTY);
        } else {
            logger.error("All contexts are null, cannot fetch solutionId for serviceID TLNK-42484:: {}", serviceId);
            return StringUtils.EMPTY;
        }
    }
}