package com.tracelink.dnp.sdk.context.solution;

import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.api.context.solution.SolutionClient;
import com.tracelink.dnp.api.context.transport.EventClient;
import com.tracelink.dnp.api.context.transport.rx.EventClientRx;
import com.tracelink.dnp.polyglot.docs.annotations.JsClass;
import com.tracelink.dnp.polyglot.docs.annotations.JsFunction;
import com.tracelink.dnp.polyglot.docs.annotations.JsParameter;
import com.tracelink.dnp.polyglot.docs.annotations.JsReturnType;
import com.tracelink.dnp.sdk.utils.ScheduledRxUtils;
import org.apache.commons.lang3.StringUtils;
import org.graalvm.polyglot.HostAccess;

import java.util.Objects;

@JsClass(displayName = "SolutionClient")
public class SolutionClientImpl implements SolutionClient {

    private final String solutionId;
    private final String dataspace;
    private boolean s3SolutionIdFallback;
    private EventClient eventClient;
    private EventClientRx eventClientRx;
    private final ContextLogger logger;

    /**
     * Construct a SolutionClientImpl.
     *  @param solutionId                       - Solution ID
     * @param dataspace                         - dataspace
     * @param eventClientRx                     - Rx eventClient
     * @param logger                            - Context Logger
     * @param s3SolutionIdFallback   - IgnoreSolutionIdLookupException
     */

    public SolutionClientImpl(String solutionId, String dataspace, EventClientRx eventClientRx,
                              ContextLogger logger, Boolean s3SolutionIdFallback) {
        this.solutionId = solutionId;
        this.dataspace = dataspace;
        this.s3SolutionIdFallback = s3SolutionIdFallback;
        this.eventClientRx = eventClientRx;
        this.logger = logger;
    }

    /**
     * Construct a SolutionClientImpl.
     *  @param solutionId                       - Solution ID
     * @param dataspace                         - dataspace
     * @param eventClient                       - nonRxEventClient
     * @param logger                            - Context Logger
     * @param s3SolutionIdFallback   - IgnoreSolutionIdLookupException
     */
    public SolutionClientImpl(String solutionId, String dataspace, EventClient eventClient,
                              ContextLogger logger, Boolean s3SolutionIdFallback) {
        this.solutionId = solutionId;
        this.dataspace = dataspace;
        this.s3SolutionIdFallback = s3SolutionIdFallback;
        this.eventClient = eventClient;
        this.logger = logger;
    }

    public boolean isS3SolutionIdFallback() {
        return s3SolutionIdFallback;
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
    public String id(String serviceId) {
        if (Objects.nonNull(eventClientRx)) {
            return ScheduledRxUtils.tryFromSingle(SolutionIdCache
                            .getSolutionId(serviceId, dataspace, eventClientRx,
                                    logger, s3SolutionIdFallback))
                    .onFailure(exception -> logger
                            .error("Error occurred when fetching solutionId for serviceID: {}, with {}",
                                    serviceId, exception))
                    .orElse(StringUtils.EMPTY);
        } else if (Objects.nonNull(eventClient)) {
            return SolutionIdCache.getSolutionId(serviceId, dataspace, eventClient,
                    logger, s3SolutionIdFallback)
                    .onFailure(exception -> logger
                            .error("Error occurred when fetching solutionId for serviceID: {}, with {}",
                                    serviceId, exception))
                    .orElse(StringUtils.EMPTY);
        } else {
            logger.error("All contexts are null, cannot fetch solutionId for serviceID: {}", serviceId);
            return StringUtils.EMPTY;
        }
    }
}