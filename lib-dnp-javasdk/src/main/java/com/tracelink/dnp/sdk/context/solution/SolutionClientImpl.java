package com.tracelink.dnp.sdk.context.solution;

import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.api.context.solution.SolutionClient;
import com.tracelink.dnp.sdk.annotations.js.JsClass;
import com.tracelink.dnp.sdk.annotations.js.JsFunction;
import com.tracelink.dnp.sdk.annotations.js.JsParameter;
import com.tracelink.dnp.sdk.annotations.js.JsReturnType;
import com.tracelink.dnp.sdk.utils.ScheduledRxUtils;
import org.apache.commons.lang3.StringUtils;
import org.graalvm.polyglot.HostAccess;

@JsClass(displayName = "SolutionClient")
public class SolutionClientImpl implements SolutionClient {

    private final String solutionId;
    private final String dataspace;
    private boolean ignoreSolutionIdLookupException;
    private final ContextLogger logger;

    /**
     * Construct a SolutionClientImpl.
     *  @param solutionId                       - Solution ID
     * @param dataspace                         - dataspace
     * @param logger                            - Context Logger
     * @param ignoreSolutionIdLookupException   - IgnoreSolutionIdLookupException
     */

    public SolutionClientImpl(String solutionId, String dataspace,
                              ContextLogger logger, Boolean ignoreSolutionIdLookupException) {
        this.solutionId = solutionId;
        this.dataspace = dataspace;
        this.ignoreSolutionIdLookupException = ignoreSolutionIdLookupException;
        this.logger = logger;
    }

    public boolean getIgnoreSolutionIdLookupException() {
        return ignoreSolutionIdLookupException;
    }

    public String getDataspace() {
        return dataspace;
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
        SolutionIdResolver solutionIdResolver = new SolutionIdResolver(logger, ignoreSolutionIdLookupException);
        return ScheduledRxUtils.tryFromSingle(solutionIdResolver.getSolutionId(serviceId, dataspace))
                .orElse(StringUtils.EMPTY);
    }
}