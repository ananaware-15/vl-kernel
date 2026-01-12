package com.tracelink.dnp.sdk.tracing.operation;

import com.tracelink.dnp.pojos.headers.internalrequestheaderv2.HeadersInternalRequestHeaderV2;

import java.util.Map;

/**
 * Parent for all different types of Opus operations being represented as OpenTelemetry spans.
 */
public abstract class OperationInformation {

    protected SpanOperationType spanOperationType;
    protected String operationIdentifier; // ex. event prefix, message prefix, etc.
    protected String processingIdentifier; // unique identifier per operation processing instance
    protected String moduleName;
    protected String applicationName;
    protected String applicationId;
    protected String deploymentId;
    protected String manifestId;
    protected String ownerId;
    protected String contextualOwnerId;
    protected String licensePlate;
    protected Iterable<Map.Entry<String, String>> vertxHeaders;
    protected HeadersInternalRequestHeaderV2 internalRequestHeaders;

    /**
     * Create a new OperationInformation.
     */
    public OperationInformation() {
    }

    /**
     * Get the span operation type.
     *
     * @return span operation type
     */
    public SpanOperationType getSpanOperationType() {
        return spanOperationType;
    }

    /**
     * Get the operation identifier.
     *
     * @return operation identifier
     */
    public String getOperationIdentifier() {
        return operationIdentifier;
    }

    /**
     * Get the processing identifier.
     *
     * @return processing identifier
     */
    public String getProcessingIdentifier() {
        return processingIdentifier;
    }

    /**
     * Get the module name.
     *
     * @return module name
     */
    public String getModuleName() {
        return moduleName;
    }

    /**
     * Get the application name.
     *
     * @return application name
     */
    public String getApplicationName() {
        return applicationName;
    }

    /**
     * Get the application ID.
     *
     * @return application ID
     */
    public String getApplicationId() {
        return applicationId;
    }

    /**
     * Get the deployment ID
     *
     * @return deployment ID
     */
    public String getDeploymentId() {
        return deploymentId;
    }

    /**
     * Get the manifest ID.
     *
     * @return manifest ID
     */
    public String getManifestId() {
        return manifestId;
    }

    /**
     * Get the owner ID.
     *
     * @return owner ID
     */
    public String getOwnerId() {
        return ownerId;
    }

    /**
     * Get the contextual owner ID.
     *
     * @return contextual owner ID
     */
    public String getContextualOwnerId() {
        return contextualOwnerId;
    }

    /**
     * Get the license plate.
     *
     * @return license plate
     */
    public String getLicensePlate() {
        return licensePlate;
    }

    /**
     * Get the Vert.x headers.
     *
     * @return Vert.x headers
     */
    public Iterable<Map.Entry<String, String>> getVertxHeaders() {
        return vertxHeaders;
    }

    /**
     * Get the internal request headers in Opus flavor.
     *
     * @return internal request headers
     */
    public HeadersInternalRequestHeaderV2 getInternalRequestHeaders() {
        return internalRequestHeaders;
    }

    /**
     * Type of operation the span corresponds to.
     */
    public enum SpanOperationType {
        SEND_EVENT,
        PROCESS_EVENT,
        DISPATCH_MEMO,
        PROCESS_MEMO,
        SEND_MESSAGE,
        PROCESS_MESSAGE,
        INTERNAL
    }
}
