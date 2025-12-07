package com.tracelink.dnp.sdk.tracing.operation.impl;

import com.tracelink.dnp.api.models.TLJsonObject;
import com.tracelink.dnp.pojos.headers.internalrequestheaderv2.HeadersInternalRequestHeaderV2;
import com.tracelink.dnp.sdk.tracing.operation.OperationInformation;

import java.util.Map;

/**
 * OperationInformation implementation corresponding to the Dispatch Memo operation
 * (Opus SDK publishing of a memo to a Redis topic).
 */
public class DispatchMemoOperationInformation extends OperationInformation {

    private String topic;
    private TLJsonObject outgoingHeaders;

    /**
     * Create a new DispatchMemoOperationInformation.
     */
    public DispatchMemoOperationInformation() {
        super();
    }

    /**
     * Add a topic.
     *
     * @param topic - topic
     * @return operation information
     */
    public DispatchMemoOperationInformation withTopic(String topic) {
        this.topic = topic;
        return this;
    }

    /**
     * Get the topic.
     *
     * @return topic
     */
    public String getTopic() {
        return topic;
    }

    /**
     * Add outgoing headers.
     *
     * @param outgoingHeaders - outgoing headers
     * @return operation information
     */
    public DispatchMemoOperationInformation withOutgoingHeaders(TLJsonObject outgoingHeaders) {
        this.outgoingHeaders = outgoingHeaders;
        return this;
    }

    /**
     * Get the outgoing headers.
     *
     * @return outgoing headers
     */
    public TLJsonObject getOutgoingHeaders() {
        return outgoingHeaders;
    }

    /**
     * Add a span operation type.
     *
     * @param spanOperationType - span operation type
     * @return operation information
     */
    public DispatchMemoOperationInformation withSpanOperationType(SpanOperationType spanOperationType) {
        this.spanOperationType = spanOperationType;
        return this;
    }

    /**
     * Add an operation identifier.
     *
     * @param operationIdentifier - operation identifier
     * @return operation information
     */
    public DispatchMemoOperationInformation withOperationIdentifier(String operationIdentifier) {
        this.operationIdentifier = operationIdentifier;
        return this;
    }

    /**
     * Add a processing identifier.
     *
     * @param processingIdentifier - processing identifier
     * @return operation information
     */
    public DispatchMemoOperationInformation withProcessingIdentifier(String processingIdentifier) {
        this.processingIdentifier = processingIdentifier;
        return this;
    }

    /**
     * Add a module name.
     *
     * @param moduleName - module name
     * @return operation information
     */
    public DispatchMemoOperationInformation withModuleName(String moduleName) {
        this.moduleName = moduleName;
        return this;
    }

    /**
     * Add an application name.
     *
     * @param applicationName - application name
     * @return operation information
     */
    public DispatchMemoOperationInformation withApplicationName(String applicationName) {
        this.applicationName = applicationName;
        return this;
    }

    /**
     * Add an application ID.
     *
     * @param applicationId - application ID
     * @return operation information
     */
    public DispatchMemoOperationInformation withApplicationId(String applicationId) {
        this.applicationId = applicationId;
        return this;
    }

    /**
     * Add a deployment ID.
     *
     * @param deploymentId - deployment ID
     * @return operation information
     */
    public DispatchMemoOperationInformation withDeploymentId(String deploymentId) {
        this.deploymentId = deploymentId;
        return this;
    }

    /**
     * Add a manifest ID.
     *
     * @param manifestId - manifest ID
     * @return operation information
     */
    public DispatchMemoOperationInformation withManifestId(String manifestId) {
        this.manifestId = manifestId;
        return this;
    }

    /**
     * Add an owner ID.
     *
     * @param ownerId - owner ID
     * @return operation information
     */
    public DispatchMemoOperationInformation withOwnerId(String ownerId) {
        this.ownerId = ownerId;
        return this;
    }

    /**
     * Add a contextual owner ID.
     *
     * @param contextualOwnerId - contextual owner ID
     * @return operation information
     */
    public DispatchMemoOperationInformation withContextualOwnerId(String contextualOwnerId) {
        this.contextualOwnerId = contextualOwnerId;
        return this;
    }

    /**
     * Add a license plate.
     *
     * @param licensePlate - license plate
     * @return operation information
     */
    public DispatchMemoOperationInformation withLicensePlate(String licensePlate) {
        this.licensePlate = licensePlate;
        return this;
    }

    /**
     * Add Vert.x headers.
     *
     * @param vertxHeaders - Vert.x headers
     * @return operation information
     */
    public DispatchMemoOperationInformation withVertxHeaders(Iterable<Map.Entry<String, String>> vertxHeaders) {
        this.vertxHeaders = vertxHeaders;
        return this;
    }

    /**
     * Add internal request headers in Opus flavor.
     *
     * @param internalRequestHeaders - internal request headers
     * @return operation information
     */
    public DispatchMemoOperationInformation withInternalRequestHeaders(
            HeadersInternalRequestHeaderV2 internalRequestHeaders) {
        this.internalRequestHeaders = internalRequestHeaders;
        return this;
    }
}
