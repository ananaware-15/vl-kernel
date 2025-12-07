package com.tracelink.dnp.sdk.tracing.operation.impl;

import com.tracelink.dnp.api.models.TLJsonObject;
import com.tracelink.dnp.pojos.headers.internalrequestheaderv2.HeadersInternalRequestHeaderV2;
import com.tracelink.dnp.sdk.tracing.operation.OperationInformation;

import java.util.Map;

/**
 * OperationInformation implementation corresponding to the Process Event operation
 * (Opus SDK processing of an event off the Vert.x Event Bus).
 */
public class ProcessMemoOperationInformation extends OperationInformation {

    private String topic;

    /**
     * Create a new ProcessEventOperationInformation.
     */
    public ProcessMemoOperationInformation() {
        super();
    }

    /**
     * Add a topic.
     *
     * @param topic - topic
     * @return operation information
     */
    public ProcessMemoOperationInformation withEventTopic(String topic) {
        this.topic = topic;
        return this;
    }

    /**
     * Get the event topic.
     *
     * @return event topic
     */
    public String getTopic() {
        return topic;
    }

    /**
     * Add a span operation type.
     *
     * @param spanOperationType - span operation type
     * @return operation information
     */
    public ProcessMemoOperationInformation withSpanOperationType(SpanOperationType spanOperationType) {
        this.spanOperationType = spanOperationType;
        return this;
    }

    /**
     * Add an operation identifier.
     *
     * @param operationIdentifier - operation identifier
     * @return operation information
     */
    public ProcessMemoOperationInformation withOperationIdentifier(String operationIdentifier) {
        this.operationIdentifier = operationIdentifier;
        return this;
    }

    /**
     * Add a processing identifier.
     *
     * @param processingIdentifier - processing identifier
     * @return operation information
     */
    public ProcessMemoOperationInformation withProcessingIdentifier(String processingIdentifier) {
        this.processingIdentifier = processingIdentifier;
        return this;
    }

    /**
     * Add a module name.
     *
     * @param moduleName - module name
     * @return operation information
     */
    public ProcessMemoOperationInformation withModuleName(String moduleName) {
        this.moduleName = moduleName;
        return this;
    }

    /**
     * Add an application name.
     *
     * @param applicationName - application name
     * @return operation information
     */
    public ProcessMemoOperationInformation withApplicationName(String applicationName) {
        this.applicationName = applicationName;
        return this;
    }

    /**
     * Add an application ID.
     *
     * @param applicationId - application ID
     * @return operation information
     */
    public ProcessMemoOperationInformation withApplicationId(String applicationId) {
        this.applicationId = applicationId;
        return this;
    }

    /**
     * Add a deployment ID.
     *
     * @param deploymentId - deployment ID
     * @return operation information
     */
    public ProcessMemoOperationInformation withDeploymentId(String deploymentId) {
        this.deploymentId = deploymentId;
        return this;
    }

    /**
     * Add a manifest ID.
     *
     * @param manifestId - manifest ID
     * @return operation information
     */
    public ProcessMemoOperationInformation withManifestId(String manifestId) {
        this.manifestId = manifestId;
        return this;
    }

    /**
     * Add an owner ID.
     *
     * @param ownerId - owner ID
     * @return operation information
     */
    public ProcessMemoOperationInformation withOwnerId(String ownerId) {
        this.ownerId = ownerId;
        return this;
    }

    /**
     * Add a contextual owner ID.
     *
     * @param contextualOwnerId - contextual owner ID
     * @return operation information
     */
    public ProcessMemoOperationInformation withContextualOwnerId(String contextualOwnerId) {
        this.contextualOwnerId = contextualOwnerId;
        return this;
    }

    /**
     * Add a license plate.
     *
     * @param licensePlate - license plate
     * @return operation information
     */
    public ProcessMemoOperationInformation withLicensePlate(String licensePlate) {
        this.licensePlate = licensePlate;
        return this;
    }

    /**
     * Add Vert.x headers.
     *
     * @param vertxHeaders - Vert.x headers
     * @return operation information
     */
    public ProcessMemoOperationInformation withVertxHeaders(Iterable<Map.Entry<String, String>> vertxHeaders) {
        this.vertxHeaders = vertxHeaders;
        return this;
    }

    /**
     * Add internal request headers in Opus flavor.
     *
     * @param internalRequestHeaders - internal request headers
     * @return operation information
     */
    public ProcessMemoOperationInformation withInternalRequestHeaders(
            HeadersInternalRequestHeaderV2 internalRequestHeaders) {
        this.internalRequestHeaders = internalRequestHeaders;
        return this;
    }
}
