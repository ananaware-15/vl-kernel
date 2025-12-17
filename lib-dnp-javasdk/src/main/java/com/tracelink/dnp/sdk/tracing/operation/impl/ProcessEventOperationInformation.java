package com.tracelink.dnp.sdk.tracing.operation.impl;

import com.tracelink.dnp.pojos.headers.internalrequestheaderv2.HeadersInternalRequestHeaderV2;
import com.tracelink.dnp.sdk.tracing.operation.OperationInformation;

import java.util.Map;

/**
 * OperationInformation implementation corresponding to the Process Event operation
 * (Opus SDK processing of an event off the Vert.x Event Bus).
 */
public class ProcessEventOperationInformation extends OperationInformation {

    private String eventTopic;

    /**
     * Create a new ProcessEventOperationInformation.
     */
    public ProcessEventOperationInformation() {
        super();
    }

    /**
     * Add an event topic.
     *
     * @param eventTopic - event topic
     * @return operation information
     */
    public ProcessEventOperationInformation withEventTopic(String eventTopic) {
        this.eventTopic = eventTopic;
        return this;
    }

    /**
     * Get the event topic.
     *
     * @return event topic
     */
    public String getEventTopic() {
        return eventTopic;
    }

    /**
     * Add a span operation type.
     *
     * @param spanOperationType - span operation type
     * @return operation information
     */
    public ProcessEventOperationInformation withSpanOperationType(SpanOperationType spanOperationType) {
        this.spanOperationType = spanOperationType;
        return this;
    }

    /**
     * Add an operation identifier.
     *
     * @param operationIdentifier - operation identifier
     * @return operation information
     */
    public ProcessEventOperationInformation withOperationIdentifier(String operationIdentifier) {
        this.operationIdentifier = operationIdentifier;
        return this;
    }

    /**
     * Add a processing identifier.
     *
     * @param processingIdentifier - processing identifier
     * @return operation information
     */
    public ProcessEventOperationInformation withProcessingIdentifier(String processingIdentifier) {
        this.processingIdentifier = processingIdentifier;
        return this;
    }

    /**
     * Add a module name.
     *
     * @param moduleName - module name
     * @return operation information
     */
    public ProcessEventOperationInformation withModuleName(String moduleName) {
        this.moduleName = moduleName;
        return this;
    }

    /**
     * Add an application name.
     *
     * @param applicationName - application name
     * @return operation information
     */
    public ProcessEventOperationInformation withApplicationName(String applicationName) {
        this.applicationName = applicationName;
        return this;
    }

    /**
     * Add an application ID.
     *
     * @param applicationId - application ID
     * @return operation information
     */
    public ProcessEventOperationInformation withApplicationId(String applicationId) {
        this.applicationId = applicationId;
        return this;
    }

    /**
     * Add a deployment ID.
     *
     * @param deploymentId - deployment ID
     * @return operation information
     */
    public ProcessEventOperationInformation withDeploymentId(String deploymentId) {
        this.deploymentId = deploymentId;
        return this;
    }

    /**
     * Add a manifest ID.
     *
     * @param manifestId - manifest ID
     * @return operation information
     */
    public ProcessEventOperationInformation withManifestId(String manifestId) {
        this.manifestId = manifestId;
        return this;
    }

    /**
     * Add an owner ID.
     *
     * @param ownerId - owner ID
     * @return operation information
     */
    public ProcessEventOperationInformation withOwnerId(String ownerId) {
        this.ownerId = ownerId;
        return this;
    }

    /**
     * Add a contextual owner ID.
     *
     * @param contextualOwnerId - contextual owner ID
     * @return operation information
     */
    public ProcessEventOperationInformation withContextualOwnerId(String contextualOwnerId) {
        this.contextualOwnerId = contextualOwnerId;
        return this;
    }

    /**
     * Add a license plate.
     *
     * @param licensePlate - license plate
     * @return operation information
     */
    public ProcessEventOperationInformation withLicensePlate(String licensePlate) {
        this.licensePlate = licensePlate;
        return this;
    }

    /**
     * Add Vert.x headers.
     *
     * @param vertxHeaders - Vert.x headers
     * @return operation information
     */
    public ProcessEventOperationInformation withVertxHeaders(Iterable<Map.Entry<String, String>> vertxHeaders) {
        this.vertxHeaders = vertxHeaders;
        return this;
    }

    /**
     * Add internal request headers in Opus flavor.
     *
     * @param internalRequestHeaders - internal request headers
     * @return operation information
     */
    public ProcessEventOperationInformation withInternalRequestHeaders(
            HeadersInternalRequestHeaderV2 internalRequestHeaders) {
        this.internalRequestHeaders = internalRequestHeaders;
        return this;
    }
}
