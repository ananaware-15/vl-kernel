/*
 *
 *  * Copyright (C) 2020. TraceLink Inc.
 *  * All rights reserved.
 *  * www.tracelink.com
 *
 */

package com.tracelink.dnp.sdk.mpf.message;

import com.tracelink.dnp.utils.parser.Json;

import java.util.Map;

/**
 * The class for dnp message header
 */
public class DNPMessageHeaderInternal {

    private String licensePlate;
    private String localizationCode;
    private String ownerId;
    private String networkNodeId;
    private String publishingAppName;
    private String dataSpace;
    private String processNetworkId;
    private String partnerNetworkNodeId;
    private String businessObjectTypeId;
    private String contextualOwner;
    private String authzToken;
    private String spanId;
    private String traceId;
    private String eventName;
    private Map<String, Object> stack;

    public String getLicensePlate() {
        return licensePlate;
    }

    public void setLicensePlate(String licensePlate) {
        this.licensePlate = licensePlate;
    }

    public String getLocalizationCode() {
        return localizationCode;
    }

    public void setLocalizationCode(String localizationCode) {
        this.localizationCode = localizationCode;
    }

    public String getOwnerId() {
        return ownerId;
    }

    public void setOwnerId(String ownerId) {
        this.ownerId = ownerId;
    }

    public String getNetworkNodeId() {
        return networkNodeId;
    }

    public void setNetworkNodeId(String networkNodeId) {
        this.networkNodeId = networkNodeId;
    }

    public String getPublishingAppName() {
        return publishingAppName;
    }

    public void setPublishingAppName(String publishingAppName) {
        this.publishingAppName = publishingAppName;
    }

    public DNPMessageHeaderInternal withPublishingAppName(String publishingAppName) {
        this.publishingAppName = publishingAppName;
        return this;
    }

    public String getDataSpace() {
        return dataSpace;
    }

    public void setDataSpace(String dataSpace) {
        this.dataSpace = dataSpace;
    }

    public String getProcessNetworkId() {
        return processNetworkId;
    }

    public void setProcessNetworkId(String processNetworkId) {
        this.processNetworkId = processNetworkId;
    }

    public String getPartnerNetworkNodeId() {
        return partnerNetworkNodeId;
    }

    public void setPartnerNetworkNodeId(String partnerNetworkNodeId) {
        this.partnerNetworkNodeId = partnerNetworkNodeId;
    }

    public String getBusinessObjectTypeId() {
        return businessObjectTypeId;
    }

    public void setBusinessObjectTypeId(String businessObjectTypeId) {
        this.businessObjectTypeId = businessObjectTypeId;
    }

    public String getContextualOwner() {
        return contextualOwner;
    }

    public void setContextualOwner(String contextualOwner) {
        this.contextualOwner = contextualOwner;
    }

    public String getAuthzToken() {
        return authzToken;
    }

    public void setAuthzToken(String authzToken) {
        this.authzToken = authzToken;
    }

    public String getSpanId() {
        return spanId;
    }

    public void setSpanId(String spanId) {
        this.spanId = spanId;
    }

    public String getTraceId() {
        return traceId;
    }

    public void setTraceId(String traceId) {
        this.traceId = traceId;
    }

    public String getEventName() {
        return eventName;
    }

    public void setEventName(String eventName) {
        this.eventName = eventName;
    }

    public Map<String, Object> getStack() {
        return stack;
    }

    public void setStack(Map<String, Object> stack) {
        this.stack = stack;
    }

    /**
     * ToString that ignores AuthZ Token to prevent printing sensitive info
     *
     * @return String describing the object
     */
    @Override
    public String toString() {
        return "DNPMessageHeaderInternal{"
                + "licensePlate='" + licensePlate + '\''
                + ", localizationCode='" + localizationCode + '\''
                + ", ownerId='" + ownerId + '\''
                + ", networkNodeId='" + networkNodeId + '\''
                + ", appName='" + publishingAppName + '\''
                + ", dataSpace='" + dataSpace + '\''
                + ", processNetworkId='" + processNetworkId + '\''
                + ", partnerNetworkNodeId='" + partnerNetworkNodeId + '\''
                + ", businessObjectTypeId='" + businessObjectTypeId + '\''
                + ", contextualOwner='" + contextualOwner + '\''
                + ", spanId='" + spanId + '\''
                + ", traceId='" + traceId + '\''
                + ", eventName='" + eventName + '\''
                + '}';
    }

    /**
     * The clone method to create a new instance of MessageInternal that has the same content
     * @return  - a new instance that has the same content for this MessageInternal instance
     */
    public DNPMessageHeaderInternal clone() {
        return Json.encode(this)
                .flatMap(jsonStr -> Json.decodeValue(jsonStr, DNPMessageHeaderInternal.class))
                .orElseThrow(err -> new IllegalStateException("fail to clone MessageInternal", err));
    }
}
