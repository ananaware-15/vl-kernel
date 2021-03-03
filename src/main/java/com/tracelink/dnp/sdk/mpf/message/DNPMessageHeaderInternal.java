/*
 *
 *  * Copyright (C) 2020. TraceLink Inc.
 *  * All rights reserved.
 *  * www.tracelink.com
 *
 */

package com.tracelink.dnp.sdk.mpf.message;

import java.util.Map;

/**
 * The class for dnp message header
 */
public class DNPMessageHeaderInternal {

    private String licensePlate;
    private String localizationCode;
    private String ownerId;
    private String networkNodeId;
    private String appName;
    private String dataSpace;
    private String processNetworkId;
    private String partnerNetworkNodeId;
    private String businessProcessTypeId;
    private String contextualOwner;
    private String authzToken;
    private String spanId;
    private String traceId;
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

    public String getAppName() {
        return appName;
    }

    public void setAppName(String appName) {
        this.appName = appName;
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

    public String getBusinessProcessTypeId() {
        return businessProcessTypeId;
    }

    public void setBusinessProcessTypeId(String businessProcessTypeId) {
        this.businessProcessTypeId = businessProcessTypeId;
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
                + ", appName='" + appName + '\''
                + ", dataSpace='" + dataSpace + '\''
                + ", processNetworkId='" + processNetworkId + '\''
                + ", partnerNetworkNodeId='" + partnerNetworkNodeId + '\''
                + ", businessProcessTypeId='" + businessProcessTypeId + '\''
                + ", contextualOwner='" + contextualOwner + '\''
                + ", spanId='" + spanId + '\''
                + ", traceId='" + traceId + '\''
                + '}';
    }
}
