/*
 *
 *  * Copyright (C) 2020. TraceLink Inc.
 *  * All rights reserved.
 *  * www.tracelink.com
 *
 */

package com.tracelink.dnp.sdk.mpf.message;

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
    private String contextualOwner;
    private String authzToken;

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
                + ", contextualOwner='" + contextualOwner + '\''
                + '}';
    }
}
