package com.tracelink.dnp.sdk.models.rot;

import com.fasterxml.jackson.annotation.JsonProperty;

import java.util.Map;

public class ROTFields {
    @JsonProperty("id")
    private Field id;

    @JsonProperty("subType")
    private Field subType;

    @JsonProperty("createdByUserId")
    private Field createdByUserId;

    @JsonProperty("createdByUserIdentifier")
    private Field createdByUserIdentifier;

    @JsonProperty("creationDateTime")
    private Field creationDateTime;

    @JsonProperty("lastUpdatedByUserId")
    private Field lastUpdatedByUserId;

    @JsonProperty("lastUpdatedByUserIdentifier")
    private Field lastUpdatedByUserIdentifier;

    @JsonProperty("lastUpdatedDateTime")
    private Field lastUpdatedDateTime;

    @JsonProperty("currentBaseState")
    private Field currentBaseState;

    @JsonProperty("currentSubState")
    private Field currentSubState;

    @JsonProperty("data")
    private Map<String, RFTExtField> data;

    public Field getId() {
        return id;
    }

    public void setId(Field id) {
        this.id = id;
    }

    public Field getSubType() {
        return subType;
    }

    public void setSubType(Field subType) {
        this.subType = subType;
    }

    public Field getCreatedByUserId() {
        return createdByUserId;
    }

    public void setCreatedByUserId(Field createdByUserId) {
        this.createdByUserId = createdByUserId;
    }

    public Field getCreatedByUserIdentifier() {
        return createdByUserIdentifier;
    }

    public void setCreatedByUserIdentifier(Field createdByUserIdentifier) {
        this.createdByUserIdentifier = createdByUserIdentifier;
    }

    public Field getCreationDateTime() {
        return creationDateTime;
    }

    public void setCreationDateTime(Field creationDateTime) {
        this.creationDateTime = creationDateTime;
    }

    public Field getLastUpdatedByUserId() {
        return lastUpdatedByUserId;
    }

    public void setLastUpdatedByUserId(Field lastUpdatedByUserId) {
        this.lastUpdatedByUserId = lastUpdatedByUserId;
    }

    public Field getLastUpdatedByUserIdentifier() {
        return lastUpdatedByUserIdentifier;
    }

    public void setLastUpdatedByUserIdentifier(Field lastUpdatedByUserIdentifier) {
        this.lastUpdatedByUserIdentifier = lastUpdatedByUserIdentifier;
    }

    public Field getLastUpdatedDateTime() {
        return lastUpdatedDateTime;
    }

    public void setLastUpdatedDateTime(Field lastUpdatedDateTime) {
        this.lastUpdatedDateTime = lastUpdatedDateTime;
    }

    public Field getCurrentBaseState() {
        return currentBaseState;
    }

    public void setCurrentBaseState(Field currentBaseState) {
        this.currentBaseState = currentBaseState;
    }

    public Field getCurrentSubState() {
        return currentSubState;
    }

    public void setCurrentSubState(Field currentSubState) {
        this.currentSubState = currentSubState;
    }

    public Map<String, RFTExtField> getData() {
        return data;
    }

    public void setData(Map<String, RFTExtField> data) {
        this.data = data;
    }
// Getters and setters
    }