package com.tracelink.dnp.sdk.models.rot;

import com.fasterxml.jackson.annotation.JsonProperty;

public class ROTSchema {
    @JsonProperty("id")
    private String id;

    @JsonProperty("businessObjectTypeName")
    private String businessObjectTypeName;

    @JsonProperty("businessObjectTypeDisplayName")
    private String businessObjectTypeDisplayName;

    @JsonProperty("businessObjectTypeKind")
    private String businessObjectTypeKind;

    @JsonProperty("businessObjectTypeScope")
    private String businessObjectTypeScope;

    @JsonProperty("objectTypeSchemaVersion")
    private int objectTypeSchemaVersion;

    @JsonProperty("objectTypeSchemaSubversion")
    private long objectTypeSchemaSubversion;

    @JsonProperty("objectTypePersisterEngine")
    private String objectTypePersisterEngine;

    @JsonProperty("type")
    private String type;

    @JsonProperty("schemaType")
    private String schemaType;

    @JsonProperty("objectType")
    private String objectType;

    @JsonProperty("objectTypeSchemaId")
    private String objectTypeSchemaId;

    @JsonProperty("fields")
    private ROTFields fields;

    public String getId() {
        return id;
    }

    public void setId(String id) {
        this.id = id;
    }

    public String getBusinessObjectTypeName() {
        return businessObjectTypeName;
    }

    public void setBusinessObjectTypeName(String businessObjectTypeName) {
        this.businessObjectTypeName = businessObjectTypeName;
    }

    public String getBusinessObjectTypeDisplayName() {
        return businessObjectTypeDisplayName;
    }

    public void setBusinessObjectTypeDisplayName(String businessObjectTypeDisplayName) {
        this.businessObjectTypeDisplayName = businessObjectTypeDisplayName;
    }

    public String getBusinessObjectTypeKind() {
        return businessObjectTypeKind;
    }

    public void setBusinessObjectTypeKind(String businessObjectTypeKind) {
        this.businessObjectTypeKind = businessObjectTypeKind;
    }

    public String getBusinessObjectTypeScope() {
        return businessObjectTypeScope;
    }

    public void setBusinessObjectTypeScope(String businessObjectTypeScope) {
        this.businessObjectTypeScope = businessObjectTypeScope;
    }

    public int getObjectTypeSchemaVersion() {
        return objectTypeSchemaVersion;
    }

    public void setObjectTypeSchemaVersion(int objectTypeSchemaVersion) {
        this.objectTypeSchemaVersion = objectTypeSchemaVersion;
    }

    public long getObjectTypeSchemaSubversion() {
        return objectTypeSchemaSubversion;
    }

    public void setObjectTypeSchemaSubversion(long objectTypeSchemaSubversion) {
        this.objectTypeSchemaSubversion = objectTypeSchemaSubversion;
    }

    public String getObjectTypePersisterEngine() {
        return objectTypePersisterEngine;
    }

    public void setObjectTypePersisterEngine(String objectTypePersisterEngine) {
        this.objectTypePersisterEngine = objectTypePersisterEngine;
    }

    public String getType() {
        return type;
    }

    public void setType(String type) {
        this.type = type;
    }

    public String getSchemaType() {
        return schemaType;
    }

    public void setSchemaType(String schemaType) {
        this.schemaType = schemaType;
    }

    public String getObjectType() {
        return objectType;
    }

    public void setObjectType(String objectType) {
        this.objectType = objectType;
    }

    public String getObjectTypeSchemaId() {
        return objectTypeSchemaId;
    }

    public void setObjectTypeSchemaId(String objectTypeSchemaId) {
        this.objectTypeSchemaId = objectTypeSchemaId;
    }

    public ROTFields getROTFields() {
        return fields;
    }

    public void setFields(ROTFields fields) {
        this.fields = fields;
    }

// Getters and setters
}