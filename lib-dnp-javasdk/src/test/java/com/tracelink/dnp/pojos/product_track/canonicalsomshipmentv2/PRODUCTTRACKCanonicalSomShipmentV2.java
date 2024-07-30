
package com.tracelink.dnp.pojos.product_track.canonicalsomshipmentv2;

import com.fasterxml.jackson.annotation.JsonAnyGetter;
import com.fasterxml.jackson.annotation.JsonAnySetter;
import com.fasterxml.jackson.annotation.JsonIgnore;
import com.fasterxml.jackson.annotation.JsonInclude;
import com.fasterxml.jackson.annotation.JsonProperty;
import com.fasterxml.jackson.annotation.JsonPropertyDescription;
import com.fasterxml.jackson.annotation.JsonPropertyOrder;
import com.tracelink.dnp.api.TLObject;

import java.util.HashMap;
import java.util.Map;

@JsonInclude(JsonInclude.Include.NON_NULL)
@JsonPropertyOrder({
    "id",
    "schemaId",
    "schemaVersion",
    "dataVersion",
    "objectType",
    "createdByUserId",
    "creationDateTime",
    "lastUpdatedByUserId",
    "lastUpdatedDateTime",
    "currentBaseState",
    "currentSubState",
    "subWorkflowName",
    "contextualOwnerId",
    "ownerId",
    "subType",
    "data"
})
public class PRODUCTTRACKCanonicalSomShipmentV2 implements TLObject
{

    /**
     * 
     * (Required)
     * 
     */
    @JsonProperty("id")
    private String id;
    /**
     * 
     * (Required)
     * 
     */
    @JsonProperty("schemaId")
    private String schemaId;
    /**
     * 
     * (Required)
     * 
     */
    @JsonProperty("schemaVersion")
    private Integer schemaVersion;
    @JsonProperty("dataVersion")
    private Integer dataVersion;
    /**
     * name of type definition.
     * (Required)
     * 
     */
    @JsonProperty("objectType")
    @JsonPropertyDescription("name of type definition")
    private String objectType;
    /**
     * userId who creates the objectType.
     * 
     */
    @JsonProperty("createdByUserId")
    @JsonPropertyDescription("userId who creates the objectType")
    private String createdByUserId;
    /**
     * date created in Epoch time format.
     * 
     */
    @JsonProperty("creationDateTime")
    @JsonPropertyDescription("date created in Epoch time format")
    private Long creationDateTime;
    /**
     * userId who updates the objectType.
     * 
     */
    @JsonProperty("lastUpdatedByUserId")
    @JsonPropertyDescription("userId who updates the objectType")
    private String lastUpdatedByUserId;
    /**
     * date created in Epoch time format.
     * 
     */
    @JsonProperty("lastUpdatedDateTime")
    @JsonPropertyDescription("date created in Epoch time format")
    private Long lastUpdatedDateTime;
    /**
     * Workflow BaseState used by Workflow API.
     * 
     */
    @JsonProperty("currentBaseState")
    @JsonPropertyDescription("Workflow BaseState used by Workflow API")
    private String currentBaseState;
    /**
     * WorkFlow SubState used by Workflow API.
     * 
     */
    @JsonProperty("currentSubState")
    @JsonPropertyDescription("WorkFlow SubState used by Workflow API")
    private String currentSubState;
    /**
     * SubWorkFlow name used by Workflow API.
     * 
     */
    @JsonProperty("subWorkflowName")
    @JsonPropertyDescription("SubWorkFlow name used by Workflow API")
    private String subWorkflowName;
    /**
     * Contextual Owning company of application.
     * 
     */
    @JsonProperty("contextualOwnerId")
    @JsonPropertyDescription("Contextual Owning company of application")
    private String contextualOwnerId;
    /**
     * Owning company of application.
     * 
     */
    @JsonProperty("ownerId")
    @JsonPropertyDescription("Owning company of application")
    private String ownerId;
    /**
     * SubType used to create the objectType.
     * 
     */
    @JsonProperty("subType")
    @JsonPropertyDescription("SubType used to create the objectType")
    private String subType;
    /**
     * 
     * (Required)
     * 
     */
    @JsonProperty("data")
    private Data data;
    @JsonIgnore
    private Map<String, Object> additionalProperties = new HashMap<String, Object>();

    /**
     * 
     * (Required)
     * 
     */
    @JsonProperty("id")
    public String getId() {
        return id;
    }

    /**
     * 
     * (Required)
     * 
     */
    @JsonProperty("id")
    public void setId(String id) {
        this.id = id;
    }

    public PRODUCTTRACKCanonicalSomShipmentV2 withId(String id) {
        this.id = id;
        return this;
    }

    /**
     * 
     * (Required)
     * 
     */
    @JsonProperty("schemaId")
    public String getSchemaId() {
        return schemaId;
    }

    /**
     * 
     * (Required)
     * 
     */
    @JsonProperty("schemaId")
    public void setSchemaId(String schemaId) {
        this.schemaId = schemaId;
    }

    public PRODUCTTRACKCanonicalSomShipmentV2 withSchemaId(String schemaId) {
        this.schemaId = schemaId;
        return this;
    }

    /**
     * 
     * (Required)
     * 
     */
    @JsonProperty("schemaVersion")
    public Integer getSchemaVersion() {
        return schemaVersion;
    }

    /**
     * 
     * (Required)
     * 
     */
    @JsonProperty("schemaVersion")
    public void setSchemaVersion(Integer schemaVersion) {
        this.schemaVersion = schemaVersion;
    }

    public PRODUCTTRACKCanonicalSomShipmentV2 withSchemaVersion(Integer schemaVersion) {
        this.schemaVersion = schemaVersion;
        return this;
    }

    @JsonProperty("dataVersion")
    public Integer getDataVersion() {
        return dataVersion;
    }

    @JsonProperty("dataVersion")
    public void setDataVersion(Integer dataVersion) {
        this.dataVersion = dataVersion;
    }

    public PRODUCTTRACKCanonicalSomShipmentV2 withDataVersion(Integer dataVersion) {
        this.dataVersion = dataVersion;
        return this;
    }

    /**
     * name of type definition.
     * (Required)
     * 
     */
    @JsonProperty("objectType")
    public String getObjectType() {
        return objectType;
    }

    /**
     * name of type definition.
     * (Required)
     * 
     */
    @JsonProperty("objectType")
    public void setObjectType(String objectType) {
        this.objectType = objectType;
    }

    public PRODUCTTRACKCanonicalSomShipmentV2 withObjectType(String objectType) {
        this.objectType = objectType;
        return this;
    }

    /**
     * userId who creates the objectType.
     * 
     */
    @JsonProperty("createdByUserId")
    public String getCreatedByUserId() {
        return createdByUserId;
    }

    /**
     * userId who creates the objectType.
     * 
     */
    @JsonProperty("createdByUserId")
    public void setCreatedByUserId(String createdByUserId) {
        this.createdByUserId = createdByUserId;
    }

    public PRODUCTTRACKCanonicalSomShipmentV2 withCreatedByUserId(String createdByUserId) {
        this.createdByUserId = createdByUserId;
        return this;
    }

    /**
     * date created in Epoch time format.
     * 
     */
    @JsonProperty("creationDateTime")
    public Long getCreationDateTime() {
        return creationDateTime;
    }

    /**
     * date created in Epoch time format.
     * 
     */
    @JsonProperty("creationDateTime")
    public void setCreationDateTime(Long creationDateTime) {
        this.creationDateTime = creationDateTime;
    }

    public PRODUCTTRACKCanonicalSomShipmentV2 withCreationDateTime(Long creationDateTime) {
        this.creationDateTime = creationDateTime;
        return this;
    }

    /**
     * userId who updates the objectType.
     * 
     */
    @JsonProperty("lastUpdatedByUserId")
    public String getLastUpdatedByUserId() {
        return lastUpdatedByUserId;
    }

    /**
     * userId who updates the objectType.
     * 
     */
    @JsonProperty("lastUpdatedByUserId")
    public void setLastUpdatedByUserId(String lastUpdatedByUserId) {
        this.lastUpdatedByUserId = lastUpdatedByUserId;
    }

    public PRODUCTTRACKCanonicalSomShipmentV2 withLastUpdatedByUserId(String lastUpdatedByUserId) {
        this.lastUpdatedByUserId = lastUpdatedByUserId;
        return this;
    }

    /**
     * date created in Epoch time format.
     * 
     */
    @JsonProperty("lastUpdatedDateTime")
    public Long getLastUpdatedDateTime() {
        return lastUpdatedDateTime;
    }

    /**
     * date created in Epoch time format.
     * 
     */
    @JsonProperty("lastUpdatedDateTime")
    public void setLastUpdatedDateTime(Long lastUpdatedDateTime) {
        this.lastUpdatedDateTime = lastUpdatedDateTime;
    }

    public PRODUCTTRACKCanonicalSomShipmentV2 withLastUpdatedDateTime(Long lastUpdatedDateTime) {
        this.lastUpdatedDateTime = lastUpdatedDateTime;
        return this;
    }

    /**
     * Workflow BaseState used by Workflow API.
     * 
     */
    @JsonProperty("currentBaseState")
    public String getCurrentBaseState() {
        return currentBaseState;
    }

    /**
     * Workflow BaseState used by Workflow API.
     * 
     */
    @JsonProperty("currentBaseState")
    public void setCurrentBaseState(String currentBaseState) {
        this.currentBaseState = currentBaseState;
    }

    public PRODUCTTRACKCanonicalSomShipmentV2 withCurrentBaseState(String currentBaseState) {
        this.currentBaseState = currentBaseState;
        return this;
    }

    /**
     * WorkFlow SubState used by Workflow API.
     * 
     */
    @JsonProperty("currentSubState")
    public String getCurrentSubState() {
        return currentSubState;
    }

    /**
     * WorkFlow SubState used by Workflow API.
     * 
     */
    @JsonProperty("currentSubState")
    public void setCurrentSubState(String currentSubState) {
        this.currentSubState = currentSubState;
    }

    public PRODUCTTRACKCanonicalSomShipmentV2 withCurrentSubState(String currentSubState) {
        this.currentSubState = currentSubState;
        return this;
    }

    /**
     * SubWorkFlow name used by Workflow API.
     * 
     */
    @JsonProperty("subWorkflowName")
    public String getSubWorkflowName() {
        return subWorkflowName;
    }

    /**
     * SubWorkFlow name used by Workflow API.
     * 
     */
    @JsonProperty("subWorkflowName")
    public void setSubWorkflowName(String subWorkflowName) {
        this.subWorkflowName = subWorkflowName;
    }

    public PRODUCTTRACKCanonicalSomShipmentV2 withSubWorkflowName(String subWorkflowName) {
        this.subWorkflowName = subWorkflowName;
        return this;
    }

    /**
     * Contextual Owning company of application.
     * 
     */
    @JsonProperty("contextualOwnerId")
    public String getContextualOwnerId() {
        return contextualOwnerId;
    }

    /**
     * Contextual Owning company of application.
     * 
     */
    @JsonProperty("contextualOwnerId")
    public void setContextualOwnerId(String contextualOwnerId) {
        this.contextualOwnerId = contextualOwnerId;
    }

    public PRODUCTTRACKCanonicalSomShipmentV2 withContextualOwnerId(String contextualOwnerId) {
        this.contextualOwnerId = contextualOwnerId;
        return this;
    }

    /**
     * Owning company of application.
     * 
     */
    @JsonProperty("ownerId")
    public String getOwnerId() {
        return ownerId;
    }

    /**
     * Owning company of application.
     * 
     */
    @JsonProperty("ownerId")
    public void setOwnerId(String ownerId) {
        this.ownerId = ownerId;
    }

    public PRODUCTTRACKCanonicalSomShipmentV2 withOwnerId(String ownerId) {
        this.ownerId = ownerId;
        return this;
    }

    /**
     * SubType used to create the objectType.
     * 
     */
    @JsonProperty("subType")
    public String getSubType() {
        return subType;
    }

    /**
     * SubType used to create the objectType.
     * 
     */
    @JsonProperty("subType")
    public void setSubType(String subType) {
        this.subType = subType;
    }

    public PRODUCTTRACKCanonicalSomShipmentV2 withSubType(String subType) {
        this.subType = subType;
        return this;
    }

    /**
     * 
     * (Required)
     * 
     */
    @JsonProperty("data")
    public Data getData() {
        return data;
    }

    /**
     * 
     * (Required)
     * 
     */
    @JsonProperty("data")
    public void setData(Data data) {
        this.data = data;
    }

    public PRODUCTTRACKCanonicalSomShipmentV2 withData(Data data) {
        this.data = data;
        return this;
    }

    @JsonAnyGetter
    public Map<String, Object> getAdditionalProperties() {
        return this.additionalProperties;
    }

    @JsonAnySetter
    public void setAdditionalProperty(String name, Object value) {
        this.additionalProperties.put(name, value);
    }

    public PRODUCTTRACKCanonicalSomShipmentV2 withAdditionalProperty(String name, Object value) {
        this.additionalProperties.put(name, value);
        return this;
    }

    @Override
    public String toString() {
        StringBuilder sb = new StringBuilder();
        sb.append(PRODUCTTRACKCanonicalSomShipmentV2 .class.getName()).append('@').append(Integer.toHexString(System.identityHashCode(this))).append('[');
        sb.append("id");
        sb.append('=');
        sb.append(((this.id == null)?"<null>":this.id));
        sb.append(',');
        sb.append("schemaId");
        sb.append('=');
        sb.append(((this.schemaId == null)?"<null>":this.schemaId));
        sb.append(',');
        sb.append("schemaVersion");
        sb.append('=');
        sb.append(((this.schemaVersion == null)?"<null>":this.schemaVersion));
        sb.append(',');
        sb.append("dataVersion");
        sb.append('=');
        sb.append(((this.dataVersion == null)?"<null>":this.dataVersion));
        sb.append(',');
        sb.append("objectType");
        sb.append('=');
        sb.append(((this.objectType == null)?"<null>":this.objectType));
        sb.append(',');
        sb.append("createdByUserId");
        sb.append('=');
        sb.append(((this.createdByUserId == null)?"<null>":this.createdByUserId));
        sb.append(',');
        sb.append("creationDateTime");
        sb.append('=');
        sb.append(((this.creationDateTime == null)?"<null>":this.creationDateTime));
        sb.append(',');
        sb.append("lastUpdatedByUserId");
        sb.append('=');
        sb.append(((this.lastUpdatedByUserId == null)?"<null>":this.lastUpdatedByUserId));
        sb.append(',');
        sb.append("lastUpdatedDateTime");
        sb.append('=');
        sb.append(((this.lastUpdatedDateTime == null)?"<null>":this.lastUpdatedDateTime));
        sb.append(',');
        sb.append("currentBaseState");
        sb.append('=');
        sb.append(((this.currentBaseState == null)?"<null>":this.currentBaseState));
        sb.append(',');
        sb.append("currentSubState");
        sb.append('=');
        sb.append(((this.currentSubState == null)?"<null>":this.currentSubState));
        sb.append(',');
        sb.append("subWorkflowName");
        sb.append('=');
        sb.append(((this.subWorkflowName == null)?"<null>":this.subWorkflowName));
        sb.append(',');
        sb.append("contextualOwnerId");
        sb.append('=');
        sb.append(((this.contextualOwnerId == null)?"<null>":this.contextualOwnerId));
        sb.append(',');
        sb.append("ownerId");
        sb.append('=');
        sb.append(((this.ownerId == null)?"<null>":this.ownerId));
        sb.append(',');
        sb.append("subType");
        sb.append('=');
        sb.append(((this.subType == null)?"<null>":this.subType));
        sb.append(',');
        sb.append("data");
        sb.append('=');
        sb.append(((this.data == null)?"<null>":this.data));
        sb.append(',');
        sb.append("additionalProperties");
        sb.append('=');
        sb.append(((this.additionalProperties == null)?"<null>":this.additionalProperties));
        sb.append(',');
        if (sb.charAt((sb.length()- 1)) == ',') {
            sb.setCharAt((sb.length()- 1), ']');
        } else {
            sb.append(']');
        }
        return sb.toString();
    }

    @Override
    public int hashCode() {
        int result = 1;
        result = ((result* 31)+((this.createdByUserId == null)? 0 :this.createdByUserId.hashCode()));
        result = ((result* 31)+((this.schemaVersion == null)? 0 :this.schemaVersion.hashCode()));
        result = ((result* 31)+((this.data == null)? 0 :this.data.hashCode()));
        result = ((result* 31)+((this.dataVersion == null)? 0 :this.dataVersion.hashCode()));
        result = ((result* 31)+((this.subWorkflowName == null)? 0 :this.subWorkflowName.hashCode()));
        result = ((result* 31)+((this.ownerId == null)? 0 :this.ownerId.hashCode()));
        result = ((result* 31)+((this.objectType == null)? 0 :this.objectType.hashCode()));
        result = ((result* 31)+((this.currentBaseState == null)? 0 :this.currentBaseState.hashCode()));
        result = ((result* 31)+((this.schemaId == null)? 0 :this.schemaId.hashCode()));
        result = ((result* 31)+((this.lastUpdatedByUserId == null)? 0 :this.lastUpdatedByUserId.hashCode()));
        result = ((result* 31)+((this.contextualOwnerId == null)? 0 :this.contextualOwnerId.hashCode()));
        result = ((result* 31)+((this.subType == null)? 0 :this.subType.hashCode()));
        result = ((result* 31)+((this.id == null)? 0 :this.id.hashCode()));
        result = ((result* 31)+((this.lastUpdatedDateTime == null)? 0 :this.lastUpdatedDateTime.hashCode()));
        result = ((result* 31)+((this.additionalProperties == null)? 0 :this.additionalProperties.hashCode()));
        result = ((result* 31)+((this.currentSubState == null)? 0 :this.currentSubState.hashCode()));
        result = ((result* 31)+((this.creationDateTime == null)? 0 :this.creationDateTime.hashCode()));
        return result;
    }

    @Override
    public boolean equals(Object other) {
        if (other == this) {
            return true;
        }
        if ((other instanceof PRODUCTTRACKCanonicalSomShipmentV2) == false) {
            return false;
        }
        PRODUCTTRACKCanonicalSomShipmentV2 rhs = ((PRODUCTTRACKCanonicalSomShipmentV2) other);
        return ((((((((((((((((((this.createdByUserId == rhs.createdByUserId)||((this.createdByUserId!= null)&&this.createdByUserId.equals(rhs.createdByUserId)))&&((this.schemaVersion == rhs.schemaVersion)||((this.schemaVersion!= null)&&this.schemaVersion.equals(rhs.schemaVersion))))&&((this.data == rhs.data)||((this.data!= null)&&this.data.equals(rhs.data))))&&((this.dataVersion == rhs.dataVersion)||((this.dataVersion!= null)&&this.dataVersion.equals(rhs.dataVersion))))&&((this.subWorkflowName == rhs.subWorkflowName)||((this.subWorkflowName!= null)&&this.subWorkflowName.equals(rhs.subWorkflowName))))&&((this.ownerId == rhs.ownerId)||((this.ownerId!= null)&&this.ownerId.equals(rhs.ownerId))))&&((this.objectType == rhs.objectType)||((this.objectType!= null)&&this.objectType.equals(rhs.objectType))))&&((this.currentBaseState == rhs.currentBaseState)||((this.currentBaseState!= null)&&this.currentBaseState.equals(rhs.currentBaseState))))&&((this.schemaId == rhs.schemaId)||((this.schemaId!= null)&&this.schemaId.equals(rhs.schemaId))))&&((this.lastUpdatedByUserId == rhs.lastUpdatedByUserId)||((this.lastUpdatedByUserId!= null)&&this.lastUpdatedByUserId.equals(rhs.lastUpdatedByUserId))))&&((this.contextualOwnerId == rhs.contextualOwnerId)||((this.contextualOwnerId!= null)&&this.contextualOwnerId.equals(rhs.contextualOwnerId))))&&((this.subType == rhs.subType)||((this.subType!= null)&&this.subType.equals(rhs.subType))))&&((this.id == rhs.id)||((this.id!= null)&&this.id.equals(rhs.id))))&&((this.lastUpdatedDateTime == rhs.lastUpdatedDateTime)||((this.lastUpdatedDateTime!= null)&&this.lastUpdatedDateTime.equals(rhs.lastUpdatedDateTime))))&&((this.additionalProperties == rhs.additionalProperties)||((this.additionalProperties!= null)&&this.additionalProperties.equals(rhs.additionalProperties))))&&((this.currentSubState == rhs.currentSubState)||((this.currentSubState!= null)&&this.currentSubState.equals(rhs.currentSubState))))&&((this.creationDateTime == rhs.creationDateTime)||((this.creationDateTime!= null)&&this.creationDateTime.equals(rhs.creationDateTime))));
    }

}
