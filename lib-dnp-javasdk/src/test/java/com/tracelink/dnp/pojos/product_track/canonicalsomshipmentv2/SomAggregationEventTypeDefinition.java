
package com.tracelink.dnp.pojos.product_track.canonicalsomshipmentv2;

import com.fasterxml.jackson.annotation.JsonAnyGetter;
import com.fasterxml.jackson.annotation.JsonAnySetter;
import com.fasterxml.jackson.annotation.JsonIgnore;
import com.fasterxml.jackson.annotation.JsonInclude;
import com.fasterxml.jackson.annotation.JsonProperty;
import com.fasterxml.jackson.annotation.JsonPropertyDescription;
import com.fasterxml.jackson.annotation.JsonPropertyOrder;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;


/**
 * SOM Aggregation Event Type Definition.
 * SOM Aggregation Event Type Definition.
 * 
 */
@JsonInclude(JsonInclude.Include.NON_NULL)
@JsonPropertyOrder({
    "eventDateTime",
    "eventTimeZoneOffset",
    "isResetContainerAggregation",
    "plantLocationInformation",
    "serialNumberList",
    "parentSerialNumber",
    "lineManagerName",
    "packedStatus",
    "childQuantity",
    "isDisaggregatedFromParent",
    "eventLocationInformation",
    "productionLineIdentifier",
    "packagingLevel"
})
public class SomAggregationEventTypeDefinition {

    /**
     * Event Date Time.
     * Event Date Time.
     * 
     */
    @JsonProperty("eventDateTime")
    @JsonPropertyDescription("Event Date Time")
    private String eventDateTime;
    /**
     * Event Time Zone Offset.
     * Event Time Zone Offset.
     * 
     */
    @JsonProperty("eventTimeZoneOffset")
    @JsonPropertyDescription("Event Time Zone Offset")
    private String eventTimeZoneOffset;
    /**
     * Is Reset Container Aggregation.
     * Is Reset Container Aggregation.
     * 
     */
    @JsonProperty("isResetContainerAggregation")
    @JsonPropertyDescription("Is Reset Container Aggregation")
    private Boolean isResetContainerAggregation;
    /**
     * Compliance Location Identifier Type Definition.
     * Compliance Location Identifier Type Definition.
     * 
     */
    @JsonProperty("plantLocationInformation")
    @JsonPropertyDescription("Compliance Location Identifier Type Definition")
    private ComplianceLocationIdentifierTypeDefinition plantLocationInformation;
    @JsonProperty("serialNumberList")
    private List<NamedSerialNumberListTypeDefinition> serialNumberList = new ArrayList<NamedSerialNumberListTypeDefinition>();
    /**
     * Named Serial Number List Type Definition.
     * Named Serial Number List Type Definition.
     * 
     */
    @JsonProperty("parentSerialNumber")
    @JsonPropertyDescription("Named Serial Number List Type Definition")
    private NamedSerialNumberListTypeDefinition parentSerialNumber;
    /**
     * Line Manager Name.
     * Line Manager Name.
     * 
     */
    @JsonProperty("lineManagerName")
    @JsonPropertyDescription("Line Manager Name")
    private String lineManagerName;
    /**
     * Packed Status.
     * Packed Status.
     * 
     */
    @JsonProperty("packedStatus")
    @JsonPropertyDescription("Packed Status")
    private String packedStatus;
    /**
     * Child Quantity.
     * Child Quantity.
     * 
     */
    @JsonProperty("childQuantity")
    @JsonPropertyDescription("Child Quantity")
    private Integer childQuantity;
    /**
     * Is Disaggregated From Parent.
     * Is Disaggregated From Parent.
     * 
     */
    @JsonProperty("isDisaggregatedFromParent")
    @JsonPropertyDescription("Is Disaggregated From Parent")
    private Boolean isDisaggregatedFromParent;
    /**
     * Compliance Location Identifier Type Definition.
     * Compliance Location Identifier Type Definition.
     * 
     */
    @JsonProperty("eventLocationInformation")
    @JsonPropertyDescription("Compliance Location Identifier Type Definition")
    private ComplianceLocationIdentifierTypeDefinition eventLocationInformation;
    /**
     * Production Line Identifier.
     * Production Line Identifier.
     * 
     */
    @JsonProperty("productionLineIdentifier")
    @JsonPropertyDescription("Production Line Identifier")
    private String productionLineIdentifier;
    /**
     * Packaging Level.
     * Packaging Level.
     * 
     */
    @JsonProperty("packagingLevel")
    @JsonPropertyDescription("Packaging Level")
    private String packagingLevel;
    @JsonIgnore
    private Map<String, Object> additionalProperties = new HashMap<String, Object>();

    /**
     * Event Date Time.
     * Event Date Time.
     * 
     */
    @JsonProperty("eventDateTime")
    public String getEventDateTime() {
        return eventDateTime;
    }

    /**
     * Event Date Time.
     * Event Date Time.
     * 
     */
    @JsonProperty("eventDateTime")
    public void setEventDateTime(String eventDateTime) {
        this.eventDateTime = eventDateTime;
    }

    public SomAggregationEventTypeDefinition withEventDateTime(String eventDateTime) {
        this.eventDateTime = eventDateTime;
        return this;
    }

    /**
     * Event Time Zone Offset.
     * Event Time Zone Offset.
     * 
     */
    @JsonProperty("eventTimeZoneOffset")
    public String getEventTimeZoneOffset() {
        return eventTimeZoneOffset;
    }

    /**
     * Event Time Zone Offset.
     * Event Time Zone Offset.
     * 
     */
    @JsonProperty("eventTimeZoneOffset")
    public void setEventTimeZoneOffset(String eventTimeZoneOffset) {
        this.eventTimeZoneOffset = eventTimeZoneOffset;
    }

    public SomAggregationEventTypeDefinition withEventTimeZoneOffset(String eventTimeZoneOffset) {
        this.eventTimeZoneOffset = eventTimeZoneOffset;
        return this;
    }

    /**
     * Is Reset Container Aggregation.
     * Is Reset Container Aggregation.
     * 
     */
    @JsonProperty("isResetContainerAggregation")
    public Boolean getIsResetContainerAggregation() {
        return isResetContainerAggregation;
    }

    /**
     * Is Reset Container Aggregation.
     * Is Reset Container Aggregation.
     * 
     */
    @JsonProperty("isResetContainerAggregation")
    public void setIsResetContainerAggregation(Boolean isResetContainerAggregation) {
        this.isResetContainerAggregation = isResetContainerAggregation;
    }

    public SomAggregationEventTypeDefinition withIsResetContainerAggregation(Boolean isResetContainerAggregation) {
        this.isResetContainerAggregation = isResetContainerAggregation;
        return this;
    }

    /**
     * Compliance Location Identifier Type Definition.
     * Compliance Location Identifier Type Definition.
     * 
     */
    @JsonProperty("plantLocationInformation")
    public ComplianceLocationIdentifierTypeDefinition getPlantLocationInformation() {
        return plantLocationInformation;
    }

    /**
     * Compliance Location Identifier Type Definition.
     * Compliance Location Identifier Type Definition.
     * 
     */
    @JsonProperty("plantLocationInformation")
    public void setPlantLocationInformation(ComplianceLocationIdentifierTypeDefinition plantLocationInformation) {
        this.plantLocationInformation = plantLocationInformation;
    }

    public SomAggregationEventTypeDefinition withPlantLocationInformation(ComplianceLocationIdentifierTypeDefinition plantLocationInformation) {
        this.plantLocationInformation = plantLocationInformation;
        return this;
    }

    @JsonProperty("serialNumberList")
    public List<NamedSerialNumberListTypeDefinition> getSerialNumberList() {
        return serialNumberList;
    }

    @JsonProperty("serialNumberList")
    public void setSerialNumberList(List<NamedSerialNumberListTypeDefinition> serialNumberList) {
        this.serialNumberList = serialNumberList;
    }

    public SomAggregationEventTypeDefinition withSerialNumberList(List<NamedSerialNumberListTypeDefinition> serialNumberList) {
        this.serialNumberList = serialNumberList;
        return this;
    }

    /**
     * Named Serial Number List Type Definition.
     * Named Serial Number List Type Definition.
     * 
     */
    @JsonProperty("parentSerialNumber")
    public NamedSerialNumberListTypeDefinition getParentSerialNumber() {
        return parentSerialNumber;
    }

    /**
     * Named Serial Number List Type Definition.
     * Named Serial Number List Type Definition.
     * 
     */
    @JsonProperty("parentSerialNumber")
    public void setParentSerialNumber(NamedSerialNumberListTypeDefinition parentSerialNumber) {
        this.parentSerialNumber = parentSerialNumber;
    }

    public SomAggregationEventTypeDefinition withParentSerialNumber(NamedSerialNumberListTypeDefinition parentSerialNumber) {
        this.parentSerialNumber = parentSerialNumber;
        return this;
    }

    /**
     * Line Manager Name.
     * Line Manager Name.
     * 
     */
    @JsonProperty("lineManagerName")
    public String getLineManagerName() {
        return lineManagerName;
    }

    /**
     * Line Manager Name.
     * Line Manager Name.
     * 
     */
    @JsonProperty("lineManagerName")
    public void setLineManagerName(String lineManagerName) {
        this.lineManagerName = lineManagerName;
    }

    public SomAggregationEventTypeDefinition withLineManagerName(String lineManagerName) {
        this.lineManagerName = lineManagerName;
        return this;
    }

    /**
     * Packed Status.
     * Packed Status.
     * 
     */
    @JsonProperty("packedStatus")
    public String getPackedStatus() {
        return packedStatus;
    }

    /**
     * Packed Status.
     * Packed Status.
     * 
     */
    @JsonProperty("packedStatus")
    public void setPackedStatus(String packedStatus) {
        this.packedStatus = packedStatus;
    }

    public SomAggregationEventTypeDefinition withPackedStatus(String packedStatus) {
        this.packedStatus = packedStatus;
        return this;
    }

    /**
     * Child Quantity.
     * Child Quantity.
     * 
     */
    @JsonProperty("childQuantity")
    public Integer getChildQuantity() {
        return childQuantity;
    }

    /**
     * Child Quantity.
     * Child Quantity.
     * 
     */
    @JsonProperty("childQuantity")
    public void setChildQuantity(Integer childQuantity) {
        this.childQuantity = childQuantity;
    }

    public SomAggregationEventTypeDefinition withChildQuantity(Integer childQuantity) {
        this.childQuantity = childQuantity;
        return this;
    }

    /**
     * Is Disaggregated From Parent.
     * Is Disaggregated From Parent.
     * 
     */
    @JsonProperty("isDisaggregatedFromParent")
    public Boolean getIsDisaggregatedFromParent() {
        return isDisaggregatedFromParent;
    }

    /**
     * Is Disaggregated From Parent.
     * Is Disaggregated From Parent.
     * 
     */
    @JsonProperty("isDisaggregatedFromParent")
    public void setIsDisaggregatedFromParent(Boolean isDisaggregatedFromParent) {
        this.isDisaggregatedFromParent = isDisaggregatedFromParent;
    }

    public SomAggregationEventTypeDefinition withIsDisaggregatedFromParent(Boolean isDisaggregatedFromParent) {
        this.isDisaggregatedFromParent = isDisaggregatedFromParent;
        return this;
    }

    /**
     * Compliance Location Identifier Type Definition.
     * Compliance Location Identifier Type Definition.
     * 
     */
    @JsonProperty("eventLocationInformation")
    public ComplianceLocationIdentifierTypeDefinition getEventLocationInformation() {
        return eventLocationInformation;
    }

    /**
     * Compliance Location Identifier Type Definition.
     * Compliance Location Identifier Type Definition.
     * 
     */
    @JsonProperty("eventLocationInformation")
    public void setEventLocationInformation(ComplianceLocationIdentifierTypeDefinition eventLocationInformation) {
        this.eventLocationInformation = eventLocationInformation;
    }

    public SomAggregationEventTypeDefinition withEventLocationInformation(ComplianceLocationIdentifierTypeDefinition eventLocationInformation) {
        this.eventLocationInformation = eventLocationInformation;
        return this;
    }

    /**
     * Production Line Identifier.
     * Production Line Identifier.
     * 
     */
    @JsonProperty("productionLineIdentifier")
    public String getProductionLineIdentifier() {
        return productionLineIdentifier;
    }

    /**
     * Production Line Identifier.
     * Production Line Identifier.
     * 
     */
    @JsonProperty("productionLineIdentifier")
    public void setProductionLineIdentifier(String productionLineIdentifier) {
        this.productionLineIdentifier = productionLineIdentifier;
    }

    public SomAggregationEventTypeDefinition withProductionLineIdentifier(String productionLineIdentifier) {
        this.productionLineIdentifier = productionLineIdentifier;
        return this;
    }

    /**
     * Packaging Level.
     * Packaging Level.
     * 
     */
    @JsonProperty("packagingLevel")
    public String getPackagingLevel() {
        return packagingLevel;
    }

    /**
     * Packaging Level.
     * Packaging Level.
     * 
     */
    @JsonProperty("packagingLevel")
    public void setPackagingLevel(String packagingLevel) {
        this.packagingLevel = packagingLevel;
    }

    public SomAggregationEventTypeDefinition withPackagingLevel(String packagingLevel) {
        this.packagingLevel = packagingLevel;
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

    public SomAggregationEventTypeDefinition withAdditionalProperty(String name, Object value) {
        this.additionalProperties.put(name, value);
        return this;
    }

    @Override
    public String toString() {
        StringBuilder sb = new StringBuilder();
        sb.append(SomAggregationEventTypeDefinition.class.getName()).append('@').append(Integer.toHexString(System.identityHashCode(this))).append('[');
        sb.append("eventDateTime");
        sb.append('=');
        sb.append(((this.eventDateTime == null)?"<null>":this.eventDateTime));
        sb.append(',');
        sb.append("eventTimeZoneOffset");
        sb.append('=');
        sb.append(((this.eventTimeZoneOffset == null)?"<null>":this.eventTimeZoneOffset));
        sb.append(',');
        sb.append("isResetContainerAggregation");
        sb.append('=');
        sb.append(((this.isResetContainerAggregation == null)?"<null>":this.isResetContainerAggregation));
        sb.append(',');
        sb.append("plantLocationInformation");
        sb.append('=');
        sb.append(((this.plantLocationInformation == null)?"<null>":this.plantLocationInformation));
        sb.append(',');
        sb.append("serialNumberList");
        sb.append('=');
        sb.append(((this.serialNumberList == null)?"<null>":this.serialNumberList));
        sb.append(',');
        sb.append("parentSerialNumber");
        sb.append('=');
        sb.append(((this.parentSerialNumber == null)?"<null>":this.parentSerialNumber));
        sb.append(',');
        sb.append("lineManagerName");
        sb.append('=');
        sb.append(((this.lineManagerName == null)?"<null>":this.lineManagerName));
        sb.append(',');
        sb.append("packedStatus");
        sb.append('=');
        sb.append(((this.packedStatus == null)?"<null>":this.packedStatus));
        sb.append(',');
        sb.append("childQuantity");
        sb.append('=');
        sb.append(((this.childQuantity == null)?"<null>":this.childQuantity));
        sb.append(',');
        sb.append("isDisaggregatedFromParent");
        sb.append('=');
        sb.append(((this.isDisaggregatedFromParent == null)?"<null>":this.isDisaggregatedFromParent));
        sb.append(',');
        sb.append("eventLocationInformation");
        sb.append('=');
        sb.append(((this.eventLocationInformation == null)?"<null>":this.eventLocationInformation));
        sb.append(',');
        sb.append("productionLineIdentifier");
        sb.append('=');
        sb.append(((this.productionLineIdentifier == null)?"<null>":this.productionLineIdentifier));
        sb.append(',');
        sb.append("packagingLevel");
        sb.append('=');
        sb.append(((this.packagingLevel == null)?"<null>":this.packagingLevel));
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
        result = ((result* 31)+((this.eventDateTime == null)? 0 :this.eventDateTime.hashCode()));
        result = ((result* 31)+((this.eventTimeZoneOffset == null)? 0 :this.eventTimeZoneOffset.hashCode()));
        result = ((result* 31)+((this.isResetContainerAggregation == null)? 0 :this.isResetContainerAggregation.hashCode()));
        result = ((result* 31)+((this.plantLocationInformation == null)? 0 :this.plantLocationInformation.hashCode()));
        result = ((result* 31)+((this.serialNumberList == null)? 0 :this.serialNumberList.hashCode()));
        result = ((result* 31)+((this.parentSerialNumber == null)? 0 :this.parentSerialNumber.hashCode()));
        result = ((result* 31)+((this.lineManagerName == null)? 0 :this.lineManagerName.hashCode()));
        result = ((result* 31)+((this.packedStatus == null)? 0 :this.packedStatus.hashCode()));
        result = ((result* 31)+((this.childQuantity == null)? 0 :this.childQuantity.hashCode()));
        result = ((result* 31)+((this.isDisaggregatedFromParent == null)? 0 :this.isDisaggregatedFromParent.hashCode()));
        result = ((result* 31)+((this.additionalProperties == null)? 0 :this.additionalProperties.hashCode()));
        result = ((result* 31)+((this.eventLocationInformation == null)? 0 :this.eventLocationInformation.hashCode()));
        result = ((result* 31)+((this.productionLineIdentifier == null)? 0 :this.productionLineIdentifier.hashCode()));
        result = ((result* 31)+((this.packagingLevel == null)? 0 :this.packagingLevel.hashCode()));
        return result;
    }

    @Override
    public boolean equals(Object other) {
        if (other == this) {
            return true;
        }
        if ((other instanceof SomAggregationEventTypeDefinition) == false) {
            return false;
        }
        SomAggregationEventTypeDefinition rhs = ((SomAggregationEventTypeDefinition) other);
        return (((((((((((((((this.eventDateTime == rhs.eventDateTime)||((this.eventDateTime!= null)&&this.eventDateTime.equals(rhs.eventDateTime)))&&((this.eventTimeZoneOffset == rhs.eventTimeZoneOffset)||((this.eventTimeZoneOffset!= null)&&this.eventTimeZoneOffset.equals(rhs.eventTimeZoneOffset))))&&((this.isResetContainerAggregation == rhs.isResetContainerAggregation)||((this.isResetContainerAggregation!= null)&&this.isResetContainerAggregation.equals(rhs.isResetContainerAggregation))))&&((this.plantLocationInformation == rhs.plantLocationInformation)||((this.plantLocationInformation!= null)&&this.plantLocationInformation.equals(rhs.plantLocationInformation))))&&((this.serialNumberList == rhs.serialNumberList)||((this.serialNumberList!= null)&&this.serialNumberList.equals(rhs.serialNumberList))))&&((this.parentSerialNumber == rhs.parentSerialNumber)||((this.parentSerialNumber!= null)&&this.parentSerialNumber.equals(rhs.parentSerialNumber))))&&((this.lineManagerName == rhs.lineManagerName)||((this.lineManagerName!= null)&&this.lineManagerName.equals(rhs.lineManagerName))))&&((this.packedStatus == rhs.packedStatus)||((this.packedStatus!= null)&&this.packedStatus.equals(rhs.packedStatus))))&&((this.childQuantity == rhs.childQuantity)||((this.childQuantity!= null)&&this.childQuantity.equals(rhs.childQuantity))))&&((this.isDisaggregatedFromParent == rhs.isDisaggregatedFromParent)||((this.isDisaggregatedFromParent!= null)&&this.isDisaggregatedFromParent.equals(rhs.isDisaggregatedFromParent))))&&((this.additionalProperties == rhs.additionalProperties)||((this.additionalProperties!= null)&&this.additionalProperties.equals(rhs.additionalProperties))))&&((this.eventLocationInformation == rhs.eventLocationInformation)||((this.eventLocationInformation!= null)&&this.eventLocationInformation.equals(rhs.eventLocationInformation))))&&((this.productionLineIdentifier == rhs.productionLineIdentifier)||((this.productionLineIdentifier!= null)&&this.productionLineIdentifier.equals(rhs.productionLineIdentifier))))&&((this.packagingLevel == rhs.packagingLevel)||((this.packagingLevel!= null)&&this.packagingLevel.equals(rhs.packagingLevel))));
    }

}
