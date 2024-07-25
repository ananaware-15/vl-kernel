
package com.tracelink.dnp.pojos.product_track.canonicalsomshipmentv2;

import com.fasterxml.jackson.annotation.JsonAnyGetter;
import com.fasterxml.jackson.annotation.JsonAnySetter;
import com.fasterxml.jackson.annotation.JsonIgnore;
import com.fasterxml.jackson.annotation.JsonInclude;
import com.fasterxml.jackson.annotation.JsonProperty;
import com.fasterxml.jackson.annotation.JsonPropertyDescription;
import com.fasterxml.jackson.annotation.JsonPropertyOrder;

import java.util.HashMap;
import java.util.Map;


/**
 * SOM Commission Common Attributes Type Definition.
 * SOM Commission Common Attributes Type Definition.
 * 
 */
@JsonInclude(JsonInclude.Include.NON_NULL)
@JsonPropertyOrder({
    "companyPrefix",
    "referenceDocuments",
    "plantLocationInformation",
    "itemDetail",
    "eventLocationInformation",
    "lineManagerName",
    "productionLineIdentifier"
})
public class SomCommissionCommonAttributesTypeDefinition {

    /**
     * Company Prefix.
     * Company Prefix.
     * 
     */
    @JsonProperty("companyPrefix")
    @JsonPropertyDescription("Company Prefix")
    private String companyPrefix;
    /**
     * Reference Document Type Definition.
     * Reference Document Type Definition.
     * 
     */
    @JsonProperty("referenceDocuments")
    @JsonPropertyDescription("Reference Document Type Definition")
    private ReferenceDocumentTypeDefinition referenceDocuments;
    /**
     * Compliance Location Identifier Type Definition.
     * Compliance Location Identifier Type Definition.
     * 
     */
    @JsonProperty("plantLocationInformation")
    @JsonPropertyDescription("Compliance Location Identifier Type Definition")
    private ComplianceLocationIdentifierTypeDefinition plantLocationInformation;
    /**
     * SOM Item Detail Type Definition.
     * SOM Item Detail Type Definition.
     * 
     */
    @JsonProperty("itemDetail")
    @JsonPropertyDescription("SOM Item Detail Type Definition")
    private SomItemDetailTypeDefinition itemDetail;
    /**
     * Compliance Location Identifier Type Definition.
     * Compliance Location Identifier Type Definition.
     * 
     */
    @JsonProperty("eventLocationInformation")
    @JsonPropertyDescription("Compliance Location Identifier Type Definition")
    private ComplianceLocationIdentifierTypeDefinition eventLocationInformation;
    /**
     * Line Manager Name.
     * Line Manager Name.
     * 
     */
    @JsonProperty("lineManagerName")
    @JsonPropertyDescription("Line Manager Name")
    private String lineManagerName;
    /**
     * Production Line Identifier.
     * Production Line Identifier.
     * 
     */
    @JsonProperty("productionLineIdentifier")
    @JsonPropertyDescription("Production Line Identifier")
    private String productionLineIdentifier;
    @JsonIgnore
    private Map<String, Object> additionalProperties = new HashMap<String, Object>();

    /**
     * Company Prefix.
     * Company Prefix.
     * 
     */
    @JsonProperty("companyPrefix")
    public String getCompanyPrefix() {
        return companyPrefix;
    }

    /**
     * Company Prefix.
     * Company Prefix.
     * 
     */
    @JsonProperty("companyPrefix")
    public void setCompanyPrefix(String companyPrefix) {
        this.companyPrefix = companyPrefix;
    }

    public SomCommissionCommonAttributesTypeDefinition withCompanyPrefix(String companyPrefix) {
        this.companyPrefix = companyPrefix;
        return this;
    }

    /**
     * Reference Document Type Definition.
     * Reference Document Type Definition.
     * 
     */
    @JsonProperty("referenceDocuments")
    public ReferenceDocumentTypeDefinition getReferenceDocuments() {
        return referenceDocuments;
    }

    /**
     * Reference Document Type Definition.
     * Reference Document Type Definition.
     * 
     */
    @JsonProperty("referenceDocuments")
    public void setReferenceDocuments(ReferenceDocumentTypeDefinition referenceDocuments) {
        this.referenceDocuments = referenceDocuments;
    }

    public SomCommissionCommonAttributesTypeDefinition withReferenceDocuments(ReferenceDocumentTypeDefinition referenceDocuments) {
        this.referenceDocuments = referenceDocuments;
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

    public SomCommissionCommonAttributesTypeDefinition withPlantLocationInformation(ComplianceLocationIdentifierTypeDefinition plantLocationInformation) {
        this.plantLocationInformation = plantLocationInformation;
        return this;
    }

    /**
     * SOM Item Detail Type Definition.
     * SOM Item Detail Type Definition.
     * 
     */
    @JsonProperty("itemDetail")
    public SomItemDetailTypeDefinition getItemDetail() {
        return itemDetail;
    }

    /**
     * SOM Item Detail Type Definition.
     * SOM Item Detail Type Definition.
     * 
     */
    @JsonProperty("itemDetail")
    public void setItemDetail(SomItemDetailTypeDefinition itemDetail) {
        this.itemDetail = itemDetail;
    }

    public SomCommissionCommonAttributesTypeDefinition withItemDetail(SomItemDetailTypeDefinition itemDetail) {
        this.itemDetail = itemDetail;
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

    public SomCommissionCommonAttributesTypeDefinition withEventLocationInformation(ComplianceLocationIdentifierTypeDefinition eventLocationInformation) {
        this.eventLocationInformation = eventLocationInformation;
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

    public SomCommissionCommonAttributesTypeDefinition withLineManagerName(String lineManagerName) {
        this.lineManagerName = lineManagerName;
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

    public SomCommissionCommonAttributesTypeDefinition withProductionLineIdentifier(String productionLineIdentifier) {
        this.productionLineIdentifier = productionLineIdentifier;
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

    public SomCommissionCommonAttributesTypeDefinition withAdditionalProperty(String name, Object value) {
        this.additionalProperties.put(name, value);
        return this;
    }

    @Override
    public String toString() {
        StringBuilder sb = new StringBuilder();
        sb.append(SomCommissionCommonAttributesTypeDefinition.class.getName()).append('@').append(Integer.toHexString(System.identityHashCode(this))).append('[');
        sb.append("companyPrefix");
        sb.append('=');
        sb.append(((this.companyPrefix == null)?"<null>":this.companyPrefix));
        sb.append(',');
        sb.append("referenceDocuments");
        sb.append('=');
        sb.append(((this.referenceDocuments == null)?"<null>":this.referenceDocuments));
        sb.append(',');
        sb.append("plantLocationInformation");
        sb.append('=');
        sb.append(((this.plantLocationInformation == null)?"<null>":this.plantLocationInformation));
        sb.append(',');
        sb.append("itemDetail");
        sb.append('=');
        sb.append(((this.itemDetail == null)?"<null>":this.itemDetail));
        sb.append(',');
        sb.append("eventLocationInformation");
        sb.append('=');
        sb.append(((this.eventLocationInformation == null)?"<null>":this.eventLocationInformation));
        sb.append(',');
        sb.append("lineManagerName");
        sb.append('=');
        sb.append(((this.lineManagerName == null)?"<null>":this.lineManagerName));
        sb.append(',');
        sb.append("productionLineIdentifier");
        sb.append('=');
        sb.append(((this.productionLineIdentifier == null)?"<null>":this.productionLineIdentifier));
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
        result = ((result* 31)+((this.companyPrefix == null)? 0 :this.companyPrefix.hashCode()));
        result = ((result* 31)+((this.referenceDocuments == null)? 0 :this.referenceDocuments.hashCode()));
        result = ((result* 31)+((this.plantLocationInformation == null)? 0 :this.plantLocationInformation.hashCode()));
        result = ((result* 31)+((this.itemDetail == null)? 0 :this.itemDetail.hashCode()));
        result = ((result* 31)+((this.additionalProperties == null)? 0 :this.additionalProperties.hashCode()));
        result = ((result* 31)+((this.eventLocationInformation == null)? 0 :this.eventLocationInformation.hashCode()));
        result = ((result* 31)+((this.lineManagerName == null)? 0 :this.lineManagerName.hashCode()));
        result = ((result* 31)+((this.productionLineIdentifier == null)? 0 :this.productionLineIdentifier.hashCode()));
        return result;
    }

    @Override
    public boolean equals(Object other) {
        if (other == this) {
            return true;
        }
        if ((other instanceof SomCommissionCommonAttributesTypeDefinition) == false) {
            return false;
        }
        SomCommissionCommonAttributesTypeDefinition rhs = ((SomCommissionCommonAttributesTypeDefinition) other);
        return (((((((((this.companyPrefix == rhs.companyPrefix)||((this.companyPrefix!= null)&&this.companyPrefix.equals(rhs.companyPrefix)))&&((this.referenceDocuments == rhs.referenceDocuments)||((this.referenceDocuments!= null)&&this.referenceDocuments.equals(rhs.referenceDocuments))))&&((this.plantLocationInformation == rhs.plantLocationInformation)||((this.plantLocationInformation!= null)&&this.plantLocationInformation.equals(rhs.plantLocationInformation))))&&((this.itemDetail == rhs.itemDetail)||((this.itemDetail!= null)&&this.itemDetail.equals(rhs.itemDetail))))&&((this.additionalProperties == rhs.additionalProperties)||((this.additionalProperties!= null)&&this.additionalProperties.equals(rhs.additionalProperties))))&&((this.eventLocationInformation == rhs.eventLocationInformation)||((this.eventLocationInformation!= null)&&this.eventLocationInformation.equals(rhs.eventLocationInformation))))&&((this.lineManagerName == rhs.lineManagerName)||((this.lineManagerName!= null)&&this.lineManagerName.equals(rhs.lineManagerName))))&&((this.productionLineIdentifier == rhs.productionLineIdentifier)||((this.productionLineIdentifier!= null)&&this.productionLineIdentifier.equals(rhs.productionLineIdentifier))));
    }

}
