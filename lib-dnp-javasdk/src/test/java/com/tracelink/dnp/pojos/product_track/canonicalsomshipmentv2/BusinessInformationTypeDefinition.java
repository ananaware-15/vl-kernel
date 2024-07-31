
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
 * Business Information Type Definition.
 * Business Information Type Definition.
 * 
 */
@JsonInclude(JsonInclude.Include.NON_NULL)
@JsonPropertyOrder({
    "businessTransactionRole",
    "businessInformation",
    "businessName",
    "businessIdentifier",
    "businessClassification"
})
public class BusinessInformationTypeDefinition {

    /**
     * Business Transaction Role.
     * Business Transaction Role.
     * 
     */
    @JsonProperty("businessTransactionRole")
    @JsonPropertyDescription("Business Transaction Role")
    private String businessTransactionRole;
    /**
     * Address Type Definition.
     * Address Type Definition.
     * 
     */
    @JsonProperty("businessInformation")
    @JsonPropertyDescription("Address Type Definition")
    private AddressTypeDefinition businessInformation;
    /**
     * Business Name.
     * Business Name.
     * 
     */
    @JsonProperty("businessName")
    @JsonPropertyDescription("Business Name")
    private String businessName;
    @JsonProperty("businessIdentifier")
    private List<ComplianceLocationIdentifierTypeDefinition> businessIdentifier = new ArrayList<ComplianceLocationIdentifierTypeDefinition>();
    /**
     * Business Classification.
     * Business Classification.
     * 
     */
    @JsonProperty("businessClassification")
    @JsonPropertyDescription("Business Classification")
    private String businessClassification;
    @JsonIgnore
    private Map<String, Object> additionalProperties = new HashMap<String, Object>();

    /**
     * Business Transaction Role.
     * Business Transaction Role.
     * 
     */
    @JsonProperty("businessTransactionRole")
    public String getBusinessTransactionRole() {
        return businessTransactionRole;
    }

    /**
     * Business Transaction Role.
     * Business Transaction Role.
     * 
     */
    @JsonProperty("businessTransactionRole")
    public void setBusinessTransactionRole(String businessTransactionRole) {
        this.businessTransactionRole = businessTransactionRole;
    }

    public BusinessInformationTypeDefinition withBusinessTransactionRole(String businessTransactionRole) {
        this.businessTransactionRole = businessTransactionRole;
        return this;
    }

    /**
     * Address Type Definition.
     * Address Type Definition.
     * 
     */
    @JsonProperty("businessInformation")
    public AddressTypeDefinition getBusinessInformation() {
        return businessInformation;
    }

    /**
     * Address Type Definition.
     * Address Type Definition.
     * 
     */
    @JsonProperty("businessInformation")
    public void setBusinessInformation(AddressTypeDefinition businessInformation) {
        this.businessInformation = businessInformation;
    }

    public BusinessInformationTypeDefinition withBusinessInformation(AddressTypeDefinition businessInformation) {
        this.businessInformation = businessInformation;
        return this;
    }

    /**
     * Business Name.
     * Business Name.
     * 
     */
    @JsonProperty("businessName")
    public String getBusinessName() {
        return businessName;
    }

    /**
     * Business Name.
     * Business Name.
     * 
     */
    @JsonProperty("businessName")
    public void setBusinessName(String businessName) {
        this.businessName = businessName;
    }

    public BusinessInformationTypeDefinition withBusinessName(String businessName) {
        this.businessName = businessName;
        return this;
    }

    @JsonProperty("businessIdentifier")
    public List<ComplianceLocationIdentifierTypeDefinition> getBusinessIdentifier() {
        return businessIdentifier;
    }

    @JsonProperty("businessIdentifier")
    public void setBusinessIdentifier(List<ComplianceLocationIdentifierTypeDefinition> businessIdentifier) {
        this.businessIdentifier = businessIdentifier;
    }

    public BusinessInformationTypeDefinition withBusinessIdentifier(List<ComplianceLocationIdentifierTypeDefinition> businessIdentifier) {
        this.businessIdentifier = businessIdentifier;
        return this;
    }

    /**
     * Business Classification.
     * Business Classification.
     * 
     */
    @JsonProperty("businessClassification")
    public String getBusinessClassification() {
        return businessClassification;
    }

    /**
     * Business Classification.
     * Business Classification.
     * 
     */
    @JsonProperty("businessClassification")
    public void setBusinessClassification(String businessClassification) {
        this.businessClassification = businessClassification;
    }

    public BusinessInformationTypeDefinition withBusinessClassification(String businessClassification) {
        this.businessClassification = businessClassification;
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

    public BusinessInformationTypeDefinition withAdditionalProperty(String name, Object value) {
        this.additionalProperties.put(name, value);
        return this;
    }

    @Override
    public String toString() {
        StringBuilder sb = new StringBuilder();
        sb.append(BusinessInformationTypeDefinition.class.getName()).append('@').append(Integer.toHexString(System.identityHashCode(this))).append('[');
        sb.append("businessTransactionRole");
        sb.append('=');
        sb.append(((this.businessTransactionRole == null)?"<null>":this.businessTransactionRole));
        sb.append(',');
        sb.append("businessInformation");
        sb.append('=');
        sb.append(((this.businessInformation == null)?"<null>":this.businessInformation));
        sb.append(',');
        sb.append("businessName");
        sb.append('=');
        sb.append(((this.businessName == null)?"<null>":this.businessName));
        sb.append(',');
        sb.append("businessIdentifier");
        sb.append('=');
        sb.append(((this.businessIdentifier == null)?"<null>":this.businessIdentifier));
        sb.append(',');
        sb.append("businessClassification");
        sb.append('=');
        sb.append(((this.businessClassification == null)?"<null>":this.businessClassification));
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
        result = ((result* 31)+((this.businessTransactionRole == null)? 0 :this.businessTransactionRole.hashCode()));
        result = ((result* 31)+((this.businessInformation == null)? 0 :this.businessInformation.hashCode()));
        result = ((result* 31)+((this.businessName == null)? 0 :this.businessName.hashCode()));
        result = ((result* 31)+((this.businessIdentifier == null)? 0 :this.businessIdentifier.hashCode()));
        result = ((result* 31)+((this.additionalProperties == null)? 0 :this.additionalProperties.hashCode()));
        result = ((result* 31)+((this.businessClassification == null)? 0 :this.businessClassification.hashCode()));
        return result;
    }

    @Override
    public boolean equals(Object other) {
        if (other == this) {
            return true;
        }
        if ((other instanceof BusinessInformationTypeDefinition) == false) {
            return false;
        }
        BusinessInformationTypeDefinition rhs = ((BusinessInformationTypeDefinition) other);
        return (((((((this.businessTransactionRole == rhs.businessTransactionRole)||((this.businessTransactionRole!= null)&&this.businessTransactionRole.equals(rhs.businessTransactionRole)))&&((this.businessInformation == rhs.businessInformation)||((this.businessInformation!= null)&&this.businessInformation.equals(rhs.businessInformation))))&&((this.businessName == rhs.businessName)||((this.businessName!= null)&&this.businessName.equals(rhs.businessName))))&&((this.businessIdentifier == rhs.businessIdentifier)||((this.businessIdentifier!= null)&&this.businessIdentifier.equals(rhs.businessIdentifier))))&&((this.additionalProperties == rhs.additionalProperties)||((this.additionalProperties!= null)&&this.additionalProperties.equals(rhs.additionalProperties))))&&((this.businessClassification == rhs.businessClassification)||((this.businessClassification!= null)&&this.businessClassification.equals(rhs.businessClassification))));
    }

}
