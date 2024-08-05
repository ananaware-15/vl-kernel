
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
 * Carrier Information Type Definition.
 * Carrier Information Type Definition.
 * 
 */
@JsonInclude(JsonInclude.Include.NON_NULL)
@JsonPropertyOrder({
    "carrierBusinessPartyLookupIdentifier",
    "carrierBusinessPartyInformation"
})
public class CarrierInformationTypeDefinition {

    /**
     * Compliance Location Identifier Type Definition.
     * Compliance Location Identifier Type Definition.
     * 
     */
    @JsonProperty("carrierBusinessPartyLookupIdentifier")
    @JsonPropertyDescription("Compliance Location Identifier Type Definition")
    private ComplianceLocationIdentifierTypeDefinition carrierBusinessPartyLookupIdentifier;
    /**
     * Business Information Type Definition.
     * Business Information Type Definition.
     * 
     */
    @JsonProperty("carrierBusinessPartyInformation")
    @JsonPropertyDescription("Business Information Type Definition")
    private BusinessInformationTypeDefinition carrierBusinessPartyInformation;
    @JsonIgnore
    private Map<String, Object> additionalProperties = new HashMap<String, Object>();

    /**
     * Compliance Location Identifier Type Definition.
     * Compliance Location Identifier Type Definition.
     * 
     */
    @JsonProperty("carrierBusinessPartyLookupIdentifier")
    public ComplianceLocationIdentifierTypeDefinition getCarrierBusinessPartyLookupIdentifier() {
        return carrierBusinessPartyLookupIdentifier;
    }

    /**
     * Compliance Location Identifier Type Definition.
     * Compliance Location Identifier Type Definition.
     * 
     */
    @JsonProperty("carrierBusinessPartyLookupIdentifier")
    public void setCarrierBusinessPartyLookupIdentifier(ComplianceLocationIdentifierTypeDefinition carrierBusinessPartyLookupIdentifier) {
        this.carrierBusinessPartyLookupIdentifier = carrierBusinessPartyLookupIdentifier;
    }

    public CarrierInformationTypeDefinition withCarrierBusinessPartyLookupIdentifier(ComplianceLocationIdentifierTypeDefinition carrierBusinessPartyLookupIdentifier) {
        this.carrierBusinessPartyLookupIdentifier = carrierBusinessPartyLookupIdentifier;
        return this;
    }

    /**
     * Business Information Type Definition.
     * Business Information Type Definition.
     * 
     */
    @JsonProperty("carrierBusinessPartyInformation")
    public BusinessInformationTypeDefinition getCarrierBusinessPartyInformation() {
        return carrierBusinessPartyInformation;
    }

    /**
     * Business Information Type Definition.
     * Business Information Type Definition.
     * 
     */
    @JsonProperty("carrierBusinessPartyInformation")
    public void setCarrierBusinessPartyInformation(BusinessInformationTypeDefinition carrierBusinessPartyInformation) {
        this.carrierBusinessPartyInformation = carrierBusinessPartyInformation;
    }

    public CarrierInformationTypeDefinition withCarrierBusinessPartyInformation(BusinessInformationTypeDefinition carrierBusinessPartyInformation) {
        this.carrierBusinessPartyInformation = carrierBusinessPartyInformation;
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

    public CarrierInformationTypeDefinition withAdditionalProperty(String name, Object value) {
        this.additionalProperties.put(name, value);
        return this;
    }

    @Override
    public String toString() {
        StringBuilder sb = new StringBuilder();
        sb.append(CarrierInformationTypeDefinition.class.getName()).append('@').append(Integer.toHexString(System.identityHashCode(this))).append('[');
        sb.append("carrierBusinessPartyLookupIdentifier");
        sb.append('=');
        sb.append(((this.carrierBusinessPartyLookupIdentifier == null)?"<null>":this.carrierBusinessPartyLookupIdentifier));
        sb.append(',');
        sb.append("carrierBusinessPartyInformation");
        sb.append('=');
        sb.append(((this.carrierBusinessPartyInformation == null)?"<null>":this.carrierBusinessPartyInformation));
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
        result = ((result* 31)+((this.carrierBusinessPartyLookupIdentifier == null)? 0 :this.carrierBusinessPartyLookupIdentifier.hashCode()));
        result = ((result* 31)+((this.additionalProperties == null)? 0 :this.additionalProperties.hashCode()));
        result = ((result* 31)+((this.carrierBusinessPartyInformation == null)? 0 :this.carrierBusinessPartyInformation.hashCode()));
        return result;
    }

    @Override
    public boolean equals(Object other) {
        if (other == this) {
            return true;
        }
        if ((other instanceof CarrierInformationTypeDefinition) == false) {
            return false;
        }
        CarrierInformationTypeDefinition rhs = ((CarrierInformationTypeDefinition) other);
        return ((((this.carrierBusinessPartyLookupIdentifier == rhs.carrierBusinessPartyLookupIdentifier)||((this.carrierBusinessPartyLookupIdentifier!= null)&&this.carrierBusinessPartyLookupIdentifier.equals(rhs.carrierBusinessPartyLookupIdentifier)))&&((this.additionalProperties == rhs.additionalProperties)||((this.additionalProperties!= null)&&this.additionalProperties.equals(rhs.additionalProperties))))&&((this.carrierBusinessPartyInformation == rhs.carrierBusinessPartyInformation)||((this.carrierBusinessPartyInformation!= null)&&this.carrierBusinessPartyInformation.equals(rhs.carrierBusinessPartyInformation))));
    }

}
