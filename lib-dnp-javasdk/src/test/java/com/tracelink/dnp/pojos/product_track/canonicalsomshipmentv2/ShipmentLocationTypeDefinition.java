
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
 * Shipment Location Type Definition.
 * Shipment Location Type Definition.
 * 
 */
@JsonInclude(JsonInclude.Include.NON_NULL)
@JsonPropertyOrder({
    "contactInformation",
    "businessName",
    "facilityIdentifier",
    "licenseNumber",
    "locationAddress"
})
public class ShipmentLocationTypeDefinition {

    /**
     * regulatoryContactTypeDefinition.
     * regulatoryContactTypeDefinition.
     * 
     */
    @JsonProperty("contactInformation")
    @JsonPropertyDescription("regulatoryContactTypeDefinition")
    private RegulatoryContactTypeDefinition contactInformation;
    /**
     * Business Name.
     * Business Name.
     * 
     */
    @JsonProperty("businessName")
    @JsonPropertyDescription("Business Name")
    private String businessName;
    @JsonProperty("facilityIdentifier")
    private List<ComplianceLocationIdentifierTypeDefinition> facilityIdentifier = new ArrayList<ComplianceLocationIdentifierTypeDefinition>();
    @JsonProperty("licenseNumber")
    private List<LicenseInformationTypeDefinition> licenseNumber = new ArrayList<LicenseInformationTypeDefinition>();
    /**
     * Address Type Definition.
     * Address Type Definition.
     * 
     */
    @JsonProperty("locationAddress")
    @JsonPropertyDescription("Address Type Definition")
    private AddressTypeDefinition locationAddress;
    @JsonIgnore
    private Map<String, Object> additionalProperties = new HashMap<String, Object>();

    /**
     * regulatoryContactTypeDefinition.
     * regulatoryContactTypeDefinition.
     * 
     */
    @JsonProperty("contactInformation")
    public RegulatoryContactTypeDefinition getContactInformation() {
        return contactInformation;
    }

    /**
     * regulatoryContactTypeDefinition.
     * regulatoryContactTypeDefinition.
     * 
     */
    @JsonProperty("contactInformation")
    public void setContactInformation(RegulatoryContactTypeDefinition contactInformation) {
        this.contactInformation = contactInformation;
    }

    public ShipmentLocationTypeDefinition withContactInformation(RegulatoryContactTypeDefinition contactInformation) {
        this.contactInformation = contactInformation;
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

    public ShipmentLocationTypeDefinition withBusinessName(String businessName) {
        this.businessName = businessName;
        return this;
    }

    @JsonProperty("facilityIdentifier")
    public List<ComplianceLocationIdentifierTypeDefinition> getFacilityIdentifier() {
        return facilityIdentifier;
    }

    @JsonProperty("facilityIdentifier")
    public void setFacilityIdentifier(List<ComplianceLocationIdentifierTypeDefinition> facilityIdentifier) {
        this.facilityIdentifier = facilityIdentifier;
    }

    public ShipmentLocationTypeDefinition withFacilityIdentifier(List<ComplianceLocationIdentifierTypeDefinition> facilityIdentifier) {
        this.facilityIdentifier = facilityIdentifier;
        return this;
    }

    @JsonProperty("licenseNumber")
    public List<LicenseInformationTypeDefinition> getLicenseNumber() {
        return licenseNumber;
    }

    @JsonProperty("licenseNumber")
    public void setLicenseNumber(List<LicenseInformationTypeDefinition> licenseNumber) {
        this.licenseNumber = licenseNumber;
    }

    public ShipmentLocationTypeDefinition withLicenseNumber(List<LicenseInformationTypeDefinition> licenseNumber) {
        this.licenseNumber = licenseNumber;
        return this;
    }

    /**
     * Address Type Definition.
     * Address Type Definition.
     * 
     */
    @JsonProperty("locationAddress")
    public AddressTypeDefinition getLocationAddress() {
        return locationAddress;
    }

    /**
     * Address Type Definition.
     * Address Type Definition.
     * 
     */
    @JsonProperty("locationAddress")
    public void setLocationAddress(AddressTypeDefinition locationAddress) {
        this.locationAddress = locationAddress;
    }

    public ShipmentLocationTypeDefinition withLocationAddress(AddressTypeDefinition locationAddress) {
        this.locationAddress = locationAddress;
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

    public ShipmentLocationTypeDefinition withAdditionalProperty(String name, Object value) {
        this.additionalProperties.put(name, value);
        return this;
    }

    @Override
    public String toString() {
        StringBuilder sb = new StringBuilder();
        sb.append(ShipmentLocationTypeDefinition.class.getName()).append('@').append(Integer.toHexString(System.identityHashCode(this))).append('[');
        sb.append("contactInformation");
        sb.append('=');
        sb.append(((this.contactInformation == null)?"<null>":this.contactInformation));
        sb.append(',');
        sb.append("businessName");
        sb.append('=');
        sb.append(((this.businessName == null)?"<null>":this.businessName));
        sb.append(',');
        sb.append("facilityIdentifier");
        sb.append('=');
        sb.append(((this.facilityIdentifier == null)?"<null>":this.facilityIdentifier));
        sb.append(',');
        sb.append("licenseNumber");
        sb.append('=');
        sb.append(((this.licenseNumber == null)?"<null>":this.licenseNumber));
        sb.append(',');
        sb.append("locationAddress");
        sb.append('=');
        sb.append(((this.locationAddress == null)?"<null>":this.locationAddress));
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
        result = ((result* 31)+((this.contactInformation == null)? 0 :this.contactInformation.hashCode()));
        result = ((result* 31)+((this.businessName == null)? 0 :this.businessName.hashCode()));
        result = ((result* 31)+((this.facilityIdentifier == null)? 0 :this.facilityIdentifier.hashCode()));
        result = ((result* 31)+((this.licenseNumber == null)? 0 :this.licenseNumber.hashCode()));
        result = ((result* 31)+((this.locationAddress == null)? 0 :this.locationAddress.hashCode()));
        result = ((result* 31)+((this.additionalProperties == null)? 0 :this.additionalProperties.hashCode()));
        return result;
    }

    @Override
    public boolean equals(Object other) {
        if (other == this) {
            return true;
        }
        if ((other instanceof ShipmentLocationTypeDefinition) == false) {
            return false;
        }
        ShipmentLocationTypeDefinition rhs = ((ShipmentLocationTypeDefinition) other);
        return (((((((this.contactInformation == rhs.contactInformation)||((this.contactInformation!= null)&&this.contactInformation.equals(rhs.contactInformation)))&&((this.businessName == rhs.businessName)||((this.businessName!= null)&&this.businessName.equals(rhs.businessName))))&&((this.facilityIdentifier == rhs.facilityIdentifier)||((this.facilityIdentifier!= null)&&this.facilityIdentifier.equals(rhs.facilityIdentifier))))&&((this.licenseNumber == rhs.licenseNumber)||((this.licenseNumber!= null)&&this.licenseNumber.equals(rhs.licenseNumber))))&&((this.locationAddress == rhs.locationAddress)||((this.locationAddress!= null)&&this.locationAddress.equals(rhs.locationAddress))))&&((this.additionalProperties == rhs.additionalProperties)||((this.additionalProperties!= null)&&this.additionalProperties.equals(rhs.additionalProperties))));
    }

}
