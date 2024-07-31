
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
 * Sender Information Type Definition.
 * Sender Information Type Definition.
 * 
 */
@JsonInclude(JsonInclude.Include.NON_NULL)
@JsonPropertyOrder({
    "fromBusinessPartyLookupIdentifier",
    "fromBusinessPartyInformation",
    "shipFromLocationLookupIdentifier",
    "shipFromLocationInformation"
})
public class SenderInformationTypeDefinition {

    /**
     * Compliance Location Identifier Type Definition.
     * Compliance Location Identifier Type Definition.
     * 
     */
    @JsonProperty("fromBusinessPartyLookupIdentifier")
    @JsonPropertyDescription("Compliance Location Identifier Type Definition")
    private ComplianceLocationIdentifierTypeDefinition fromBusinessPartyLookupIdentifier;
    /**
     * Business Information Type Definition.
     * Business Information Type Definition.
     * 
     */
    @JsonProperty("fromBusinessPartyInformation")
    @JsonPropertyDescription("Business Information Type Definition")
    private BusinessInformationTypeDefinition fromBusinessPartyInformation;
    /**
     * Compliance Location Identifier Type Definition.
     * Compliance Location Identifier Type Definition.
     * 
     */
    @JsonProperty("shipFromLocationLookupIdentifier")
    @JsonPropertyDescription("Compliance Location Identifier Type Definition")
    private ComplianceLocationIdentifierTypeDefinition shipFromLocationLookupIdentifier;
    /**
     * Shipment Location Type Definition.
     * Shipment Location Type Definition.
     * 
     */
    @JsonProperty("shipFromLocationInformation")
    @JsonPropertyDescription("Shipment Location Type Definition")
    private ShipmentLocationTypeDefinition shipFromLocationInformation;
    @JsonIgnore
    private Map<String, Object> additionalProperties = new HashMap<String, Object>();

    /**
     * Compliance Location Identifier Type Definition.
     * Compliance Location Identifier Type Definition.
     * 
     */
    @JsonProperty("fromBusinessPartyLookupIdentifier")
    public ComplianceLocationIdentifierTypeDefinition getFromBusinessPartyLookupIdentifier() {
        return fromBusinessPartyLookupIdentifier;
    }

    /**
     * Compliance Location Identifier Type Definition.
     * Compliance Location Identifier Type Definition.
     * 
     */
    @JsonProperty("fromBusinessPartyLookupIdentifier")
    public void setFromBusinessPartyLookupIdentifier(ComplianceLocationIdentifierTypeDefinition fromBusinessPartyLookupIdentifier) {
        this.fromBusinessPartyLookupIdentifier = fromBusinessPartyLookupIdentifier;
    }

    public SenderInformationTypeDefinition withFromBusinessPartyLookupIdentifier(ComplianceLocationIdentifierTypeDefinition fromBusinessPartyLookupIdentifier) {
        this.fromBusinessPartyLookupIdentifier = fromBusinessPartyLookupIdentifier;
        return this;
    }

    /**
     * Business Information Type Definition.
     * Business Information Type Definition.
     * 
     */
    @JsonProperty("fromBusinessPartyInformation")
    public BusinessInformationTypeDefinition getFromBusinessPartyInformation() {
        return fromBusinessPartyInformation;
    }

    /**
     * Business Information Type Definition.
     * Business Information Type Definition.
     * 
     */
    @JsonProperty("fromBusinessPartyInformation")
    public void setFromBusinessPartyInformation(BusinessInformationTypeDefinition fromBusinessPartyInformation) {
        this.fromBusinessPartyInformation = fromBusinessPartyInformation;
    }

    public SenderInformationTypeDefinition withFromBusinessPartyInformation(BusinessInformationTypeDefinition fromBusinessPartyInformation) {
        this.fromBusinessPartyInformation = fromBusinessPartyInformation;
        return this;
    }

    /**
     * Compliance Location Identifier Type Definition.
     * Compliance Location Identifier Type Definition.
     * 
     */
    @JsonProperty("shipFromLocationLookupIdentifier")
    public ComplianceLocationIdentifierTypeDefinition getShipFromLocationLookupIdentifier() {
        return shipFromLocationLookupIdentifier;
    }

    /**
     * Compliance Location Identifier Type Definition.
     * Compliance Location Identifier Type Definition.
     * 
     */
    @JsonProperty("shipFromLocationLookupIdentifier")
    public void setShipFromLocationLookupIdentifier(ComplianceLocationIdentifierTypeDefinition shipFromLocationLookupIdentifier) {
        this.shipFromLocationLookupIdentifier = shipFromLocationLookupIdentifier;
    }

    public SenderInformationTypeDefinition withShipFromLocationLookupIdentifier(ComplianceLocationIdentifierTypeDefinition shipFromLocationLookupIdentifier) {
        this.shipFromLocationLookupIdentifier = shipFromLocationLookupIdentifier;
        return this;
    }

    /**
     * Shipment Location Type Definition.
     * Shipment Location Type Definition.
     * 
     */
    @JsonProperty("shipFromLocationInformation")
    public ShipmentLocationTypeDefinition getShipFromLocationInformation() {
        return shipFromLocationInformation;
    }

    /**
     * Shipment Location Type Definition.
     * Shipment Location Type Definition.
     * 
     */
    @JsonProperty("shipFromLocationInformation")
    public void setShipFromLocationInformation(ShipmentLocationTypeDefinition shipFromLocationInformation) {
        this.shipFromLocationInformation = shipFromLocationInformation;
    }

    public SenderInformationTypeDefinition withShipFromLocationInformation(ShipmentLocationTypeDefinition shipFromLocationInformation) {
        this.shipFromLocationInformation = shipFromLocationInformation;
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

    public SenderInformationTypeDefinition withAdditionalProperty(String name, Object value) {
        this.additionalProperties.put(name, value);
        return this;
    }

    @Override
    public String toString() {
        StringBuilder sb = new StringBuilder();
        sb.append(SenderInformationTypeDefinition.class.getName()).append('@').append(Integer.toHexString(System.identityHashCode(this))).append('[');
        sb.append("fromBusinessPartyLookupIdentifier");
        sb.append('=');
        sb.append(((this.fromBusinessPartyLookupIdentifier == null)?"<null>":this.fromBusinessPartyLookupIdentifier));
        sb.append(',');
        sb.append("fromBusinessPartyInformation");
        sb.append('=');
        sb.append(((this.fromBusinessPartyInformation == null)?"<null>":this.fromBusinessPartyInformation));
        sb.append(',');
        sb.append("shipFromLocationLookupIdentifier");
        sb.append('=');
        sb.append(((this.shipFromLocationLookupIdentifier == null)?"<null>":this.shipFromLocationLookupIdentifier));
        sb.append(',');
        sb.append("shipFromLocationInformation");
        sb.append('=');
        sb.append(((this.shipFromLocationInformation == null)?"<null>":this.shipFromLocationInformation));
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
        result = ((result* 31)+((this.additionalProperties == null)? 0 :this.additionalProperties.hashCode()));
        result = ((result* 31)+((this.fromBusinessPartyInformation == null)? 0 :this.fromBusinessPartyInformation.hashCode()));
        result = ((result* 31)+((this.shipFromLocationLookupIdentifier == null)? 0 :this.shipFromLocationLookupIdentifier.hashCode()));
        result = ((result* 31)+((this.fromBusinessPartyLookupIdentifier == null)? 0 :this.fromBusinessPartyLookupIdentifier.hashCode()));
        result = ((result* 31)+((this.shipFromLocationInformation == null)? 0 :this.shipFromLocationInformation.hashCode()));
        return result;
    }

    @Override
    public boolean equals(Object other) {
        if (other == this) {
            return true;
        }
        if ((other instanceof SenderInformationTypeDefinition) == false) {
            return false;
        }
        SenderInformationTypeDefinition rhs = ((SenderInformationTypeDefinition) other);
        return ((((((this.additionalProperties == rhs.additionalProperties)||((this.additionalProperties!= null)&&this.additionalProperties.equals(rhs.additionalProperties)))&&((this.fromBusinessPartyInformation == rhs.fromBusinessPartyInformation)||((this.fromBusinessPartyInformation!= null)&&this.fromBusinessPartyInformation.equals(rhs.fromBusinessPartyInformation))))&&((this.shipFromLocationLookupIdentifier == rhs.shipFromLocationLookupIdentifier)||((this.shipFromLocationLookupIdentifier!= null)&&this.shipFromLocationLookupIdentifier.equals(rhs.shipFromLocationLookupIdentifier))))&&((this.fromBusinessPartyLookupIdentifier == rhs.fromBusinessPartyLookupIdentifier)||((this.fromBusinessPartyLookupIdentifier!= null)&&this.fromBusinessPartyLookupIdentifier.equals(rhs.fromBusinessPartyLookupIdentifier))))&&((this.shipFromLocationInformation == rhs.shipFromLocationInformation)||((this.shipFromLocationInformation!= null)&&this.shipFromLocationInformation.equals(rhs.shipFromLocationInformation))));
    }

}
