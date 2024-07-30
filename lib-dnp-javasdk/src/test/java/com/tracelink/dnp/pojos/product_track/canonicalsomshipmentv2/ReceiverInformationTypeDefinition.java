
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
 * Receiver Information Type Definition.
 * Receiver Information Type Definition.
 * 
 */
@JsonInclude(JsonInclude.Include.NON_NULL)
@JsonPropertyOrder({
    "toBusinessPartyLookupIdentifier",
    "shipToLocationLookupIdentifier",
    "toBusinessPartyInformation",
    "shipToLocationInformation"
})
public class ReceiverInformationTypeDefinition {

    /**
     * Compliance Location Identifier Type Definition.
     * Compliance Location Identifier Type Definition.
     * 
     */
    @JsonProperty("toBusinessPartyLookupIdentifier")
    @JsonPropertyDescription("Compliance Location Identifier Type Definition")
    private ComplianceLocationIdentifierTypeDefinition toBusinessPartyLookupIdentifier;
    /**
     * Compliance Location Identifier Type Definition.
     * Compliance Location Identifier Type Definition.
     * 
     */
    @JsonProperty("shipToLocationLookupIdentifier")
    @JsonPropertyDescription("Compliance Location Identifier Type Definition")
    private ComplianceLocationIdentifierTypeDefinition shipToLocationLookupIdentifier;
    /**
     * Business Information Type Definition.
     * Business Information Type Definition.
     * 
     */
    @JsonProperty("toBusinessPartyInformation")
    @JsonPropertyDescription("Business Information Type Definition")
    private BusinessInformationTypeDefinition toBusinessPartyInformation;
    /**
     * Shipment Location Type Definition.
     * Shipment Location Type Definition.
     * 
     */
    @JsonProperty("shipToLocationInformation")
    @JsonPropertyDescription("Shipment Location Type Definition")
    private ShipmentLocationTypeDefinition shipToLocationInformation;
    @JsonIgnore
    private Map<String, Object> additionalProperties = new HashMap<String, Object>();

    /**
     * Compliance Location Identifier Type Definition.
     * Compliance Location Identifier Type Definition.
     * 
     */
    @JsonProperty("toBusinessPartyLookupIdentifier")
    public ComplianceLocationIdentifierTypeDefinition getToBusinessPartyLookupIdentifier() {
        return toBusinessPartyLookupIdentifier;
    }

    /**
     * Compliance Location Identifier Type Definition.
     * Compliance Location Identifier Type Definition.
     * 
     */
    @JsonProperty("toBusinessPartyLookupIdentifier")
    public void setToBusinessPartyLookupIdentifier(ComplianceLocationIdentifierTypeDefinition toBusinessPartyLookupIdentifier) {
        this.toBusinessPartyLookupIdentifier = toBusinessPartyLookupIdentifier;
    }

    public ReceiverInformationTypeDefinition withToBusinessPartyLookupIdentifier(ComplianceLocationIdentifierTypeDefinition toBusinessPartyLookupIdentifier) {
        this.toBusinessPartyLookupIdentifier = toBusinessPartyLookupIdentifier;
        return this;
    }

    /**
     * Compliance Location Identifier Type Definition.
     * Compliance Location Identifier Type Definition.
     * 
     */
    @JsonProperty("shipToLocationLookupIdentifier")
    public ComplianceLocationIdentifierTypeDefinition getShipToLocationLookupIdentifier() {
        return shipToLocationLookupIdentifier;
    }

    /**
     * Compliance Location Identifier Type Definition.
     * Compliance Location Identifier Type Definition.
     * 
     */
    @JsonProperty("shipToLocationLookupIdentifier")
    public void setShipToLocationLookupIdentifier(ComplianceLocationIdentifierTypeDefinition shipToLocationLookupIdentifier) {
        this.shipToLocationLookupIdentifier = shipToLocationLookupIdentifier;
    }

    public ReceiverInformationTypeDefinition withShipToLocationLookupIdentifier(ComplianceLocationIdentifierTypeDefinition shipToLocationLookupIdentifier) {
        this.shipToLocationLookupIdentifier = shipToLocationLookupIdentifier;
        return this;
    }

    /**
     * Business Information Type Definition.
     * Business Information Type Definition.
     * 
     */
    @JsonProperty("toBusinessPartyInformation")
    public BusinessInformationTypeDefinition getToBusinessPartyInformation() {
        return toBusinessPartyInformation;
    }

    /**
     * Business Information Type Definition.
     * Business Information Type Definition.
     * 
     */
    @JsonProperty("toBusinessPartyInformation")
    public void setToBusinessPartyInformation(BusinessInformationTypeDefinition toBusinessPartyInformation) {
        this.toBusinessPartyInformation = toBusinessPartyInformation;
    }

    public ReceiverInformationTypeDefinition withToBusinessPartyInformation(BusinessInformationTypeDefinition toBusinessPartyInformation) {
        this.toBusinessPartyInformation = toBusinessPartyInformation;
        return this;
    }

    /**
     * Shipment Location Type Definition.
     * Shipment Location Type Definition.
     * 
     */
    @JsonProperty("shipToLocationInformation")
    public ShipmentLocationTypeDefinition getShipToLocationInformation() {
        return shipToLocationInformation;
    }

    /**
     * Shipment Location Type Definition.
     * Shipment Location Type Definition.
     * 
     */
    @JsonProperty("shipToLocationInformation")
    public void setShipToLocationInformation(ShipmentLocationTypeDefinition shipToLocationInformation) {
        this.shipToLocationInformation = shipToLocationInformation;
    }

    public ReceiverInformationTypeDefinition withShipToLocationInformation(ShipmentLocationTypeDefinition shipToLocationInformation) {
        this.shipToLocationInformation = shipToLocationInformation;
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

    public ReceiverInformationTypeDefinition withAdditionalProperty(String name, Object value) {
        this.additionalProperties.put(name, value);
        return this;
    }

    @Override
    public String toString() {
        StringBuilder sb = new StringBuilder();
        sb.append(ReceiverInformationTypeDefinition.class.getName()).append('@').append(Integer.toHexString(System.identityHashCode(this))).append('[');
        sb.append("toBusinessPartyLookupIdentifier");
        sb.append('=');
        sb.append(((this.toBusinessPartyLookupIdentifier == null)?"<null>":this.toBusinessPartyLookupIdentifier));
        sb.append(',');
        sb.append("shipToLocationLookupIdentifier");
        sb.append('=');
        sb.append(((this.shipToLocationLookupIdentifier == null)?"<null>":this.shipToLocationLookupIdentifier));
        sb.append(',');
        sb.append("toBusinessPartyInformation");
        sb.append('=');
        sb.append(((this.toBusinessPartyInformation == null)?"<null>":this.toBusinessPartyInformation));
        sb.append(',');
        sb.append("shipToLocationInformation");
        sb.append('=');
        sb.append(((this.shipToLocationInformation == null)?"<null>":this.shipToLocationInformation));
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
        result = ((result* 31)+((this.toBusinessPartyInformation == null)? 0 :this.toBusinessPartyInformation.hashCode()));
        result = ((result* 31)+((this.toBusinessPartyLookupIdentifier == null)? 0 :this.toBusinessPartyLookupIdentifier.hashCode()));
        result = ((result* 31)+((this.shipToLocationLookupIdentifier == null)? 0 :this.shipToLocationLookupIdentifier.hashCode()));
        result = ((result* 31)+((this.additionalProperties == null)? 0 :this.additionalProperties.hashCode()));
        result = ((result* 31)+((this.shipToLocationInformation == null)? 0 :this.shipToLocationInformation.hashCode()));
        return result;
    }

    @Override
    public boolean equals(Object other) {
        if (other == this) {
            return true;
        }
        if ((other instanceof ReceiverInformationTypeDefinition) == false) {
            return false;
        }
        ReceiverInformationTypeDefinition rhs = ((ReceiverInformationTypeDefinition) other);
        return ((((((this.toBusinessPartyInformation == rhs.toBusinessPartyInformation)||((this.toBusinessPartyInformation!= null)&&this.toBusinessPartyInformation.equals(rhs.toBusinessPartyInformation)))&&((this.toBusinessPartyLookupIdentifier == rhs.toBusinessPartyLookupIdentifier)||((this.toBusinessPartyLookupIdentifier!= null)&&this.toBusinessPartyLookupIdentifier.equals(rhs.toBusinessPartyLookupIdentifier))))&&((this.shipToLocationLookupIdentifier == rhs.shipToLocationLookupIdentifier)||((this.shipToLocationLookupIdentifier!= null)&&this.shipToLocationLookupIdentifier.equals(rhs.shipToLocationLookupIdentifier))))&&((this.additionalProperties == rhs.additionalProperties)||((this.additionalProperties!= null)&&this.additionalProperties.equals(rhs.additionalProperties))))&&((this.shipToLocationInformation == rhs.shipToLocationInformation)||((this.shipToLocationInformation!= null)&&this.shipToLocationInformation.equals(rhs.shipToLocationInformation))));
    }

}
