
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
 * EDIFACT Group Header Type Definition.
 * EDIFACT Group Header Type Definition.
 * 
 */
@JsonInclude(JsonInclude.Include.NON_NULL)
@JsonPropertyOrder({
    "controllingAgency",
    "ediMessageVersionCode",
    "groupReceiverNumber",
    "groupSenderNumber",
    "groupTime",
    "messageReleaseNumber",
    "groupDate",
    "edifactFileSenderType",
    "groupControlNumber",
    "edifactFileReceiverType"
})
public class EdifactGroupHeaderTypeDefinition {

    /**
     * Controlling Agency.
     * Controlling Agency.
     * 
     */
    @JsonProperty("controllingAgency")
    @JsonPropertyDescription("Controlling Agency")
    private EdifactMessageHeaderTypeDefinition.ControllingAgency controllingAgency;
    /**
     * EDI Message Version Code.
     * EDI Message Version Code.
     * 
     */
    @JsonProperty("ediMessageVersionCode")
    @JsonPropertyDescription("EDI Message Version Code")
    private String ediMessageVersionCode;
    /**
     * Group Receiver Number.
     * Group Receiver Number.
     * 
     */
    @JsonProperty("groupReceiverNumber")
    @JsonPropertyDescription("Group Receiver Number")
    private String groupReceiverNumber;
    /**
     * Group Sender Number.
     * Group Sender Number.
     * 
     */
    @JsonProperty("groupSenderNumber")
    @JsonPropertyDescription("Group Sender Number")
    private String groupSenderNumber;
    /**
     * Group Time.
     * Group Time.
     * 
     */
    @JsonProperty("groupTime")
    @JsonPropertyDescription("Group Time")
    private String groupTime;
    /**
     * Message Release Number.
     * Message Release Number.
     * 
     */
    @JsonProperty("messageReleaseNumber")
    @JsonPropertyDescription("Message Release Number")
    private String messageReleaseNumber;
    /**
     * Group Date.
     * Group Date.
     * 
     */
    @JsonProperty("groupDate")
    @JsonPropertyDescription("Group Date")
    private String groupDate;
    /**
     * EDIFACT Envelope Party Type Definition.
     * EDIFACT Envelope Party Type Definition.
     * 
     */
    @JsonProperty("edifactFileSenderType")
    @JsonPropertyDescription("EDIFACT Envelope Party Type Definition")
    private EdifactEnvelopePartyTypeDefinition edifactFileSenderType;
    /**
     * Group Control Number.
     * Group Control Number.
     * 
     */
    @JsonProperty("groupControlNumber")
    @JsonPropertyDescription("Group Control Number")
    private String groupControlNumber;
    /**
     * EDIFACT Envelope Party Type Definition.
     * EDIFACT Envelope Party Type Definition.
     * 
     */
    @JsonProperty("edifactFileReceiverType")
    @JsonPropertyDescription("EDIFACT Envelope Party Type Definition")
    private EdifactEnvelopePartyTypeDefinition edifactFileReceiverType;
    @JsonIgnore
    private Map<String, Object> additionalProperties = new HashMap<String, Object>();

    /**
     * Controlling Agency.
     * Controlling Agency.
     * 
     */
    @JsonProperty("controllingAgency")
    public EdifactMessageHeaderTypeDefinition.ControllingAgency getControllingAgency() {
        return controllingAgency;
    }

    /**
     * Controlling Agency.
     * Controlling Agency.
     * 
     */
    @JsonProperty("controllingAgency")
    public void setControllingAgency(EdifactMessageHeaderTypeDefinition.ControllingAgency controllingAgency) {
        this.controllingAgency = controllingAgency;
    }

    public EdifactGroupHeaderTypeDefinition withControllingAgency(EdifactMessageHeaderTypeDefinition.ControllingAgency controllingAgency) {
        this.controllingAgency = controllingAgency;
        return this;
    }

    /**
     * EDI Message Version Code.
     * EDI Message Version Code.
     * 
     */
    @JsonProperty("ediMessageVersionCode")
    public String getEdiMessageVersionCode() {
        return ediMessageVersionCode;
    }

    /**
     * EDI Message Version Code.
     * EDI Message Version Code.
     * 
     */
    @JsonProperty("ediMessageVersionCode")
    public void setEdiMessageVersionCode(String ediMessageVersionCode) {
        this.ediMessageVersionCode = ediMessageVersionCode;
    }

    public EdifactGroupHeaderTypeDefinition withEdiMessageVersionCode(String ediMessageVersionCode) {
        this.ediMessageVersionCode = ediMessageVersionCode;
        return this;
    }

    /**
     * Group Receiver Number.
     * Group Receiver Number.
     * 
     */
    @JsonProperty("groupReceiverNumber")
    public String getGroupReceiverNumber() {
        return groupReceiverNumber;
    }

    /**
     * Group Receiver Number.
     * Group Receiver Number.
     * 
     */
    @JsonProperty("groupReceiverNumber")
    public void setGroupReceiverNumber(String groupReceiverNumber) {
        this.groupReceiverNumber = groupReceiverNumber;
    }

    public EdifactGroupHeaderTypeDefinition withGroupReceiverNumber(String groupReceiverNumber) {
        this.groupReceiverNumber = groupReceiverNumber;
        return this;
    }

    /**
     * Group Sender Number.
     * Group Sender Number.
     * 
     */
    @JsonProperty("groupSenderNumber")
    public String getGroupSenderNumber() {
        return groupSenderNumber;
    }

    /**
     * Group Sender Number.
     * Group Sender Number.
     * 
     */
    @JsonProperty("groupSenderNumber")
    public void setGroupSenderNumber(String groupSenderNumber) {
        this.groupSenderNumber = groupSenderNumber;
    }

    public EdifactGroupHeaderTypeDefinition withGroupSenderNumber(String groupSenderNumber) {
        this.groupSenderNumber = groupSenderNumber;
        return this;
    }

    /**
     * Group Time.
     * Group Time.
     * 
     */
    @JsonProperty("groupTime")
    public String getGroupTime() {
        return groupTime;
    }

    /**
     * Group Time.
     * Group Time.
     * 
     */
    @JsonProperty("groupTime")
    public void setGroupTime(String groupTime) {
        this.groupTime = groupTime;
    }

    public EdifactGroupHeaderTypeDefinition withGroupTime(String groupTime) {
        this.groupTime = groupTime;
        return this;
    }

    /**
     * Message Release Number.
     * Message Release Number.
     * 
     */
    @JsonProperty("messageReleaseNumber")
    public String getMessageReleaseNumber() {
        return messageReleaseNumber;
    }

    /**
     * Message Release Number.
     * Message Release Number.
     * 
     */
    @JsonProperty("messageReleaseNumber")
    public void setMessageReleaseNumber(String messageReleaseNumber) {
        this.messageReleaseNumber = messageReleaseNumber;
    }

    public EdifactGroupHeaderTypeDefinition withMessageReleaseNumber(String messageReleaseNumber) {
        this.messageReleaseNumber = messageReleaseNumber;
        return this;
    }

    /**
     * Group Date.
     * Group Date.
     * 
     */
    @JsonProperty("groupDate")
    public String getGroupDate() {
        return groupDate;
    }

    /**
     * Group Date.
     * Group Date.
     * 
     */
    @JsonProperty("groupDate")
    public void setGroupDate(String groupDate) {
        this.groupDate = groupDate;
    }

    public EdifactGroupHeaderTypeDefinition withGroupDate(String groupDate) {
        this.groupDate = groupDate;
        return this;
    }

    /**
     * EDIFACT Envelope Party Type Definition.
     * EDIFACT Envelope Party Type Definition.
     * 
     */
    @JsonProperty("edifactFileSenderType")
    public EdifactEnvelopePartyTypeDefinition getEdifactFileSenderType() {
        return edifactFileSenderType;
    }

    /**
     * EDIFACT Envelope Party Type Definition.
     * EDIFACT Envelope Party Type Definition.
     * 
     */
    @JsonProperty("edifactFileSenderType")
    public void setEdifactFileSenderType(EdifactEnvelopePartyTypeDefinition edifactFileSenderType) {
        this.edifactFileSenderType = edifactFileSenderType;
    }

    public EdifactGroupHeaderTypeDefinition withEdifactFileSenderType(EdifactEnvelopePartyTypeDefinition edifactFileSenderType) {
        this.edifactFileSenderType = edifactFileSenderType;
        return this;
    }

    /**
     * Group Control Number.
     * Group Control Number.
     * 
     */
    @JsonProperty("groupControlNumber")
    public String getGroupControlNumber() {
        return groupControlNumber;
    }

    /**
     * Group Control Number.
     * Group Control Number.
     * 
     */
    @JsonProperty("groupControlNumber")
    public void setGroupControlNumber(String groupControlNumber) {
        this.groupControlNumber = groupControlNumber;
    }

    public EdifactGroupHeaderTypeDefinition withGroupControlNumber(String groupControlNumber) {
        this.groupControlNumber = groupControlNumber;
        return this;
    }

    /**
     * EDIFACT Envelope Party Type Definition.
     * EDIFACT Envelope Party Type Definition.
     * 
     */
    @JsonProperty("edifactFileReceiverType")
    public EdifactEnvelopePartyTypeDefinition getEdifactFileReceiverType() {
        return edifactFileReceiverType;
    }

    /**
     * EDIFACT Envelope Party Type Definition.
     * EDIFACT Envelope Party Type Definition.
     * 
     */
    @JsonProperty("edifactFileReceiverType")
    public void setEdifactFileReceiverType(EdifactEnvelopePartyTypeDefinition edifactFileReceiverType) {
        this.edifactFileReceiverType = edifactFileReceiverType;
    }

    public EdifactGroupHeaderTypeDefinition withEdifactFileReceiverType(EdifactEnvelopePartyTypeDefinition edifactFileReceiverType) {
        this.edifactFileReceiverType = edifactFileReceiverType;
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

    public EdifactGroupHeaderTypeDefinition withAdditionalProperty(String name, Object value) {
        this.additionalProperties.put(name, value);
        return this;
    }

    @Override
    public String toString() {
        StringBuilder sb = new StringBuilder();
        sb.append(EdifactGroupHeaderTypeDefinition.class.getName()).append('@').append(Integer.toHexString(System.identityHashCode(this))).append('[');
        sb.append("controllingAgency");
        sb.append('=');
        sb.append(((this.controllingAgency == null)?"<null>":this.controllingAgency));
        sb.append(',');
        sb.append("ediMessageVersionCode");
        sb.append('=');
        sb.append(((this.ediMessageVersionCode == null)?"<null>":this.ediMessageVersionCode));
        sb.append(',');
        sb.append("groupReceiverNumber");
        sb.append('=');
        sb.append(((this.groupReceiverNumber == null)?"<null>":this.groupReceiverNumber));
        sb.append(',');
        sb.append("groupSenderNumber");
        sb.append('=');
        sb.append(((this.groupSenderNumber == null)?"<null>":this.groupSenderNumber));
        sb.append(',');
        sb.append("groupTime");
        sb.append('=');
        sb.append(((this.groupTime == null)?"<null>":this.groupTime));
        sb.append(',');
        sb.append("messageReleaseNumber");
        sb.append('=');
        sb.append(((this.messageReleaseNumber == null)?"<null>":this.messageReleaseNumber));
        sb.append(',');
        sb.append("groupDate");
        sb.append('=');
        sb.append(((this.groupDate == null)?"<null>":this.groupDate));
        sb.append(',');
        sb.append("edifactFileSenderType");
        sb.append('=');
        sb.append(((this.edifactFileSenderType == null)?"<null>":this.edifactFileSenderType));
        sb.append(',');
        sb.append("groupControlNumber");
        sb.append('=');
        sb.append(((this.groupControlNumber == null)?"<null>":this.groupControlNumber));
        sb.append(',');
        sb.append("edifactFileReceiverType");
        sb.append('=');
        sb.append(((this.edifactFileReceiverType == null)?"<null>":this.edifactFileReceiverType));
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
        result = ((result* 31)+((this.controllingAgency == null)? 0 :this.controllingAgency.hashCode()));
        result = ((result* 31)+((this.ediMessageVersionCode == null)? 0 :this.ediMessageVersionCode.hashCode()));
        result = ((result* 31)+((this.groupReceiverNumber == null)? 0 :this.groupReceiverNumber.hashCode()));
        result = ((result* 31)+((this.groupSenderNumber == null)? 0 :this.groupSenderNumber.hashCode()));
        result = ((result* 31)+((this.groupTime == null)? 0 :this.groupTime.hashCode()));
        result = ((result* 31)+((this.messageReleaseNumber == null)? 0 :this.messageReleaseNumber.hashCode()));
        result = ((result* 31)+((this.groupDate == null)? 0 :this.groupDate.hashCode()));
        result = ((result* 31)+((this.edifactFileSenderType == null)? 0 :this.edifactFileSenderType.hashCode()));
        result = ((result* 31)+((this.groupControlNumber == null)? 0 :this.groupControlNumber.hashCode()));
        result = ((result* 31)+((this.additionalProperties == null)? 0 :this.additionalProperties.hashCode()));
        result = ((result* 31)+((this.edifactFileReceiverType == null)? 0 :this.edifactFileReceiverType.hashCode()));
        return result;
    }

    @Override
    public boolean equals(Object other) {
        if (other == this) {
            return true;
        }
        if ((other instanceof EdifactGroupHeaderTypeDefinition) == false) {
            return false;
        }
        EdifactGroupHeaderTypeDefinition rhs = ((EdifactGroupHeaderTypeDefinition) other);
        return ((((((((((((this.controllingAgency == rhs.controllingAgency)||((this.controllingAgency!= null)&&this.controllingAgency.equals(rhs.controllingAgency)))&&((this.ediMessageVersionCode == rhs.ediMessageVersionCode)||((this.ediMessageVersionCode!= null)&&this.ediMessageVersionCode.equals(rhs.ediMessageVersionCode))))&&((this.groupReceiverNumber == rhs.groupReceiverNumber)||((this.groupReceiverNumber!= null)&&this.groupReceiverNumber.equals(rhs.groupReceiverNumber))))&&((this.groupSenderNumber == rhs.groupSenderNumber)||((this.groupSenderNumber!= null)&&this.groupSenderNumber.equals(rhs.groupSenderNumber))))&&((this.groupTime == rhs.groupTime)||((this.groupTime!= null)&&this.groupTime.equals(rhs.groupTime))))&&((this.messageReleaseNumber == rhs.messageReleaseNumber)||((this.messageReleaseNumber!= null)&&this.messageReleaseNumber.equals(rhs.messageReleaseNumber))))&&((this.groupDate == rhs.groupDate)||((this.groupDate!= null)&&this.groupDate.equals(rhs.groupDate))))&&((this.edifactFileSenderType == rhs.edifactFileSenderType)||((this.edifactFileSenderType!= null)&&this.edifactFileSenderType.equals(rhs.edifactFileSenderType))))&&((this.groupControlNumber == rhs.groupControlNumber)||((this.groupControlNumber!= null)&&this.groupControlNumber.equals(rhs.groupControlNumber))))&&((this.additionalProperties == rhs.additionalProperties)||((this.additionalProperties!= null)&&this.additionalProperties.equals(rhs.additionalProperties))))&&((this.edifactFileReceiverType == rhs.edifactFileReceiverType)||((this.edifactFileReceiverType!= null)&&this.edifactFileReceiverType.equals(rhs.edifactFileReceiverType))));
    }

}
