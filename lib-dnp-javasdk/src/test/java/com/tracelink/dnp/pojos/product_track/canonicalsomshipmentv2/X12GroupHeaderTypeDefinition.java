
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
 * X12 Group Header Type Definition.
 * X12 Group Header Type Definition.
 * 
 */
@JsonInclude(JsonInclude.Include.NON_NULL)
@JsonPropertyOrder({
    "ediMessageVersionCode",
    "groupReceiverNumber",
    "groupSenderNumber",
    "groupTime",
    "groupDate",
    "x12AgencyCode",
    "groupControlNumber"
})
public class X12GroupHeaderTypeDefinition {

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
     * Group Date.
     * Group Date.
     * 
     */
    @JsonProperty("groupDate")
    @JsonPropertyDescription("Group Date")
    private String groupDate;
    /**
     * X12 Agency Code.
     * X12 Agency Code.
     * 
     */
    @JsonProperty("x12AgencyCode")
    @JsonPropertyDescription("X12 Agency Code")
    private String x12AgencyCode;
    /**
     * Group Control Number.
     * Group Control Number.
     * 
     */
    @JsonProperty("groupControlNumber")
    @JsonPropertyDescription("Group Control Number")
    private String groupControlNumber;
    @JsonIgnore
    private Map<String, Object> additionalProperties = new HashMap<String, Object>();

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

    public X12GroupHeaderTypeDefinition withEdiMessageVersionCode(String ediMessageVersionCode) {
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

    public X12GroupHeaderTypeDefinition withGroupReceiverNumber(String groupReceiverNumber) {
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

    public X12GroupHeaderTypeDefinition withGroupSenderNumber(String groupSenderNumber) {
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

    public X12GroupHeaderTypeDefinition withGroupTime(String groupTime) {
        this.groupTime = groupTime;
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

    public X12GroupHeaderTypeDefinition withGroupDate(String groupDate) {
        this.groupDate = groupDate;
        return this;
    }

    /**
     * X12 Agency Code.
     * X12 Agency Code.
     * 
     */
    @JsonProperty("x12AgencyCode")
    public String getX12AgencyCode() {
        return x12AgencyCode;
    }

    /**
     * X12 Agency Code.
     * X12 Agency Code.
     * 
     */
    @JsonProperty("x12AgencyCode")
    public void setX12AgencyCode(String x12AgencyCode) {
        this.x12AgencyCode = x12AgencyCode;
    }

    public X12GroupHeaderTypeDefinition withX12AgencyCode(String x12AgencyCode) {
        this.x12AgencyCode = x12AgencyCode;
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

    public X12GroupHeaderTypeDefinition withGroupControlNumber(String groupControlNumber) {
        this.groupControlNumber = groupControlNumber;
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

    public X12GroupHeaderTypeDefinition withAdditionalProperty(String name, Object value) {
        this.additionalProperties.put(name, value);
        return this;
    }

    @Override
    public String toString() {
        StringBuilder sb = new StringBuilder();
        sb.append(X12GroupHeaderTypeDefinition.class.getName()).append('@').append(Integer.toHexString(System.identityHashCode(this))).append('[');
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
        sb.append("groupDate");
        sb.append('=');
        sb.append(((this.groupDate == null)?"<null>":this.groupDate));
        sb.append(',');
        sb.append("x12AgencyCode");
        sb.append('=');
        sb.append(((this.x12AgencyCode == null)?"<null>":this.x12AgencyCode));
        sb.append(',');
        sb.append("groupControlNumber");
        sb.append('=');
        sb.append(((this.groupControlNumber == null)?"<null>":this.groupControlNumber));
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
        result = ((result* 31)+((this.ediMessageVersionCode == null)? 0 :this.ediMessageVersionCode.hashCode()));
        result = ((result* 31)+((this.groupReceiverNumber == null)? 0 :this.groupReceiverNumber.hashCode()));
        result = ((result* 31)+((this.groupSenderNumber == null)? 0 :this.groupSenderNumber.hashCode()));
        result = ((result* 31)+((this.groupTime == null)? 0 :this.groupTime.hashCode()));
        result = ((result* 31)+((this.groupDate == null)? 0 :this.groupDate.hashCode()));
        result = ((result* 31)+((this.x12AgencyCode == null)? 0 :this.x12AgencyCode.hashCode()));
        result = ((result* 31)+((this.groupControlNumber == null)? 0 :this.groupControlNumber.hashCode()));
        result = ((result* 31)+((this.additionalProperties == null)? 0 :this.additionalProperties.hashCode()));
        return result;
    }

    @Override
    public boolean equals(Object other) {
        if (other == this) {
            return true;
        }
        if ((other instanceof X12GroupHeaderTypeDefinition) == false) {
            return false;
        }
        X12GroupHeaderTypeDefinition rhs = ((X12GroupHeaderTypeDefinition) other);
        return (((((((((this.ediMessageVersionCode == rhs.ediMessageVersionCode)||((this.ediMessageVersionCode!= null)&&this.ediMessageVersionCode.equals(rhs.ediMessageVersionCode)))&&((this.groupReceiverNumber == rhs.groupReceiverNumber)||((this.groupReceiverNumber!= null)&&this.groupReceiverNumber.equals(rhs.groupReceiverNumber))))&&((this.groupSenderNumber == rhs.groupSenderNumber)||((this.groupSenderNumber!= null)&&this.groupSenderNumber.equals(rhs.groupSenderNumber))))&&((this.groupTime == rhs.groupTime)||((this.groupTime!= null)&&this.groupTime.equals(rhs.groupTime))))&&((this.groupDate == rhs.groupDate)||((this.groupDate!= null)&&this.groupDate.equals(rhs.groupDate))))&&((this.x12AgencyCode == rhs.x12AgencyCode)||((this.x12AgencyCode!= null)&&this.x12AgencyCode.equals(rhs.x12AgencyCode))))&&((this.groupControlNumber == rhs.groupControlNumber)||((this.groupControlNumber!= null)&&this.groupControlNumber.equals(rhs.groupControlNumber))))&&((this.additionalProperties == rhs.additionalProperties)||((this.additionalProperties!= null)&&this.additionalProperties.equals(rhs.additionalProperties))));
    }

}
