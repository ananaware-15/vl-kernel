
package com.tracelink.dnp.pojos.product_track.canonicalsomshipmentv2;

import com.fasterxml.jackson.annotation.JsonAnyGetter;
import com.fasterxml.jackson.annotation.JsonAnySetter;
import com.fasterxml.jackson.annotation.JsonCreator;
import com.fasterxml.jackson.annotation.JsonIgnore;
import com.fasterxml.jackson.annotation.JsonInclude;
import com.fasterxml.jackson.annotation.JsonProperty;
import com.fasterxml.jackson.annotation.JsonPropertyDescription;
import com.fasterxml.jackson.annotation.JsonPropertyOrder;
import com.fasterxml.jackson.annotation.JsonValue;

import javax.annotation.processing.Generated;
import java.util.HashMap;
import java.util.Map;


/**
 * EDIFACT Message Header Type Definition.
 * EDIFACT Message Header Type Definition.
 * 
 */
@JsonInclude(JsonInclude.Include.NON_NULL)
@JsonPropertyOrder({
    "controllingAgency",
    "messageControlNumber",
    "ediMessageVersionCode",
    "messageReleaseNumber",
    "associationCode"
})
public class EdifactMessageHeaderTypeDefinition {

    /**
     * Controlling Agency.
     * Controlling Agency.
     * 
     */
    @JsonProperty("controllingAgency")
    @JsonPropertyDescription("Controlling Agency")
    private ControllingAgency controllingAgency;
    /**
     * Message Control Number.
     * Message Control Number.
     * 
     */
    @JsonProperty("messageControlNumber")
    @JsonPropertyDescription("Message Control Number")
    private String messageControlNumber;
    /**
     * EDI Message Version Code.
     * EDI Message Version Code.
     * 
     */
    @JsonProperty("ediMessageVersionCode")
    @JsonPropertyDescription("EDI Message Version Code")
    private String ediMessageVersionCode;
    /**
     * Message Release Number.
     * Message Release Number.
     * 
     */
    @JsonProperty("messageReleaseNumber")
    @JsonPropertyDescription("Message Release Number")
    private String messageReleaseNumber;
    /**
     * Association Code.
     * Association Code.
     * 
     */
    @JsonProperty("associationCode")
    @JsonPropertyDescription("Association Code")
    private String associationCode;
    @JsonIgnore
    private Map<String, Object> additionalProperties = new HashMap<String, Object>();

    /**
     * Controlling Agency.
     * Controlling Agency.
     * 
     */
    @JsonProperty("controllingAgency")
    public ControllingAgency getControllingAgency() {
        return controllingAgency;
    }

    /**
     * Controlling Agency.
     * Controlling Agency.
     * 
     */
    @JsonProperty("controllingAgency")
    public void setControllingAgency(ControllingAgency controllingAgency) {
        this.controllingAgency = controllingAgency;
    }

    public EdifactMessageHeaderTypeDefinition withControllingAgency(ControllingAgency controllingAgency) {
        this.controllingAgency = controllingAgency;
        return this;
    }

    /**
     * Message Control Number.
     * Message Control Number.
     * 
     */
    @JsonProperty("messageControlNumber")
    public String getMessageControlNumber() {
        return messageControlNumber;
    }

    /**
     * Message Control Number.
     * Message Control Number.
     * 
     */
    @JsonProperty("messageControlNumber")
    public void setMessageControlNumber(String messageControlNumber) {
        this.messageControlNumber = messageControlNumber;
    }

    public EdifactMessageHeaderTypeDefinition withMessageControlNumber(String messageControlNumber) {
        this.messageControlNumber = messageControlNumber;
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

    public EdifactMessageHeaderTypeDefinition withEdiMessageVersionCode(String ediMessageVersionCode) {
        this.ediMessageVersionCode = ediMessageVersionCode;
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

    public EdifactMessageHeaderTypeDefinition withMessageReleaseNumber(String messageReleaseNumber) {
        this.messageReleaseNumber = messageReleaseNumber;
        return this;
    }

    /**
     * Association Code.
     * Association Code.
     * 
     */
    @JsonProperty("associationCode")
    public String getAssociationCode() {
        return associationCode;
    }

    /**
     * Association Code.
     * Association Code.
     * 
     */
    @JsonProperty("associationCode")
    public void setAssociationCode(String associationCode) {
        this.associationCode = associationCode;
    }

    public EdifactMessageHeaderTypeDefinition withAssociationCode(String associationCode) {
        this.associationCode = associationCode;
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

    public EdifactMessageHeaderTypeDefinition withAdditionalProperty(String name, Object value) {
        this.additionalProperties.put(name, value);
        return this;
    }

    @Override
    public String toString() {
        StringBuilder sb = new StringBuilder();
        sb.append(EdifactMessageHeaderTypeDefinition.class.getName()).append('@').append(Integer.toHexString(System.identityHashCode(this))).append('[');
        sb.append("controllingAgency");
        sb.append('=');
        sb.append(((this.controllingAgency == null)?"<null>":this.controllingAgency));
        sb.append(',');
        sb.append("messageControlNumber");
        sb.append('=');
        sb.append(((this.messageControlNumber == null)?"<null>":this.messageControlNumber));
        sb.append(',');
        sb.append("ediMessageVersionCode");
        sb.append('=');
        sb.append(((this.ediMessageVersionCode == null)?"<null>":this.ediMessageVersionCode));
        sb.append(',');
        sb.append("messageReleaseNumber");
        sb.append('=');
        sb.append(((this.messageReleaseNumber == null)?"<null>":this.messageReleaseNumber));
        sb.append(',');
        sb.append("associationCode");
        sb.append('=');
        sb.append(((this.associationCode == null)?"<null>":this.associationCode));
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
        result = ((result* 31)+((this.messageControlNumber == null)? 0 :this.messageControlNumber.hashCode()));
        result = ((result* 31)+((this.ediMessageVersionCode == null)? 0 :this.ediMessageVersionCode.hashCode()));
        result = ((result* 31)+((this.messageReleaseNumber == null)? 0 :this.messageReleaseNumber.hashCode()));
        result = ((result* 31)+((this.associationCode == null)? 0 :this.associationCode.hashCode()));
        result = ((result* 31)+((this.additionalProperties == null)? 0 :this.additionalProperties.hashCode()));
        return result;
    }

    @Override
    public boolean equals(Object other) {
        if (other == this) {
            return true;
        }
        if ((other instanceof EdifactMessageHeaderTypeDefinition) == false) {
            return false;
        }
        EdifactMessageHeaderTypeDefinition rhs = ((EdifactMessageHeaderTypeDefinition) other);
        return (((((((this.controllingAgency == rhs.controllingAgency)||((this.controllingAgency!= null)&&this.controllingAgency.equals(rhs.controllingAgency)))&&((this.messageControlNumber == rhs.messageControlNumber)||((this.messageControlNumber!= null)&&this.messageControlNumber.equals(rhs.messageControlNumber))))&&((this.ediMessageVersionCode == rhs.ediMessageVersionCode)||((this.ediMessageVersionCode!= null)&&this.ediMessageVersionCode.equals(rhs.ediMessageVersionCode))))&&((this.messageReleaseNumber == rhs.messageReleaseNumber)||((this.messageReleaseNumber!= null)&&this.messageReleaseNumber.equals(rhs.messageReleaseNumber))))&&((this.associationCode == rhs.associationCode)||((this.associationCode!= null)&&this.associationCode.equals(rhs.associationCode))))&&((this.additionalProperties == rhs.additionalProperties)||((this.additionalProperties!= null)&&this.additionalProperties.equals(rhs.additionalProperties))));
    }


    /**
     * Controlling Agency.
     * Controlling Agency.
     * 
     */
    @Generated("jsonschema2pojo")
    public enum ControllingAgency {

        CONSTRUCT("CONSTRUCT"),
        DIN("DIN"),
        ICS("ICS"),
        UPU("UPU"),
        ANA("ANA"),
        ANSI_ASC_X_12("ANSI_ASC_X12"),
        DOD("DOD"),
        USFED("USFED"),
        EDIFICAS("EDIFICAS"),
        CCC("CCC"),
        CEFIC("CEFIC"),
        EDICON("EDICON"),
        EDIFICE("EDIFICE"),
        ECEFTA("ECEFTA"),
        GS_1("GS1"),
        UIC("UIC"),
        EU("EU"),
        EDIFACT("EDIFACT"),
        IECC("IECC"),
        IATA("IATA"),
        KEC("KEC"),
        LIMNET("LIMNET"),
        ODETTE("ODETTE"),
        RINET("RINET"),
        UNRAPPORTEURS("UNRAPPORTEURS"),
        UNCEFACT("UNCEFACT");
        private final String value;
        private final static Map<String, ControllingAgency> CONSTANTS = new HashMap<String, ControllingAgency>();

        static {
            for (ControllingAgency c: values()) {
                CONSTANTS.put(c.value, c);
            }
        }

        ControllingAgency(String value) {
            this.value = value;
        }

        @Override
        public String toString() {
            return this.value;
        }

        @JsonValue
        public String value() {
            return this.value;
        }

        @JsonCreator
        public static ControllingAgency fromValue(String value) {
            ControllingAgency constant = CONSTANTS.get(value);
            if (constant == null) {
                throw new IllegalArgumentException(value);
            } else {
                return constant;
            }
        }

    }

}
