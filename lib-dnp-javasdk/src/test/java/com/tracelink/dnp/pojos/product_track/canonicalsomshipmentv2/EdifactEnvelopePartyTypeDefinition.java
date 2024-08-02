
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
 * EDIFACT Envelope Party Type Definition.
 * EDIFACT Envelope Party Type Definition.
 * 
 */
@JsonInclude(JsonInclude.Include.NON_NULL)
@JsonPropertyOrder({
    "edifactEnvelopePartyType"
})
public class EdifactEnvelopePartyTypeDefinition {

    /**
     * EDIFACT Envelope Party Type.
     * EDIFACT Envelope Party Type.
     * 
     */
    @JsonProperty("edifactEnvelopePartyType")
    @JsonPropertyDescription("EDIFACT Envelope Party Type")
    private EdifactEnvelopePartyType edifactEnvelopePartyType;
    @JsonIgnore
    private Map<String, Object> additionalProperties = new HashMap<String, Object>();

    /**
     * EDIFACT Envelope Party Type.
     * EDIFACT Envelope Party Type.
     * 
     */
    @JsonProperty("edifactEnvelopePartyType")
    public EdifactEnvelopePartyType getEdifactEnvelopePartyType() {
        return edifactEnvelopePartyType;
    }

    /**
     * EDIFACT Envelope Party Type.
     * EDIFACT Envelope Party Type.
     * 
     */
    @JsonProperty("edifactEnvelopePartyType")
    public void setEdifactEnvelopePartyType(EdifactEnvelopePartyType edifactEnvelopePartyType) {
        this.edifactEnvelopePartyType = edifactEnvelopePartyType;
    }

    public EdifactEnvelopePartyTypeDefinition withEdifactEnvelopePartyType(EdifactEnvelopePartyType edifactEnvelopePartyType) {
        this.edifactEnvelopePartyType = edifactEnvelopePartyType;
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

    public EdifactEnvelopePartyTypeDefinition withAdditionalProperty(String name, Object value) {
        this.additionalProperties.put(name, value);
        return this;
    }

    @Override
    public String toString() {
        StringBuilder sb = new StringBuilder();
        sb.append(EdifactEnvelopePartyTypeDefinition.class.getName()).append('@').append(Integer.toHexString(System.identityHashCode(this))).append('[');
        sb.append("edifactEnvelopePartyType");
        sb.append('=');
        sb.append(((this.edifactEnvelopePartyType == null)?"<null>":this.edifactEnvelopePartyType));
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
        result = ((result* 31)+((this.edifactEnvelopePartyType == null)? 0 :this.edifactEnvelopePartyType.hashCode()));
        result = ((result* 31)+((this.additionalProperties == null)? 0 :this.additionalProperties.hashCode()));
        return result;
    }

    @Override
    public boolean equals(Object other) {
        if (other == this) {
            return true;
        }
        if ((other instanceof EdifactEnvelopePartyTypeDefinition) == false) {
            return false;
        }
        EdifactEnvelopePartyTypeDefinition rhs = ((EdifactEnvelopePartyTypeDefinition) other);
        return (((this.edifactEnvelopePartyType == rhs.edifactEnvelopePartyType)||((this.edifactEnvelopePartyType!= null)&&this.edifactEnvelopePartyType.equals(rhs.edifactEnvelopePartyType)))&&((this.additionalProperties == rhs.additionalProperties)||((this.additionalProperties!= null)&&this.additionalProperties.equals(rhs.additionalProperties))));
    }


    /**
     * EDIFACT Envelope Party Type.
     * EDIFACT Envelope Party Type.
     * 
     */
    @Generated("jsonschema2pojo")
    public enum EdifactEnvelopePartyType {

        DUNS("DUNS"),
        IATA("IATA"),
        INSEE("INSEE"),
        UCC("UCC"),
        DUNS_4("DUNS4"),
        TELEPHONE("TELEPHONE"),
        GLN("GLN"),
        AIAG("AIAG"),
        ISO_6523("ISO6523"),
        DIN("DIN"),
        BFA("BFA"),
        NSA("NSA"),
        GEIS("GEIS"),
        INS("INS"),
        DATENZENTRALE_EINZELHANDELS("DATENZENTRALE_EINZELHANDELS"),
        BUNDESVERBAND_BAUSTOFFHAENDLER("BUNDESVERBAND_BAUSTOFFHAENDLER"),
        BANKIDENTIFIER("BANKIDENTIFIER"),
        KTNET("KTNET"),
        UPU("UPU"),
        ODETTE("ODETTE"),
        SCAC("SCAC"),
        EDIAUSTRALIA("EDIAUSTRALIA"),
        TELEBOX_400("TELEBOX400"),
        NHS("NHS"),
        NTRA("NTRA"),
        ATHENS_COFC("ATHENS_COFC"),
        SWISS_COFC("SWISS_COFC"),
        US_INTERNATIONAL("US_INTERNATIONAL"),
        BELGIUM_COFC("BELGIUM_COFC"),
        BRITAIN_COFC("BRITAIN_COFC"),
        SITA("SITA"),
        SELLER("SELLER"),
        BUYER("BUYER"),
        TRADEVAN("TRADEVAN"),
        CHBCNR("CHBCNR"),
        CHBPI("CHBPI"),
        DODADDRESS("DODADDRESS"),
        FRDGCP("FRDGCP"),
        FRDGI("FRDGI"),
        JIPDEC_ECPC("JIPDEC_ECPC"),
        ITU("ITU"),
        BDEW("BDEW"),
        EASEE_GAS("EASEE_GAS"),
        DVGW("DVGW"),
        VEHICLEREGISTRATION("VEHICLEREGISTRATION"),
        CUSTOM("CUSTOM");
        private final String value;
        private final static Map<String, EdifactEnvelopePartyType> CONSTANTS = new HashMap<String, EdifactEnvelopePartyType>();

        static {
            for (EdifactEnvelopePartyType c: values()) {
                CONSTANTS.put(c.value, c);
            }
        }

        EdifactEnvelopePartyType(String value) {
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
        public static EdifactEnvelopePartyType fromValue(String value) {
            EdifactEnvelopePartyType constant = CONSTANTS.get(value);
            if (constant == null) {
                throw new IllegalArgumentException(value);
            } else {
                return constant;
            }
        }

    }

}
