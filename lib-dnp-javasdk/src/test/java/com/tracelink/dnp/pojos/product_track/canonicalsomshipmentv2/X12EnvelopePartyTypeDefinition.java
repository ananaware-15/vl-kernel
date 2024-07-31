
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
 * X12 Envelope Party Type Definition.
 * X12 Envelope Party Type Definition.
 * 
 */
@JsonInclude(JsonInclude.Include.NON_NULL)
@JsonPropertyOrder({
    "x12EnvelopePartyType"
})
public class X12EnvelopePartyTypeDefinition {

    /**
     * X12 Envelope Party Type.
     * X12 Envelope Party Type.
     * 
     */
    @JsonProperty("x12EnvelopePartyType")
    @JsonPropertyDescription("X12 Envelope Party Type")
    private X12EnvelopePartyType x12EnvelopePartyType;
    @JsonIgnore
    private Map<String, Object> additionalProperties = new HashMap<String, Object>();

    /**
     * X12 Envelope Party Type.
     * X12 Envelope Party Type.
     * 
     */
    @JsonProperty("x12EnvelopePartyType")
    public X12EnvelopePartyType getX12EnvelopePartyType() {
        return x12EnvelopePartyType;
    }

    /**
     * X12 Envelope Party Type.
     * X12 Envelope Party Type.
     * 
     */
    @JsonProperty("x12EnvelopePartyType")
    public void setX12EnvelopePartyType(X12EnvelopePartyType x12EnvelopePartyType) {
        this.x12EnvelopePartyType = x12EnvelopePartyType;
    }

    public X12EnvelopePartyTypeDefinition withX12EnvelopePartyType(X12EnvelopePartyType x12EnvelopePartyType) {
        this.x12EnvelopePartyType = x12EnvelopePartyType;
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

    public X12EnvelopePartyTypeDefinition withAdditionalProperty(String name, Object value) {
        this.additionalProperties.put(name, value);
        return this;
    }

    @Override
    public String toString() {
        StringBuilder sb = new StringBuilder();
        sb.append(X12EnvelopePartyTypeDefinition.class.getName()).append('@').append(Integer.toHexString(System.identityHashCode(this))).append('[');
        sb.append("x12EnvelopePartyType");
        sb.append('=');
        sb.append(((this.x12EnvelopePartyType == null)?"<null>":this.x12EnvelopePartyType));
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
        result = ((result* 31)+((this.x12EnvelopePartyType == null)? 0 :this.x12EnvelopePartyType.hashCode()));
        result = ((result* 31)+((this.additionalProperties == null)? 0 :this.additionalProperties.hashCode()));
        return result;
    }

    @Override
    public boolean equals(Object other) {
        if (other == this) {
            return true;
        }
        if ((other instanceof X12EnvelopePartyTypeDefinition) == false) {
            return false;
        }
        X12EnvelopePartyTypeDefinition rhs = ((X12EnvelopePartyTypeDefinition) other);
        return (((this.x12EnvelopePartyType == rhs.x12EnvelopePartyType)||((this.x12EnvelopePartyType!= null)&&this.x12EnvelopePartyType.equals(rhs.x12EnvelopePartyType)))&&((this.additionalProperties == rhs.additionalProperties)||((this.additionalProperties!= null)&&this.additionalProperties.equals(rhs.additionalProperties))));
    }


    /**
     * X12 Envelope Party Type.
     * X12 Envelope Party Type.
     * 
     */
    @Generated("jsonschema2pojo")
    public enum X12EnvelopePartyType {

        DUNS("DUNS"),
        SCAC("SCAC"),
        FMC("FMC"),
        IATA("IATA"),
        GLN("GLN"),
        UCC("UCC"),
        X_121("X121"),
        DODADDRESS("DODADDRESS"),
        DEA("DEA"),
        PHONE("PHONE"),
        UCS("UCS"),
        DUNSPLUS("DUNSPLUS"),
        PASC("PASC"),
        DUNS_4("DUNS4"),
        ABA("ABA"),
        AAR("AAR"),
        EDIAUSTRALIA("EDIAUSTRALIA"),
        HIN("HIN"),
        IPEDS("IPEDS"),
        FICE("FICE"),
        NCES("NCES"),
        ATP("ATP"),
        ACT("ACT"),
        STATSCANPOSTSECONDARY("STATSCANPOSTSECONDARY"),
        HCFACARRIER("HCFACARRIER"),
        HCFAINTERMEDIARY("HCFAINTERMEDIARY"),
        HCFAMEDICAREPROVIDER("HCFAMEDICAREPROVIDER"),
        USTIN("USTIN"),
        IAIABCJURISDICTION("IAIABCJURISDICTION"),
        USEIN("USEIN"),
        NAIC("NAIC"),
        HCFAMEDICAIDPROVIDER("HCFAMEDICAIDPROVIDER"),
        STATSCANCOLLEGESTUDENT("STATSCANCOLLEGESTUDENT"),
        STATSCANUNIVERSITYSTUDENT("STATSCANUNIVERSITYSTUDENT"),
        SPICA("SPICA"),
        COLLEGEBOARD("COLLEGEBOARD"),
        AMECOP("AMECOP"),
        NRMA("NRMA"),
        SAFER("SAFER"),
        ADDRESS("ADDRESS"),
        CUSTOM("CUSTOM");
        private final String value;
        private final static Map<String, X12EnvelopePartyType> CONSTANTS = new HashMap<String, X12EnvelopePartyType>();

        static {
            for (X12EnvelopePartyType c: values()) {
                CONSTANTS.put(c.value, c);
            }
        }

        X12EnvelopePartyType(String value) {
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
        public static X12EnvelopePartyType fromValue(String value) {
            X12EnvelopePartyType constant = CONSTANTS.get(value);
            if (constant == null) {
                throw new IllegalArgumentException(value);
            } else {
                return constant;
            }
        }

    }

}
