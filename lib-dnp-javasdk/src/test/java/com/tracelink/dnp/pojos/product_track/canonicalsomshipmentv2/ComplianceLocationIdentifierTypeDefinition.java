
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
 * Compliance Location Identifier Type Definition.
 * Compliance Location Identifier Type Definition.
 * 
 */
@JsonInclude(JsonInclude.Include.NON_NULL)
@JsonPropertyOrder({
    "isIdentifierPresentInEvent",
    "locationIdentifierType",
    "locationIdentifier"
})
public class ComplianceLocationIdentifierTypeDefinition {

    /**
     * Is Identifier Present In Event.
     * Is Identifier Present In Event.
     * 
     */
    @JsonProperty("isIdentifierPresentInEvent")
    @JsonPropertyDescription("Is Identifier Present In Event")
    private Boolean isIdentifierPresentInEvent;
    /**
     * Location Identifier Type.
     * Location Identifier Type.
     * 
     */
    @JsonProperty("locationIdentifierType")
    @JsonPropertyDescription("Location Identifier Type")
    private LocationIdentifierType locationIdentifierType;
    /**
     * Location Identifier.
     * Location Identifier.
     * 
     */
    @JsonProperty("locationIdentifier")
    @JsonPropertyDescription("Location Identifier")
    private String locationIdentifier;
    @JsonIgnore
    private Map<String, Object> additionalProperties = new HashMap<String, Object>();

    /**
     * Is Identifier Present In Event.
     * Is Identifier Present In Event.
     * 
     */
    @JsonProperty("isIdentifierPresentInEvent")
    public Boolean getIsIdentifierPresentInEvent() {
        return isIdentifierPresentInEvent;
    }

    /**
     * Is Identifier Present In Event.
     * Is Identifier Present In Event.
     * 
     */
    @JsonProperty("isIdentifierPresentInEvent")
    public void setIsIdentifierPresentInEvent(Boolean isIdentifierPresentInEvent) {
        this.isIdentifierPresentInEvent = isIdentifierPresentInEvent;
    }

    public ComplianceLocationIdentifierTypeDefinition withIsIdentifierPresentInEvent(Boolean isIdentifierPresentInEvent) {
        this.isIdentifierPresentInEvent = isIdentifierPresentInEvent;
        return this;
    }

    /**
     * Location Identifier Type.
     * Location Identifier Type.
     * 
     */
    @JsonProperty("locationIdentifierType")
    public LocationIdentifierType getLocationIdentifierType() {
        return locationIdentifierType;
    }

    /**
     * Location Identifier Type.
     * Location Identifier Type.
     * 
     */
    @JsonProperty("locationIdentifierType")
    public void setLocationIdentifierType(LocationIdentifierType locationIdentifierType) {
        this.locationIdentifierType = locationIdentifierType;
    }

    public ComplianceLocationIdentifierTypeDefinition withLocationIdentifierType(LocationIdentifierType locationIdentifierType) {
        this.locationIdentifierType = locationIdentifierType;
        return this;
    }

    /**
     * Location Identifier.
     * Location Identifier.
     * 
     */
    @JsonProperty("locationIdentifier")
    public String getLocationIdentifier() {
        return locationIdentifier;
    }

    /**
     * Location Identifier.
     * Location Identifier.
     * 
     */
    @JsonProperty("locationIdentifier")
    public void setLocationIdentifier(String locationIdentifier) {
        this.locationIdentifier = locationIdentifier;
    }

    public ComplianceLocationIdentifierTypeDefinition withLocationIdentifier(String locationIdentifier) {
        this.locationIdentifier = locationIdentifier;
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

    public ComplianceLocationIdentifierTypeDefinition withAdditionalProperty(String name, Object value) {
        this.additionalProperties.put(name, value);
        return this;
    }

    @Override
    public String toString() {
        StringBuilder sb = new StringBuilder();
        sb.append(ComplianceLocationIdentifierTypeDefinition.class.getName()).append('@').append(Integer.toHexString(System.identityHashCode(this))).append('[');
        sb.append("isIdentifierPresentInEvent");
        sb.append('=');
        sb.append(((this.isIdentifierPresentInEvent == null)?"<null>":this.isIdentifierPresentInEvent));
        sb.append(',');
        sb.append("locationIdentifierType");
        sb.append('=');
        sb.append(((this.locationIdentifierType == null)?"<null>":this.locationIdentifierType));
        sb.append(',');
        sb.append("locationIdentifier");
        sb.append('=');
        sb.append(((this.locationIdentifier == null)?"<null>":this.locationIdentifier));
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
        result = ((result* 31)+((this.isIdentifierPresentInEvent == null)? 0 :this.isIdentifierPresentInEvent.hashCode()));
        result = ((result* 31)+((this.additionalProperties == null)? 0 :this.additionalProperties.hashCode()));
        result = ((result* 31)+((this.locationIdentifierType == null)? 0 :this.locationIdentifierType.hashCode()));
        result = ((result* 31)+((this.locationIdentifier == null)? 0 :this.locationIdentifier.hashCode()));
        return result;
    }

    @Override
    public boolean equals(Object other) {
        if (other == this) {
            return true;
        }
        if ((other instanceof ComplianceLocationIdentifierTypeDefinition) == false) {
            return false;
        }
        ComplianceLocationIdentifierTypeDefinition rhs = ((ComplianceLocationIdentifierTypeDefinition) other);
        return (((((this.isIdentifierPresentInEvent == rhs.isIdentifierPresentInEvent)||((this.isIdentifierPresentInEvent!= null)&&this.isIdentifierPresentInEvent.equals(rhs.isIdentifierPresentInEvent)))&&((this.additionalProperties == rhs.additionalProperties)||((this.additionalProperties!= null)&&this.additionalProperties.equals(rhs.additionalProperties))))&&((this.locationIdentifierType == rhs.locationIdentifierType)||((this.locationIdentifierType!= null)&&this.locationIdentifierType.equals(rhs.locationIdentifierType))))&&((this.locationIdentifier == rhs.locationIdentifier)||((this.locationIdentifier!= null)&&this.locationIdentifier.equals(rhs.locationIdentifier))));
    }


    /**
     * Location Identifier Type.
     * Location Identifier Type.
     * 
     */
    @Generated("jsonschema2pojo")
    public enum LocationIdentifierType {

        AM_TIN("AM_TIN"),
        AR_CUIT("AR_CUIT"),
        BR_CNES("BR_CNES"),
        BR_CNPJ("BR_CNPJ"),
        BR_CPF("BR_CPF"),
        BR_PROF_REG("BR_PROF_REG"),
        BY_TIN("BY_TIN"),
        CN_CHINA_ID("CN_CHINA_ID"),
        CN_USCID("CN_USCID"),
        CN_FOREIGN_MFR("CN_FOREIGN_MFR"),
        CN_FOREIGN_MAH("CN_FOREIGN_MAH"),
        COMPANYID("COMPANYID"),
        COMPANYSITEID("COMPANYSITEID"),
        DEA("DEA"),
        DE_IFA_REG_NUM("DE_IFA_REG_NUM"),
        DUNS("DUNS"),
        DUNS_4("DUNS4"),
        GCP("GCP"),
        GLN("GLN"),
        HIN("HIN"),
        IN_COMPANY_ID("IN_COMPANY_ID"),
        IN_IEC("IN_IEC"),
        IN_GSTN("IN_GSTN"),
        IN_LOCATION_ID("IN_LOCATION_ID"),
        IN_MFR("IN_MFR"),
        IN_MRCH("IN_MRCH"),
        IN_PAN("IN_PAN"),
        IN_TIN("IN_TIN"),
        KG_TIN("KG_TIN"),
        KR_BUS_REG_NUMBER("KR_BUS_REG_NUMBER"),
        KR_PROVIDER_CODE("KR_PROVIDER_CODE"),
        KZ_BIN("KZ_BIN"),
        RU_ACCOUNT_NUMBER("RU_ACCOUNT_NUMBER"),
        RU_INN_FOREIGN_ENTITY("RU_INN_FOREIGN_ENTITY"),
        RU_INN_INDIV("RU_INN_INDIV"),
        RU_INN_KPP_TAX_CODE("RU_INN_KPP_TAX_CODE"),
        RU_INN_LOCAL_ENTITY("RU_INN_LOCAL_ENTITY"),
        SGLN("SGLN"),
        TRACELINK_ID("TRACELINK_ID"),
        ID_BPOM_FACILITYID("ID_BPOM_FACILITYID"),
        UZ_TIN("UZ_TIN"),
        BG_NATIONAL_NUMBER("BG_NATIONAL_NUMBER"),
        CN_NDC("CN_NDC"),
        CN_NUMBER("CN_NUMBER"),
        CN_STANDARD("CN_STANDARD"),
        CUIT("CUIT"),
        VAWD("VAWD"),
        CPF("CPF"),
        CNES("CNES"),
        CNPJ("CNPJ"),
        PARTNERCOMPANYID("PARTNERCOMPANYID"),
        STORENUMBER("STORENUMBER");
        private final String value;
        private final static Map<String, LocationIdentifierType> CONSTANTS = new HashMap<String, LocationIdentifierType>();

        static {
            for (LocationIdentifierType c: values()) {
                CONSTANTS.put(c.value, c);
            }
        }

        LocationIdentifierType(String value) {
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
        public static LocationIdentifierType fromValue(String value) {
            LocationIdentifierType constant = CONSTANTS.get(value);
            if (constant == null) {
                throw new IllegalArgumentException(value);
            } else {
                return constant;
            }
        }

    }

}
