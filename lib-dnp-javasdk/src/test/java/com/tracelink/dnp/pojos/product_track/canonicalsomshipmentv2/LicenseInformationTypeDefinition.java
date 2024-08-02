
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
 * License Information Type Definition.
 * License Information Type Definition.
 * 
 */
@JsonInclude(JsonInclude.Include.NON_NULL)
@JsonPropertyOrder({
    "licenseIssuingAgency",
    "lscLicenseIdentifier",
    "licenseStateOrRegion",
    "licenseCountry",
    "licenseNumber"
})
public class LicenseInformationTypeDefinition {

    /**
     * License Issuing Agency.
     * License Issuing Agency.
     * 
     */
    @JsonProperty("licenseIssuingAgency")
    @JsonPropertyDescription("License Issuing Agency")
    private String licenseIssuingAgency;
    /**
     * Lsc License Identifier.
     * Lsc License Identifier.
     * 
     */
    @JsonProperty("lscLicenseIdentifier")
    @JsonPropertyDescription("Lsc License Identifier")
    private String lscLicenseIdentifier;
    /**
     * License State Or Region.
     * License State Or Region.
     * 
     */
    @JsonProperty("licenseStateOrRegion")
    @JsonPropertyDescription("License State Or Region")
    private String licenseStateOrRegion;
    /**
     * Country Code.
     * Country Code.
     * 
     */
    @JsonProperty("licenseCountry")
    @JsonPropertyDescription("Country Code")
    private LicenseCountry licenseCountry;
    /**
     * License Number.
     * License Number.
     * 
     */
    @JsonProperty("licenseNumber")
    @JsonPropertyDescription("License Number")
    private String licenseNumber;
    @JsonIgnore
    private Map<String, Object> additionalProperties = new HashMap<String, Object>();

    /**
     * License Issuing Agency.
     * License Issuing Agency.
     * 
     */
    @JsonProperty("licenseIssuingAgency")
    public String getLicenseIssuingAgency() {
        return licenseIssuingAgency;
    }

    /**
     * License Issuing Agency.
     * License Issuing Agency.
     * 
     */
    @JsonProperty("licenseIssuingAgency")
    public void setLicenseIssuingAgency(String licenseIssuingAgency) {
        this.licenseIssuingAgency = licenseIssuingAgency;
    }

    public LicenseInformationTypeDefinition withLicenseIssuingAgency(String licenseIssuingAgency) {
        this.licenseIssuingAgency = licenseIssuingAgency;
        return this;
    }

    /**
     * Lsc License Identifier.
     * Lsc License Identifier.
     * 
     */
    @JsonProperty("lscLicenseIdentifier")
    public String getLscLicenseIdentifier() {
        return lscLicenseIdentifier;
    }

    /**
     * Lsc License Identifier.
     * Lsc License Identifier.
     * 
     */
    @JsonProperty("lscLicenseIdentifier")
    public void setLscLicenseIdentifier(String lscLicenseIdentifier) {
        this.lscLicenseIdentifier = lscLicenseIdentifier;
    }

    public LicenseInformationTypeDefinition withLscLicenseIdentifier(String lscLicenseIdentifier) {
        this.lscLicenseIdentifier = lscLicenseIdentifier;
        return this;
    }

    /**
     * License State Or Region.
     * License State Or Region.
     * 
     */
    @JsonProperty("licenseStateOrRegion")
    public String getLicenseStateOrRegion() {
        return licenseStateOrRegion;
    }

    /**
     * License State Or Region.
     * License State Or Region.
     * 
     */
    @JsonProperty("licenseStateOrRegion")
    public void setLicenseStateOrRegion(String licenseStateOrRegion) {
        this.licenseStateOrRegion = licenseStateOrRegion;
    }

    public LicenseInformationTypeDefinition withLicenseStateOrRegion(String licenseStateOrRegion) {
        this.licenseStateOrRegion = licenseStateOrRegion;
        return this;
    }

    /**
     * Country Code.
     * Country Code.
     * 
     */
    @JsonProperty("licenseCountry")
    public LicenseCountry getLicenseCountry() {
        return licenseCountry;
    }

    /**
     * Country Code.
     * Country Code.
     * 
     */
    @JsonProperty("licenseCountry")
    public void setLicenseCountry(LicenseCountry licenseCountry) {
        this.licenseCountry = licenseCountry;
    }

    public LicenseInformationTypeDefinition withLicenseCountry(LicenseCountry licenseCountry) {
        this.licenseCountry = licenseCountry;
        return this;
    }

    /**
     * License Number.
     * License Number.
     * 
     */
    @JsonProperty("licenseNumber")
    public String getLicenseNumber() {
        return licenseNumber;
    }

    /**
     * License Number.
     * License Number.
     * 
     */
    @JsonProperty("licenseNumber")
    public void setLicenseNumber(String licenseNumber) {
        this.licenseNumber = licenseNumber;
    }

    public LicenseInformationTypeDefinition withLicenseNumber(String licenseNumber) {
        this.licenseNumber = licenseNumber;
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

    public LicenseInformationTypeDefinition withAdditionalProperty(String name, Object value) {
        this.additionalProperties.put(name, value);
        return this;
    }

    @Override
    public String toString() {
        StringBuilder sb = new StringBuilder();
        sb.append(LicenseInformationTypeDefinition.class.getName()).append('@').append(Integer.toHexString(System.identityHashCode(this))).append('[');
        sb.append("licenseIssuingAgency");
        sb.append('=');
        sb.append(((this.licenseIssuingAgency == null)?"<null>":this.licenseIssuingAgency));
        sb.append(',');
        sb.append("lscLicenseIdentifier");
        sb.append('=');
        sb.append(((this.lscLicenseIdentifier == null)?"<null>":this.lscLicenseIdentifier));
        sb.append(',');
        sb.append("licenseStateOrRegion");
        sb.append('=');
        sb.append(((this.licenseStateOrRegion == null)?"<null>":this.licenseStateOrRegion));
        sb.append(',');
        sb.append("licenseCountry");
        sb.append('=');
        sb.append(((this.licenseCountry == null)?"<null>":this.licenseCountry));
        sb.append(',');
        sb.append("licenseNumber");
        sb.append('=');
        sb.append(((this.licenseNumber == null)?"<null>":this.licenseNumber));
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
        result = ((result* 31)+((this.licenseIssuingAgency == null)? 0 :this.licenseIssuingAgency.hashCode()));
        result = ((result* 31)+((this.lscLicenseIdentifier == null)? 0 :this.lscLicenseIdentifier.hashCode()));
        result = ((result* 31)+((this.licenseStateOrRegion == null)? 0 :this.licenseStateOrRegion.hashCode()));
        result = ((result* 31)+((this.licenseCountry == null)? 0 :this.licenseCountry.hashCode()));
        result = ((result* 31)+((this.licenseNumber == null)? 0 :this.licenseNumber.hashCode()));
        result = ((result* 31)+((this.additionalProperties == null)? 0 :this.additionalProperties.hashCode()));
        return result;
    }

    @Override
    public boolean equals(Object other) {
        if (other == this) {
            return true;
        }
        if ((other instanceof LicenseInformationTypeDefinition) == false) {
            return false;
        }
        LicenseInformationTypeDefinition rhs = ((LicenseInformationTypeDefinition) other);
        return (((((((this.licenseIssuingAgency == rhs.licenseIssuingAgency)||((this.licenseIssuingAgency!= null)&&this.licenseIssuingAgency.equals(rhs.licenseIssuingAgency)))&&((this.lscLicenseIdentifier == rhs.lscLicenseIdentifier)||((this.lscLicenseIdentifier!= null)&&this.lscLicenseIdentifier.equals(rhs.lscLicenseIdentifier))))&&((this.licenseStateOrRegion == rhs.licenseStateOrRegion)||((this.licenseStateOrRegion!= null)&&this.licenseStateOrRegion.equals(rhs.licenseStateOrRegion))))&&((this.licenseCountry == rhs.licenseCountry)||((this.licenseCountry!= null)&&this.licenseCountry.equals(rhs.licenseCountry))))&&((this.licenseNumber == rhs.licenseNumber)||((this.licenseNumber!= null)&&this.licenseNumber.equals(rhs.licenseNumber))))&&((this.additionalProperties == rhs.additionalProperties)||((this.additionalProperties!= null)&&this.additionalProperties.equals(rhs.additionalProperties))));
    }


    /**
     * Country Code.
     * Country Code.
     * 
     */
    @Generated("jsonschema2pojo")
    public enum LicenseCountry {

        AD("AD"),
        AE("AE"),
        AF("AF"),
        AG("AG"),
        AI("AI"),
        AL("AL"),
        AM("AM"),
        AN("AN"),
        AO("AO"),
        AQ("AQ"),
        AR("AR"),
        AS("AS"),
        AT("AT"),
        AU("AU"),
        AW("AW"),
        AX("AX"),
        AZ("AZ"),
        BA("BA"),
        BB("BB"),
        BD("BD"),
        BE("BE"),
        BF("BF"),
        BG("BG"),
        BH("BH"),
        BI("BI"),
        BJ("BJ"),
        BL("BL"),
        BM("BM"),
        BN("BN"),
        BO("BO"),
        BQ("BQ"),
        BR("BR"),
        BS("BS"),
        BT("BT"),
        BV("BV"),
        BW("BW"),
        BY("BY"),
        BZ("BZ"),
        CA("CA"),
        CC("CC"),
        CD("CD"),
        CF("CF"),
        CG("CG"),
        CH("CH"),
        CI("CI"),
        CK("CK"),
        CL("CL"),
        CM("CM"),
        CN("CN"),
        CO("CO"),
        CR("CR"),
        CU("CU"),
        CV("CV"),
        CW("CW"),
        CX("CX"),
        CY("CY"),
        CZ("CZ"),
        DE("DE"),
        DJ("DJ"),
        DK("DK"),
        DM("DM"),
        DO("DO"),
        DZ("DZ"),
        EC("EC"),
        EE("EE"),
        EG("EG"),
        EH("EH"),
        ER("ER"),
        ES("ES"),
        ET("ET"),
        FI("FI"),
        FJ("FJ"),
        FK("FK"),
        FM("FM"),
        FO("FO"),
        FR("FR"),
        GA("GA"),
        GB("GB"),
        GD("GD"),
        GE("GE"),
        GF("GF"),
        GG("GG"),
        GH("GH"),
        GI("GI"),
        GQ("GQ"),
        GL("GL"),
        GM("GM"),
        GN("GN"),
        GP("GP"),
        GR("GR"),
        GS("GS"),
        GT("GT"),
        GU("GU"),
        GW("GW"),
        GY("GY"),
        HK("HK"),
        HM("HM"),
        HN("HN"),
        HR("HR"),
        HT("HT"),
        HU("HU"),
        ID("ID"),
        IE("IE"),
        IL("IL"),
        IM("IM"),
        IN("IN"),
        IO("IO"),
        IQ("IQ"),
        IR("IR"),
        IS("IS"),
        IT("IT"),
        JE("JE"),
        JM("JM"),
        JO("JO"),
        JP("JP"),
        KE("KE"),
        KG("KG"),
        KH("KH"),
        KI("KI"),
        KM("KM"),
        KN("KN"),
        KP("KP"),
        KR("KR"),
        KW("KW"),
        KY("KY"),
        KZ("KZ"),
        LA("LA"),
        LB("LB"),
        LC("LC"),
        LI("LI"),
        LK("LK"),
        LR("LR"),
        LS("LS"),
        LT("LT"),
        LU("LU"),
        LV("LV"),
        LY("LY"),
        MA("MA"),
        MC("MC"),
        MD("MD"),
        ME("ME"),
        MF("MF"),
        MG("MG"),
        MH("MH"),
        MK("MK"),
        ML("ML"),
        MM("MM"),
        MN("MN"),
        MO("MO"),
        MP("MP"),
        MQ("MQ"),
        MR("MR"),
        MS("MS"),
        MT("MT"),
        MU("MU"),
        MV("MV"),
        MW("MW"),
        MX("MX"),
        MY("MY"),
        MZ("MZ"),
        NA("NA"),
        NC("NC"),
        NE("NE"),
        NF("NF"),
        NG("NG"),
        NI("NI"),
        NL("NL"),
        NO("NO"),
        NP("NP"),
        NR("NR"),
        NU("NU"),
        NZ("NZ"),
        OM("OM"),
        PA("PA"),
        PE("PE"),
        PF("PF"),
        PG("PG"),
        PH("PH"),
        PK("PK"),
        PL("PL"),
        PM("PM"),
        PN("PN"),
        PR("PR"),
        PS("PS"),
        PT("PT"),
        PW("PW"),
        PY("PY"),
        QA("QA"),
        RE("RE"),
        RO("RO"),
        RS("RS"),
        RU("RU"),
        RW("RW"),
        SA("SA"),
        SB("SB"),
        SC("SC"),
        SD("SD"),
        SE("SE"),
        SG("SG"),
        SH("SH"),
        SI("SI"),
        SJ("SJ"),
        SK("SK"),
        SL("SL"),
        SM("SM"),
        SN("SN"),
        SO("SO"),
        SR("SR"),
        SS("SS"),
        ST("ST"),
        SV("SV"),
        SX("SX"),
        SY("SY"),
        SZ("SZ"),
        TC("TC"),
        TD("TD"),
        TF("TF"),
        TG("TG"),
        TH("TH"),
        TJ("TJ"),
        TK("TK"),
        TL("TL"),
        TM("TM"),
        TN("TN"),
        TO("TO"),
        TR("TR"),
        TT("TT"),
        TV("TV"),
        TW("TW"),
        TZ("TZ"),
        UA("UA"),
        UG("UG"),
        US("US"),
        UM("UM"),
        UY("UY"),
        UZ("UZ"),
        VA("VA"),
        VC("VC"),
        VE("VE"),
        VG("VG"),
        VI("VI"),
        VN("VN"),
        VU("VU"),
        WF("WF"),
        WS("WS"),
        XK("XK"),
        YE("YE"),
        YT("YT"),
        ZA("ZA"),
        ZM("ZM"),
        ZW("ZW");
        private final String value;
        private final static Map<String, LicenseCountry> CONSTANTS = new HashMap<String, LicenseCountry>();

        static {
            for (LicenseCountry c: values()) {
                CONSTANTS.put(c.value, c);
            }
        }

        LicenseCountry(String value) {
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
        public static LicenseCountry fromValue(String value) {
            LicenseCountry constant = CONSTANTS.get(value);
            if (constant == null) {
                throw new IllegalArgumentException(value);
            } else {
                return constant;
            }
        }

    }

}
