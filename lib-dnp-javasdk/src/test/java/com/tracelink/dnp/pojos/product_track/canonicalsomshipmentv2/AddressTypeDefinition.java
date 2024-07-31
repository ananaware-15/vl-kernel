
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
 * Address Type Definition.
 * Address Type Definition.
 * 
 */
@JsonInclude(JsonInclude.Include.NON_NULL)
@JsonPropertyOrder({
    "country",
    "lscAddressIdentifier",
    "address2",
    "city",
    "address1",
    "postalCode",
    "houseNumber",
    "telephone",
    "premisesCode",
    "url",
    "district",
    "floorNumber",
    "buildingNumber",
    "state",
    "fax",
    "village",
    "plantNumber",
    "township"
})
public class AddressTypeDefinition {

    /**
     * Country Code.
     * Country Code.
     * 
     */
    @JsonProperty("country")
    @JsonPropertyDescription("Country Code")
    private Country country;
    /**
     * Lsc Address Identifier.
     * Lsc Address Identifier.
     * 
     */
    @JsonProperty("lscAddressIdentifier")
    @JsonPropertyDescription("Lsc Address Identifier")
    private String lscAddressIdentifier;
    /**
     * Address2.
     * Address2.
     * 
     */
    @JsonProperty("address2")
    @JsonPropertyDescription("Address2")
    private String address2;
    /**
     * City.
     * City.
     * 
     */
    @JsonProperty("city")
    @JsonPropertyDescription("City")
    private String city;
    /**
     * Address1.
     * Address1.
     * 
     */
    @JsonProperty("address1")
    @JsonPropertyDescription("Address1")
    private String address1;
    /**
     * Postal Code.
     * Postal Code.
     * 
     */
    @JsonProperty("postalCode")
    @JsonPropertyDescription("Postal Code")
    private String postalCode;
    /**
     * House Number.
     * House Number.
     * 
     */
    @JsonProperty("houseNumber")
    @JsonPropertyDescription("House Number")
    private String houseNumber;
    /**
     * Telephone.
     * Telephone.
     * 
     */
    @JsonProperty("telephone")
    @JsonPropertyDescription("Telephone")
    private String telephone;
    /**
     * Premises Code.
     * Premises Code.
     * 
     */
    @JsonProperty("premisesCode")
    @JsonPropertyDescription("Premises Code")
    private String premisesCode;
    /**
     * Url.
     * Url.
     * 
     */
    @JsonProperty("url")
    @JsonPropertyDescription("Url")
    private String url;
    /**
     * District.
     * District.
     * 
     */
    @JsonProperty("district")
    @JsonPropertyDescription("District")
    private String district;
    /**
     * Floor Number.
     * Floor Number.
     * 
     */
    @JsonProperty("floorNumber")
    @JsonPropertyDescription("Floor Number")
    private String floorNumber;
    /**
     * Building Number.
     * Building Number.
     * 
     */
    @JsonProperty("buildingNumber")
    @JsonPropertyDescription("Building Number")
    private String buildingNumber;
    /**
     * State.
     * State.
     * 
     */
    @JsonProperty("state")
    @JsonPropertyDescription("State")
    private String state;
    /**
     * Fax.
     * Fax.
     * 
     */
    @JsonProperty("fax")
    @JsonPropertyDescription("Fax")
    private String fax;
    /**
     * Village.
     * Village.
     * 
     */
    @JsonProperty("village")
    @JsonPropertyDescription("Village")
    private String village;
    /**
     * Plant Number.
     * Plant Number.
     * 
     */
    @JsonProperty("plantNumber")
    @JsonPropertyDescription("Plant Number")
    private String plantNumber;
    /**
     * Township.
     * Township.
     * 
     */
    @JsonProperty("township")
    @JsonPropertyDescription("Township")
    private String township;
    @JsonIgnore
    private Map<String, Object> additionalProperties = new HashMap<String, Object>();

    /**
     * Country Code.
     * Country Code.
     * 
     */
    @JsonProperty("country")
    public Country getCountry() {
        return country;
    }

    /**
     * Country Code.
     * Country Code.
     * 
     */
    @JsonProperty("country")
    public void setCountry(Country country) {
        this.country = country;
    }

    public AddressTypeDefinition withCountry(Country country) {
        this.country = country;
        return this;
    }

    /**
     * Lsc Address Identifier.
     * Lsc Address Identifier.
     * 
     */
    @JsonProperty("lscAddressIdentifier")
    public String getLscAddressIdentifier() {
        return lscAddressIdentifier;
    }

    /**
     * Lsc Address Identifier.
     * Lsc Address Identifier.
     * 
     */
    @JsonProperty("lscAddressIdentifier")
    public void setLscAddressIdentifier(String lscAddressIdentifier) {
        this.lscAddressIdentifier = lscAddressIdentifier;
    }

    public AddressTypeDefinition withLscAddressIdentifier(String lscAddressIdentifier) {
        this.lscAddressIdentifier = lscAddressIdentifier;
        return this;
    }

    /**
     * Address2.
     * Address2.
     * 
     */
    @JsonProperty("address2")
    public String getAddress2() {
        return address2;
    }

    /**
     * Address2.
     * Address2.
     * 
     */
    @JsonProperty("address2")
    public void setAddress2(String address2) {
        this.address2 = address2;
    }

    public AddressTypeDefinition withAddress2(String address2) {
        this.address2 = address2;
        return this;
    }

    /**
     * City.
     * City.
     * 
     */
    @JsonProperty("city")
    public String getCity() {
        return city;
    }

    /**
     * City.
     * City.
     * 
     */
    @JsonProperty("city")
    public void setCity(String city) {
        this.city = city;
    }

    public AddressTypeDefinition withCity(String city) {
        this.city = city;
        return this;
    }

    /**
     * Address1.
     * Address1.
     * 
     */
    @JsonProperty("address1")
    public String getAddress1() {
        return address1;
    }

    /**
     * Address1.
     * Address1.
     * 
     */
    @JsonProperty("address1")
    public void setAddress1(String address1) {
        this.address1 = address1;
    }

    public AddressTypeDefinition withAddress1(String address1) {
        this.address1 = address1;
        return this;
    }

    /**
     * Postal Code.
     * Postal Code.
     * 
     */
    @JsonProperty("postalCode")
    public String getPostalCode() {
        return postalCode;
    }

    /**
     * Postal Code.
     * Postal Code.
     * 
     */
    @JsonProperty("postalCode")
    public void setPostalCode(String postalCode) {
        this.postalCode = postalCode;
    }

    public AddressTypeDefinition withPostalCode(String postalCode) {
        this.postalCode = postalCode;
        return this;
    }

    /**
     * House Number.
     * House Number.
     * 
     */
    @JsonProperty("houseNumber")
    public String getHouseNumber() {
        return houseNumber;
    }

    /**
     * House Number.
     * House Number.
     * 
     */
    @JsonProperty("houseNumber")
    public void setHouseNumber(String houseNumber) {
        this.houseNumber = houseNumber;
    }

    public AddressTypeDefinition withHouseNumber(String houseNumber) {
        this.houseNumber = houseNumber;
        return this;
    }

    /**
     * Telephone.
     * Telephone.
     * 
     */
    @JsonProperty("telephone")
    public String getTelephone() {
        return telephone;
    }

    /**
     * Telephone.
     * Telephone.
     * 
     */
    @JsonProperty("telephone")
    public void setTelephone(String telephone) {
        this.telephone = telephone;
    }

    public AddressTypeDefinition withTelephone(String telephone) {
        this.telephone = telephone;
        return this;
    }

    /**
     * Premises Code.
     * Premises Code.
     * 
     */
    @JsonProperty("premisesCode")
    public String getPremisesCode() {
        return premisesCode;
    }

    /**
     * Premises Code.
     * Premises Code.
     * 
     */
    @JsonProperty("premisesCode")
    public void setPremisesCode(String premisesCode) {
        this.premisesCode = premisesCode;
    }

    public AddressTypeDefinition withPremisesCode(String premisesCode) {
        this.premisesCode = premisesCode;
        return this;
    }

    /**
     * Url.
     * Url.
     * 
     */
    @JsonProperty("url")
    public String getUrl() {
        return url;
    }

    /**
     * Url.
     * Url.
     * 
     */
    @JsonProperty("url")
    public void setUrl(String url) {
        this.url = url;
    }

    public AddressTypeDefinition withUrl(String url) {
        this.url = url;
        return this;
    }

    /**
     * District.
     * District.
     * 
     */
    @JsonProperty("district")
    public String getDistrict() {
        return district;
    }

    /**
     * District.
     * District.
     * 
     */
    @JsonProperty("district")
    public void setDistrict(String district) {
        this.district = district;
    }

    public AddressTypeDefinition withDistrict(String district) {
        this.district = district;
        return this;
    }

    /**
     * Floor Number.
     * Floor Number.
     * 
     */
    @JsonProperty("floorNumber")
    public String getFloorNumber() {
        return floorNumber;
    }

    /**
     * Floor Number.
     * Floor Number.
     * 
     */
    @JsonProperty("floorNumber")
    public void setFloorNumber(String floorNumber) {
        this.floorNumber = floorNumber;
    }

    public AddressTypeDefinition withFloorNumber(String floorNumber) {
        this.floorNumber = floorNumber;
        return this;
    }

    /**
     * Building Number.
     * Building Number.
     * 
     */
    @JsonProperty("buildingNumber")
    public String getBuildingNumber() {
        return buildingNumber;
    }

    /**
     * Building Number.
     * Building Number.
     * 
     */
    @JsonProperty("buildingNumber")
    public void setBuildingNumber(String buildingNumber) {
        this.buildingNumber = buildingNumber;
    }

    public AddressTypeDefinition withBuildingNumber(String buildingNumber) {
        this.buildingNumber = buildingNumber;
        return this;
    }

    /**
     * State.
     * State.
     * 
     */
    @JsonProperty("state")
    public String getState() {
        return state;
    }

    /**
     * State.
     * State.
     * 
     */
    @JsonProperty("state")
    public void setState(String state) {
        this.state = state;
    }

    public AddressTypeDefinition withState(String state) {
        this.state = state;
        return this;
    }

    /**
     * Fax.
     * Fax.
     * 
     */
    @JsonProperty("fax")
    public String getFax() {
        return fax;
    }

    /**
     * Fax.
     * Fax.
     * 
     */
    @JsonProperty("fax")
    public void setFax(String fax) {
        this.fax = fax;
    }

    public AddressTypeDefinition withFax(String fax) {
        this.fax = fax;
        return this;
    }

    /**
     * Village.
     * Village.
     * 
     */
    @JsonProperty("village")
    public String getVillage() {
        return village;
    }

    /**
     * Village.
     * Village.
     * 
     */
    @JsonProperty("village")
    public void setVillage(String village) {
        this.village = village;
    }

    public AddressTypeDefinition withVillage(String village) {
        this.village = village;
        return this;
    }

    /**
     * Plant Number.
     * Plant Number.
     * 
     */
    @JsonProperty("plantNumber")
    public String getPlantNumber() {
        return plantNumber;
    }

    /**
     * Plant Number.
     * Plant Number.
     * 
     */
    @JsonProperty("plantNumber")
    public void setPlantNumber(String plantNumber) {
        this.plantNumber = plantNumber;
    }

    public AddressTypeDefinition withPlantNumber(String plantNumber) {
        this.plantNumber = plantNumber;
        return this;
    }

    /**
     * Township.
     * Township.
     * 
     */
    @JsonProperty("township")
    public String getTownship() {
        return township;
    }

    /**
     * Township.
     * Township.
     * 
     */
    @JsonProperty("township")
    public void setTownship(String township) {
        this.township = township;
    }

    public AddressTypeDefinition withTownship(String township) {
        this.township = township;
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

    public AddressTypeDefinition withAdditionalProperty(String name, Object value) {
        this.additionalProperties.put(name, value);
        return this;
    }

    @Override
    public String toString() {
        StringBuilder sb = new StringBuilder();
        sb.append(AddressTypeDefinition.class.getName()).append('@').append(Integer.toHexString(System.identityHashCode(this))).append('[');
        sb.append("country");
        sb.append('=');
        sb.append(((this.country == null)?"<null>":this.country));
        sb.append(',');
        sb.append("lscAddressIdentifier");
        sb.append('=');
        sb.append(((this.lscAddressIdentifier == null)?"<null>":this.lscAddressIdentifier));
        sb.append(',');
        sb.append("address2");
        sb.append('=');
        sb.append(((this.address2 == null)?"<null>":this.address2));
        sb.append(',');
        sb.append("city");
        sb.append('=');
        sb.append(((this.city == null)?"<null>":this.city));
        sb.append(',');
        sb.append("address1");
        sb.append('=');
        sb.append(((this.address1 == null)?"<null>":this.address1));
        sb.append(',');
        sb.append("postalCode");
        sb.append('=');
        sb.append(((this.postalCode == null)?"<null>":this.postalCode));
        sb.append(',');
        sb.append("houseNumber");
        sb.append('=');
        sb.append(((this.houseNumber == null)?"<null>":this.houseNumber));
        sb.append(',');
        sb.append("telephone");
        sb.append('=');
        sb.append(((this.telephone == null)?"<null>":this.telephone));
        sb.append(',');
        sb.append("premisesCode");
        sb.append('=');
        sb.append(((this.premisesCode == null)?"<null>":this.premisesCode));
        sb.append(',');
        sb.append("url");
        sb.append('=');
        sb.append(((this.url == null)?"<null>":this.url));
        sb.append(',');
        sb.append("district");
        sb.append('=');
        sb.append(((this.district == null)?"<null>":this.district));
        sb.append(',');
        sb.append("floorNumber");
        sb.append('=');
        sb.append(((this.floorNumber == null)?"<null>":this.floorNumber));
        sb.append(',');
        sb.append("buildingNumber");
        sb.append('=');
        sb.append(((this.buildingNumber == null)?"<null>":this.buildingNumber));
        sb.append(',');
        sb.append("state");
        sb.append('=');
        sb.append(((this.state == null)?"<null>":this.state));
        sb.append(',');
        sb.append("fax");
        sb.append('=');
        sb.append(((this.fax == null)?"<null>":this.fax));
        sb.append(',');
        sb.append("village");
        sb.append('=');
        sb.append(((this.village == null)?"<null>":this.village));
        sb.append(',');
        sb.append("plantNumber");
        sb.append('=');
        sb.append(((this.plantNumber == null)?"<null>":this.plantNumber));
        sb.append(',');
        sb.append("township");
        sb.append('=');
        sb.append(((this.township == null)?"<null>":this.township));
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
        result = ((result* 31)+((this.country == null)? 0 :this.country.hashCode()));
        result = ((result* 31)+((this.lscAddressIdentifier == null)? 0 :this.lscAddressIdentifier.hashCode()));
        result = ((result* 31)+((this.address2 == null)? 0 :this.address2 .hashCode()));
        result = ((result* 31)+((this.city == null)? 0 :this.city.hashCode()));
        result = ((result* 31)+((this.address1 == null)? 0 :this.address1 .hashCode()));
        result = ((result* 31)+((this.postalCode == null)? 0 :this.postalCode.hashCode()));
        result = ((result* 31)+((this.houseNumber == null)? 0 :this.houseNumber.hashCode()));
        result = ((result* 31)+((this.telephone == null)? 0 :this.telephone.hashCode()));
        result = ((result* 31)+((this.premisesCode == null)? 0 :this.premisesCode.hashCode()));
        result = ((result* 31)+((this.url == null)? 0 :this.url.hashCode()));
        result = ((result* 31)+((this.district == null)? 0 :this.district.hashCode()));
        result = ((result* 31)+((this.floorNumber == null)? 0 :this.floorNumber.hashCode()));
        result = ((result* 31)+((this.buildingNumber == null)? 0 :this.buildingNumber.hashCode()));
        result = ((result* 31)+((this.state == null)? 0 :this.state.hashCode()));
        result = ((result* 31)+((this.additionalProperties == null)? 0 :this.additionalProperties.hashCode()));
        result = ((result* 31)+((this.fax == null)? 0 :this.fax.hashCode()));
        result = ((result* 31)+((this.village == null)? 0 :this.village.hashCode()));
        result = ((result* 31)+((this.plantNumber == null)? 0 :this.plantNumber.hashCode()));
        result = ((result* 31)+((this.township == null)? 0 :this.township.hashCode()));
        return result;
    }

    @Override
    public boolean equals(Object other) {
        if (other == this) {
            return true;
        }
        if ((other instanceof AddressTypeDefinition) == false) {
            return false;
        }
        AddressTypeDefinition rhs = ((AddressTypeDefinition) other);
        return ((((((((((((((((((((this.country == rhs.country)||((this.country!= null)&&this.country.equals(rhs.country)))&&((this.lscAddressIdentifier == rhs.lscAddressIdentifier)||((this.lscAddressIdentifier!= null)&&this.lscAddressIdentifier.equals(rhs.lscAddressIdentifier))))&&((this.address2 == rhs.address2)||((this.address2 != null)&&this.address2 .equals(rhs.address2))))&&((this.city == rhs.city)||((this.city!= null)&&this.city.equals(rhs.city))))&&((this.address1 == rhs.address1)||((this.address1 != null)&&this.address1 .equals(rhs.address1))))&&((this.postalCode == rhs.postalCode)||((this.postalCode!= null)&&this.postalCode.equals(rhs.postalCode))))&&((this.houseNumber == rhs.houseNumber)||((this.houseNumber!= null)&&this.houseNumber.equals(rhs.houseNumber))))&&((this.telephone == rhs.telephone)||((this.telephone!= null)&&this.telephone.equals(rhs.telephone))))&&((this.premisesCode == rhs.premisesCode)||((this.premisesCode!= null)&&this.premisesCode.equals(rhs.premisesCode))))&&((this.url == rhs.url)||((this.url!= null)&&this.url.equals(rhs.url))))&&((this.district == rhs.district)||((this.district!= null)&&this.district.equals(rhs.district))))&&((this.floorNumber == rhs.floorNumber)||((this.floorNumber!= null)&&this.floorNumber.equals(rhs.floorNumber))))&&((this.buildingNumber == rhs.buildingNumber)||((this.buildingNumber!= null)&&this.buildingNumber.equals(rhs.buildingNumber))))&&((this.state == rhs.state)||((this.state!= null)&&this.state.equals(rhs.state))))&&((this.additionalProperties == rhs.additionalProperties)||((this.additionalProperties!= null)&&this.additionalProperties.equals(rhs.additionalProperties))))&&((this.fax == rhs.fax)||((this.fax!= null)&&this.fax.equals(rhs.fax))))&&((this.village == rhs.village)||((this.village!= null)&&this.village.equals(rhs.village))))&&((this.plantNumber == rhs.plantNumber)||((this.plantNumber!= null)&&this.plantNumber.equals(rhs.plantNumber))))&&((this.township == rhs.township)||((this.township!= null)&&this.township.equals(rhs.township))));
    }


    /**
     * Country Code.
     * Country Code.
     * 
     */
    @Generated("jsonschema2pojo")
    public enum Country {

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
        private final static Map<String, Country> CONSTANTS = new HashMap<String, Country>();

        static {
            for (Country c: values()) {
                CONSTANTS.put(c.value, c);
            }
        }

        Country(String value) {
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
        public static Country fromValue(String value) {
            Country constant = CONSTANTS.get(value);
            if (constant == null) {
                throw new IllegalArgumentException(value);
            } else {
                return constant;
            }
        }

    }

}
