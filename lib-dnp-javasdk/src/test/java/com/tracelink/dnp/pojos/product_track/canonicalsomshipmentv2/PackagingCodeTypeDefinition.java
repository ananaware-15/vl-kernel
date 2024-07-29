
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
 * Packaging Code Type Definition.
 * Packaging Code Type Definition.
 * 
 */
@JsonInclude(JsonInclude.Include.NON_NULL)
@JsonPropertyOrder({
    "packagingUom",
    "packagingCodeValue",
    "packageLevelCount",
    "packagingCodeType"
})
public class PackagingCodeTypeDefinition {

    /**
     * Packaging UOM.
     * Packaging UOM.
     * 
     */
    @JsonProperty("packagingUom")
    @JsonPropertyDescription("Packaging UOM")
    private PackagingUom packagingUom;
    /**
     * Packaging Code Value.
     * Packaging Code Value.
     * 
     */
    @JsonProperty("packagingCodeValue")
    @JsonPropertyDescription("Packaging Code Value")
    private String packagingCodeValue;
    /**
     * Package Level Count.
     * Package Level Count.
     * 
     */
    @JsonProperty("packageLevelCount")
    @JsonPropertyDescription("Package Level Count")
    private Integer packageLevelCount;
    /**
     * Packaging Code Type .
     * Packaging Code Type .
     * 
     */
    @JsonProperty("packagingCodeType")
    @JsonPropertyDescription("Packaging Code Type ")
    private PackagingCodeType packagingCodeType;
    @JsonIgnore
    private Map<String, Object> additionalProperties = new HashMap<String, Object>();

    /**
     * Packaging UOM.
     * Packaging UOM.
     * 
     */
    @JsonProperty("packagingUom")
    public PackagingUom getPackagingUom() {
        return packagingUom;
    }

    /**
     * Packaging UOM.
     * Packaging UOM.
     * 
     */
    @JsonProperty("packagingUom")
    public void setPackagingUom(PackagingUom packagingUom) {
        this.packagingUom = packagingUom;
    }

    public PackagingCodeTypeDefinition withPackagingUom(PackagingUom packagingUom) {
        this.packagingUom = packagingUom;
        return this;
    }

    /**
     * Packaging Code Value.
     * Packaging Code Value.
     * 
     */
    @JsonProperty("packagingCodeValue")
    public String getPackagingCodeValue() {
        return packagingCodeValue;
    }

    /**
     * Packaging Code Value.
     * Packaging Code Value.
     * 
     */
    @JsonProperty("packagingCodeValue")
    public void setPackagingCodeValue(String packagingCodeValue) {
        this.packagingCodeValue = packagingCodeValue;
    }

    public PackagingCodeTypeDefinition withPackagingCodeValue(String packagingCodeValue) {
        this.packagingCodeValue = packagingCodeValue;
        return this;
    }

    /**
     * Package Level Count.
     * Package Level Count.
     * 
     */
    @JsonProperty("packageLevelCount")
    public Integer getPackageLevelCount() {
        return packageLevelCount;
    }

    /**
     * Package Level Count.
     * Package Level Count.
     * 
     */
    @JsonProperty("packageLevelCount")
    public void setPackageLevelCount(Integer packageLevelCount) {
        this.packageLevelCount = packageLevelCount;
    }

    public PackagingCodeTypeDefinition withPackageLevelCount(Integer packageLevelCount) {
        this.packageLevelCount = packageLevelCount;
        return this;
    }

    /**
     * Packaging Code Type .
     * Packaging Code Type .
     * 
     */
    @JsonProperty("packagingCodeType")
    public PackagingCodeType getPackagingCodeType() {
        return packagingCodeType;
    }

    /**
     * Packaging Code Type .
     * Packaging Code Type .
     * 
     */
    @JsonProperty("packagingCodeType")
    public void setPackagingCodeType(PackagingCodeType packagingCodeType) {
        this.packagingCodeType = packagingCodeType;
    }

    public PackagingCodeTypeDefinition withPackagingCodeType(PackagingCodeType packagingCodeType) {
        this.packagingCodeType = packagingCodeType;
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

    public PackagingCodeTypeDefinition withAdditionalProperty(String name, Object value) {
        this.additionalProperties.put(name, value);
        return this;
    }

    @Override
    public String toString() {
        StringBuilder sb = new StringBuilder();
        sb.append(PackagingCodeTypeDefinition.class.getName()).append('@').append(Integer.toHexString(System.identityHashCode(this))).append('[');
        sb.append("packagingUom");
        sb.append('=');
        sb.append(((this.packagingUom == null)?"<null>":this.packagingUom));
        sb.append(',');
        sb.append("packagingCodeValue");
        sb.append('=');
        sb.append(((this.packagingCodeValue == null)?"<null>":this.packagingCodeValue));
        sb.append(',');
        sb.append("packageLevelCount");
        sb.append('=');
        sb.append(((this.packageLevelCount == null)?"<null>":this.packageLevelCount));
        sb.append(',');
        sb.append("packagingCodeType");
        sb.append('=');
        sb.append(((this.packagingCodeType == null)?"<null>":this.packagingCodeType));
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
        result = ((result* 31)+((this.packagingUom == null)? 0 :this.packagingUom.hashCode()));
        result = ((result* 31)+((this.packagingCodeValue == null)? 0 :this.packagingCodeValue.hashCode()));
        result = ((result* 31)+((this.packageLevelCount == null)? 0 :this.packageLevelCount.hashCode()));
        result = ((result* 31)+((this.additionalProperties == null)? 0 :this.additionalProperties.hashCode()));
        result = ((result* 31)+((this.packagingCodeType == null)? 0 :this.packagingCodeType.hashCode()));
        return result;
    }

    @Override
    public boolean equals(Object other) {
        if (other == this) {
            return true;
        }
        if ((other instanceof PackagingCodeTypeDefinition) == false) {
            return false;
        }
        PackagingCodeTypeDefinition rhs = ((PackagingCodeTypeDefinition) other);
        return ((((((this.packagingUom == rhs.packagingUom)||((this.packagingUom!= null)&&this.packagingUom.equals(rhs.packagingUom)))&&((this.packagingCodeValue == rhs.packagingCodeValue)||((this.packagingCodeValue!= null)&&this.packagingCodeValue.equals(rhs.packagingCodeValue))))&&((this.packageLevelCount == rhs.packageLevelCount)||((this.packageLevelCount!= null)&&this.packageLevelCount.equals(rhs.packageLevelCount))))&&((this.additionalProperties == rhs.additionalProperties)||((this.additionalProperties!= null)&&this.additionalProperties.equals(rhs.additionalProperties))))&&((this.packagingCodeType == rhs.packagingCodeType)||((this.packagingCodeType!= null)&&this.packagingCodeType.equals(rhs.packagingCodeType))));
    }


    /**
     * Packaging Code Type .
     * Packaging Code Type .
     * 
     */
    @Generated("jsonschema2pojo")
    public enum PackagingCodeType {

        CN_RESCODE("CN_RESCODE"),
        GTIN_12("GTIN_12"),
        GTIN_13("GTIN_13"),
        GTIN_14("GTIN_14"),
        NTIN("NTIN"),
        SSCC("SSCC"),
        UNKNOWN("UNKNOWN");
        private final String value;
        private final static Map<String, PackagingCodeType> CONSTANTS = new HashMap<String, PackagingCodeType>();

        static {
            for (PackagingCodeType c: values()) {
                CONSTANTS.put(c.value, c);
            }
        }

        PackagingCodeType(String value) {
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
        public static PackagingCodeType fromValue(String value) {
            PackagingCodeType constant = CONSTANTS.get(value);
            if (constant == null) {
                throw new IllegalArgumentException(value);
            } else {
                return constant;
            }
        }

    }


    /**
     * Packaging UOM.
     * Packaging UOM.
     * 
     */
    @Generated("jsonschema2pojo")
    public enum PackagingUom {

        EA("EA"),
        CA("CA"),
        PL("PL"),
        PK("PK"),
        PR("PR"),
        NONE("NONE");
        private final String value;
        private final static Map<String, PackagingUom> CONSTANTS = new HashMap<String, PackagingUom>();

        static {
            for (PackagingUom c: values()) {
                CONSTANTS.put(c.value, c);
            }
        }

        PackagingUom(String value) {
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
        public static PackagingUom fromValue(String value) {
            PackagingUom constant = CONSTANTS.get(value);
            if (constant == null) {
                throw new IllegalArgumentException(value);
            } else {
                return constant;
            }
        }

    }

}
