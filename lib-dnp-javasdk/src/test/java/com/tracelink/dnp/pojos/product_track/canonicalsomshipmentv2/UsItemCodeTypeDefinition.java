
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
 * US Item Code Type Definition.
 * US Item Code Type Definition.
 * 
 */
@JsonInclude(JsonInclude.Include.NON_NULL)
@JsonPropertyOrder({
    "normalizedItemCodeValue",
    "itemCodeType",
    "itemCodeValue"
})
public class UsItemCodeTypeDefinition {

    /**
     * Normalized Item Code Value.
     * Normalized Item Code Value.
     * 
     */
    @JsonProperty("normalizedItemCodeValue")
    @JsonPropertyDescription("Normalized Item Code Value")
    private String normalizedItemCodeValue;
    /**
     * Item Code Type.
     * Item Code Type.
     * 
     */
    @JsonProperty("itemCodeType")
    @JsonPropertyDescription("Item Code Type")
    private String itemCodeType;
    /**
     * Item Code Value.
     * Item Code Value.
     * 
     */
    @JsonProperty("itemCodeValue")
    @JsonPropertyDescription("Item Code Value")
    private String itemCodeValue;
    @JsonIgnore
    private Map<String, Object> additionalProperties = new HashMap<String, Object>();

    /**
     * Normalized Item Code Value.
     * Normalized Item Code Value.
     * 
     */
    @JsonProperty("normalizedItemCodeValue")
    public String getNormalizedItemCodeValue() {
        return normalizedItemCodeValue;
    }

    /**
     * Normalized Item Code Value.
     * Normalized Item Code Value.
     * 
     */
    @JsonProperty("normalizedItemCodeValue")
    public void setNormalizedItemCodeValue(String normalizedItemCodeValue) {
        this.normalizedItemCodeValue = normalizedItemCodeValue;
    }

    public UsItemCodeTypeDefinition withNormalizedItemCodeValue(String normalizedItemCodeValue) {
        this.normalizedItemCodeValue = normalizedItemCodeValue;
        return this;
    }

    /**
     * Item Code Type.
     * Item Code Type.
     * 
     */
    @JsonProperty("itemCodeType")
    public String getItemCodeType() {
        return itemCodeType;
    }

    /**
     * Item Code Type.
     * Item Code Type.
     * 
     */
    @JsonProperty("itemCodeType")
    public void setItemCodeType(String itemCodeType) {
        this.itemCodeType = itemCodeType;
    }

    public UsItemCodeTypeDefinition withItemCodeType(String itemCodeType) {
        this.itemCodeType = itemCodeType;
        return this;
    }

    /**
     * Item Code Value.
     * Item Code Value.
     * 
     */
    @JsonProperty("itemCodeValue")
    public String getItemCodeValue() {
        return itemCodeValue;
    }

    /**
     * Item Code Value.
     * Item Code Value.
     * 
     */
    @JsonProperty("itemCodeValue")
    public void setItemCodeValue(String itemCodeValue) {
        this.itemCodeValue = itemCodeValue;
    }

    public UsItemCodeTypeDefinition withItemCodeValue(String itemCodeValue) {
        this.itemCodeValue = itemCodeValue;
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

    public UsItemCodeTypeDefinition withAdditionalProperty(String name, Object value) {
        this.additionalProperties.put(name, value);
        return this;
    }

    @Override
    public String toString() {
        StringBuilder sb = new StringBuilder();
        sb.append(UsItemCodeTypeDefinition.class.getName()).append('@').append(Integer.toHexString(System.identityHashCode(this))).append('[');
        sb.append("normalizedItemCodeValue");
        sb.append('=');
        sb.append(((this.normalizedItemCodeValue == null)?"<null>":this.normalizedItemCodeValue));
        sb.append(',');
        sb.append("itemCodeType");
        sb.append('=');
        sb.append(((this.itemCodeType == null)?"<null>":this.itemCodeType));
        sb.append(',');
        sb.append("itemCodeValue");
        sb.append('=');
        sb.append(((this.itemCodeValue == null)?"<null>":this.itemCodeValue));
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
        result = ((result* 31)+((this.normalizedItemCodeValue == null)? 0 :this.normalizedItemCodeValue.hashCode()));
        result = ((result* 31)+((this.itemCodeType == null)? 0 :this.itemCodeType.hashCode()));
        result = ((result* 31)+((this.itemCodeValue == null)? 0 :this.itemCodeValue.hashCode()));
        result = ((result* 31)+((this.additionalProperties == null)? 0 :this.additionalProperties.hashCode()));
        return result;
    }

    @Override
    public boolean equals(Object other) {
        if (other == this) {
            return true;
        }
        if ((other instanceof UsItemCodeTypeDefinition) == false) {
            return false;
        }
        UsItemCodeTypeDefinition rhs = ((UsItemCodeTypeDefinition) other);
        return (((((this.normalizedItemCodeValue == rhs.normalizedItemCodeValue)||((this.normalizedItemCodeValue!= null)&&this.normalizedItemCodeValue.equals(rhs.normalizedItemCodeValue)))&&((this.itemCodeType == rhs.itemCodeType)||((this.itemCodeType!= null)&&this.itemCodeType.equals(rhs.itemCodeType))))&&((this.itemCodeValue == rhs.itemCodeValue)||((this.itemCodeValue!= null)&&this.itemCodeValue.equals(rhs.itemCodeValue))))&&((this.additionalProperties == rhs.additionalProperties)||((this.additionalProperties!= null)&&this.additionalProperties.equals(rhs.additionalProperties))));
    }

}
