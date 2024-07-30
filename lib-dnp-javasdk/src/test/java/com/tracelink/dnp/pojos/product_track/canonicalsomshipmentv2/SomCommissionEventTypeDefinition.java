
package com.tracelink.dnp.pojos.product_track.canonicalsomshipmentv2;

import com.fasterxml.jackson.annotation.JsonAnyGetter;
import com.fasterxml.jackson.annotation.JsonAnySetter;
import com.fasterxml.jackson.annotation.JsonIgnore;
import com.fasterxml.jackson.annotation.JsonInclude;
import com.fasterxml.jackson.annotation.JsonProperty;
import com.fasterxml.jackson.annotation.JsonPropertyDescription;
import com.fasterxml.jackson.annotation.JsonPropertyOrder;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;


/**
 * SOM Commission Event Type Definition.
 * SOM Commission Event Type Definition.
 * 
 */
@JsonInclude(JsonInclude.Include.NON_NULL)
@JsonPropertyOrder({
    "somCommissionEventDetailType",
    "somCommissionCommonAttributesType"
})
public class SomCommissionEventTypeDefinition {

    @JsonProperty("somCommissionEventDetailType")
    private List<SomCommissionEventDetailTypeDefinition> somCommissionEventDetailType = new ArrayList<SomCommissionEventDetailTypeDefinition>();
    /**
     * SOM Commission Common Attributes Type Definition.
     * SOM Commission Common Attributes Type Definition.
     * 
     */
    @JsonProperty("somCommissionCommonAttributesType")
    @JsonPropertyDescription("SOM Commission Common Attributes Type Definition")
    private SomCommissionCommonAttributesTypeDefinition somCommissionCommonAttributesType;
    @JsonIgnore
    private Map<String, Object> additionalProperties = new HashMap<String, Object>();

    @JsonProperty("somCommissionEventDetailType")
    public List<SomCommissionEventDetailTypeDefinition> getSomCommissionEventDetailType() {
        return somCommissionEventDetailType;
    }

    @JsonProperty("somCommissionEventDetailType")
    public void setSomCommissionEventDetailType(List<SomCommissionEventDetailTypeDefinition> somCommissionEventDetailType) {
        this.somCommissionEventDetailType = somCommissionEventDetailType;
    }

    public SomCommissionEventTypeDefinition withSomCommissionEventDetailType(List<SomCommissionEventDetailTypeDefinition> somCommissionEventDetailType) {
        this.somCommissionEventDetailType = somCommissionEventDetailType;
        return this;
    }

    /**
     * SOM Commission Common Attributes Type Definition.
     * SOM Commission Common Attributes Type Definition.
     * 
     */
    @JsonProperty("somCommissionCommonAttributesType")
    public SomCommissionCommonAttributesTypeDefinition getSomCommissionCommonAttributesType() {
        return somCommissionCommonAttributesType;
    }

    /**
     * SOM Commission Common Attributes Type Definition.
     * SOM Commission Common Attributes Type Definition.
     * 
     */
    @JsonProperty("somCommissionCommonAttributesType")
    public void setSomCommissionCommonAttributesType(SomCommissionCommonAttributesTypeDefinition somCommissionCommonAttributesType) {
        this.somCommissionCommonAttributesType = somCommissionCommonAttributesType;
    }

    public SomCommissionEventTypeDefinition withSomCommissionCommonAttributesType(SomCommissionCommonAttributesTypeDefinition somCommissionCommonAttributesType) {
        this.somCommissionCommonAttributesType = somCommissionCommonAttributesType;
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

    public SomCommissionEventTypeDefinition withAdditionalProperty(String name, Object value) {
        this.additionalProperties.put(name, value);
        return this;
    }

    @Override
    public String toString() {
        StringBuilder sb = new StringBuilder();
        sb.append(SomCommissionEventTypeDefinition.class.getName()).append('@').append(Integer.toHexString(System.identityHashCode(this))).append('[');
        sb.append("somCommissionEventDetailType");
        sb.append('=');
        sb.append(((this.somCommissionEventDetailType == null)?"<null>":this.somCommissionEventDetailType));
        sb.append(',');
        sb.append("somCommissionCommonAttributesType");
        sb.append('=');
        sb.append(((this.somCommissionCommonAttributesType == null)?"<null>":this.somCommissionCommonAttributesType));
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
        result = ((result* 31)+((this.additionalProperties == null)? 0 :this.additionalProperties.hashCode()));
        result = ((result* 31)+((this.somCommissionEventDetailType == null)? 0 :this.somCommissionEventDetailType.hashCode()));
        result = ((result* 31)+((this.somCommissionCommonAttributesType == null)? 0 :this.somCommissionCommonAttributesType.hashCode()));
        return result;
    }

    @Override
    public boolean equals(Object other) {
        if (other == this) {
            return true;
        }
        if ((other instanceof SomCommissionEventTypeDefinition) == false) {
            return false;
        }
        SomCommissionEventTypeDefinition rhs = ((SomCommissionEventTypeDefinition) other);
        return ((((this.additionalProperties == rhs.additionalProperties)||((this.additionalProperties!= null)&&this.additionalProperties.equals(rhs.additionalProperties)))&&((this.somCommissionEventDetailType == rhs.somCommissionEventDetailType)||((this.somCommissionEventDetailType!= null)&&this.somCommissionEventDetailType.equals(rhs.somCommissionEventDetailType))))&&((this.somCommissionCommonAttributesType == rhs.somCommissionCommonAttributesType)||((this.somCommissionCommonAttributesType!= null)&&this.somCommissionCommonAttributesType.equals(rhs.somCommissionCommonAttributesType))));
    }

}
