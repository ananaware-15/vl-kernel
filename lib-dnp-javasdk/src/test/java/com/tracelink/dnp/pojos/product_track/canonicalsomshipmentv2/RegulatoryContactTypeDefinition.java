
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
 * regulatoryContactTypeDefinition.
 * regulatoryContactTypeDefinition.
 * 
 */
@JsonInclude(JsonInclude.Include.NON_NULL)
@JsonPropertyOrder({
    "regulatoryContactPhone",
    "regulatoryContactEmail",
    "regulatoryContactTitle",
    "regulatoryContactName"
})
public class RegulatoryContactTypeDefinition {

    /**
     * Regulatory Contact Phone.
     * Regulatory Contact Phone.
     * 
     */
    @JsonProperty("regulatoryContactPhone")
    @JsonPropertyDescription("Regulatory Contact Phone")
    private String regulatoryContactPhone;
    /**
     * Regulatory Contact Email.
     * Regulatory Contact Email.
     * 
     */
    @JsonProperty("regulatoryContactEmail")
    @JsonPropertyDescription("Regulatory Contact Email")
    private String regulatoryContactEmail;
    /**
     * Regulatory Contact Title.
     * Regulatory Contact Title.
     * 
     */
    @JsonProperty("regulatoryContactTitle")
    @JsonPropertyDescription("Regulatory Contact Title")
    private String regulatoryContactTitle;
    /**
     * Regulatory Contact Name.
     * Regulatory Contact Name.
     * 
     */
    @JsonProperty("regulatoryContactName")
    @JsonPropertyDescription("Regulatory Contact Name")
    private String regulatoryContactName;
    @JsonIgnore
    private Map<String, Object> additionalProperties = new HashMap<String, Object>();

    /**
     * Regulatory Contact Phone.
     * Regulatory Contact Phone.
     * 
     */
    @JsonProperty("regulatoryContactPhone")
    public String getRegulatoryContactPhone() {
        return regulatoryContactPhone;
    }

    /**
     * Regulatory Contact Phone.
     * Regulatory Contact Phone.
     * 
     */
    @JsonProperty("regulatoryContactPhone")
    public void setRegulatoryContactPhone(String regulatoryContactPhone) {
        this.regulatoryContactPhone = regulatoryContactPhone;
    }

    public RegulatoryContactTypeDefinition withRegulatoryContactPhone(String regulatoryContactPhone) {
        this.regulatoryContactPhone = regulatoryContactPhone;
        return this;
    }

    /**
     * Regulatory Contact Email.
     * Regulatory Contact Email.
     * 
     */
    @JsonProperty("regulatoryContactEmail")
    public String getRegulatoryContactEmail() {
        return regulatoryContactEmail;
    }

    /**
     * Regulatory Contact Email.
     * Regulatory Contact Email.
     * 
     */
    @JsonProperty("regulatoryContactEmail")
    public void setRegulatoryContactEmail(String regulatoryContactEmail) {
        this.regulatoryContactEmail = regulatoryContactEmail;
    }

    public RegulatoryContactTypeDefinition withRegulatoryContactEmail(String regulatoryContactEmail) {
        this.regulatoryContactEmail = regulatoryContactEmail;
        return this;
    }

    /**
     * Regulatory Contact Title.
     * Regulatory Contact Title.
     * 
     */
    @JsonProperty("regulatoryContactTitle")
    public String getRegulatoryContactTitle() {
        return regulatoryContactTitle;
    }

    /**
     * Regulatory Contact Title.
     * Regulatory Contact Title.
     * 
     */
    @JsonProperty("regulatoryContactTitle")
    public void setRegulatoryContactTitle(String regulatoryContactTitle) {
        this.regulatoryContactTitle = regulatoryContactTitle;
    }

    public RegulatoryContactTypeDefinition withRegulatoryContactTitle(String regulatoryContactTitle) {
        this.regulatoryContactTitle = regulatoryContactTitle;
        return this;
    }

    /**
     * Regulatory Contact Name.
     * Regulatory Contact Name.
     * 
     */
    @JsonProperty("regulatoryContactName")
    public String getRegulatoryContactName() {
        return regulatoryContactName;
    }

    /**
     * Regulatory Contact Name.
     * Regulatory Contact Name.
     * 
     */
    @JsonProperty("regulatoryContactName")
    public void setRegulatoryContactName(String regulatoryContactName) {
        this.regulatoryContactName = regulatoryContactName;
    }

    public RegulatoryContactTypeDefinition withRegulatoryContactName(String regulatoryContactName) {
        this.regulatoryContactName = regulatoryContactName;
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

    public RegulatoryContactTypeDefinition withAdditionalProperty(String name, Object value) {
        this.additionalProperties.put(name, value);
        return this;
    }

    @Override
    public String toString() {
        StringBuilder sb = new StringBuilder();
        sb.append(RegulatoryContactTypeDefinition.class.getName()).append('@').append(Integer.toHexString(System.identityHashCode(this))).append('[');
        sb.append("regulatoryContactPhone");
        sb.append('=');
        sb.append(((this.regulatoryContactPhone == null)?"<null>":this.regulatoryContactPhone));
        sb.append(',');
        sb.append("regulatoryContactEmail");
        sb.append('=');
        sb.append(((this.regulatoryContactEmail == null)?"<null>":this.regulatoryContactEmail));
        sb.append(',');
        sb.append("regulatoryContactTitle");
        sb.append('=');
        sb.append(((this.regulatoryContactTitle == null)?"<null>":this.regulatoryContactTitle));
        sb.append(',');
        sb.append("regulatoryContactName");
        sb.append('=');
        sb.append(((this.regulatoryContactName == null)?"<null>":this.regulatoryContactName));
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
        result = ((result* 31)+((this.regulatoryContactEmail == null)? 0 :this.regulatoryContactEmail.hashCode()));
        result = ((result* 31)+((this.regulatoryContactPhone == null)? 0 :this.regulatoryContactPhone.hashCode()));
        result = ((result* 31)+((this.additionalProperties == null)? 0 :this.additionalProperties.hashCode()));
        result = ((result* 31)+((this.regulatoryContactTitle == null)? 0 :this.regulatoryContactTitle.hashCode()));
        result = ((result* 31)+((this.regulatoryContactName == null)? 0 :this.regulatoryContactName.hashCode()));
        return result;
    }

    @Override
    public boolean equals(Object other) {
        if (other == this) {
            return true;
        }
        if ((other instanceof RegulatoryContactTypeDefinition) == false) {
            return false;
        }
        RegulatoryContactTypeDefinition rhs = ((RegulatoryContactTypeDefinition) other);
        return ((((((this.regulatoryContactEmail == rhs.regulatoryContactEmail)||((this.regulatoryContactEmail!= null)&&this.regulatoryContactEmail.equals(rhs.regulatoryContactEmail)))&&((this.regulatoryContactPhone == rhs.regulatoryContactPhone)||((this.regulatoryContactPhone!= null)&&this.regulatoryContactPhone.equals(rhs.regulatoryContactPhone))))&&((this.additionalProperties == rhs.additionalProperties)||((this.additionalProperties!= null)&&this.additionalProperties.equals(rhs.additionalProperties))))&&((this.regulatoryContactTitle == rhs.regulatoryContactTitle)||((this.regulatoryContactTitle!= null)&&this.regulatoryContactTitle.equals(rhs.regulatoryContactTitle))))&&((this.regulatoryContactName == rhs.regulatoryContactName)||((this.regulatoryContactName!= null)&&this.regulatoryContactName.equals(rhs.regulatoryContactName))));
    }

}
