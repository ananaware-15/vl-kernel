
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
 * Biz Transaction Type Definition.
 * Biz Transaction Type Definition.
 * 
 */
@JsonInclude(JsonInclude.Include.NON_NULL)
@JsonPropertyOrder({
    "businessTransactionDate",
    "transactionIdentifierValue",
    "transactionIdentifierType"
})
public class BizTransactionTypeDefinition {

    /**
     * Business Transaction Date.
     * Business Transaction Date.
     * 
     */
    @JsonProperty("businessTransactionDate")
    @JsonPropertyDescription("Business Transaction Date")
    private String businessTransactionDate;
    /**
     * transactionIdentifierValue.
     * transactionIdentifierValue.
     * 
     */
    @JsonProperty("transactionIdentifierValue")
    @JsonPropertyDescription("transactionIdentifierValue")
    private String transactionIdentifierValue;
    /**
     * transactionIdentifierType.
     * transactionIdentifierType.
     * 
     */
    @JsonProperty("transactionIdentifierType")
    @JsonPropertyDescription("transactionIdentifierType")
    private String transactionIdentifierType;
    @JsonIgnore
    private Map<String, Object> additionalProperties = new HashMap<String, Object>();

    /**
     * Business Transaction Date.
     * Business Transaction Date.
     * 
     */
    @JsonProperty("businessTransactionDate")
    public String getBusinessTransactionDate() {
        return businessTransactionDate;
    }

    /**
     * Business Transaction Date.
     * Business Transaction Date.
     * 
     */
    @JsonProperty("businessTransactionDate")
    public void setBusinessTransactionDate(String businessTransactionDate) {
        this.businessTransactionDate = businessTransactionDate;
    }

    public BizTransactionTypeDefinition withBusinessTransactionDate(String businessTransactionDate) {
        this.businessTransactionDate = businessTransactionDate;
        return this;
    }

    /**
     * transactionIdentifierValue.
     * transactionIdentifierValue.
     * 
     */
    @JsonProperty("transactionIdentifierValue")
    public String getTransactionIdentifierValue() {
        return transactionIdentifierValue;
    }

    /**
     * transactionIdentifierValue.
     * transactionIdentifierValue.
     * 
     */
    @JsonProperty("transactionIdentifierValue")
    public void setTransactionIdentifierValue(String transactionIdentifierValue) {
        this.transactionIdentifierValue = transactionIdentifierValue;
    }

    public BizTransactionTypeDefinition withTransactionIdentifierValue(String transactionIdentifierValue) {
        this.transactionIdentifierValue = transactionIdentifierValue;
        return this;
    }

    /**
     * transactionIdentifierType.
     * transactionIdentifierType.
     * 
     */
    @JsonProperty("transactionIdentifierType")
    public String getTransactionIdentifierType() {
        return transactionIdentifierType;
    }

    /**
     * transactionIdentifierType.
     * transactionIdentifierType.
     * 
     */
    @JsonProperty("transactionIdentifierType")
    public void setTransactionIdentifierType(String transactionIdentifierType) {
        this.transactionIdentifierType = transactionIdentifierType;
    }

    public BizTransactionTypeDefinition withTransactionIdentifierType(String transactionIdentifierType) {
        this.transactionIdentifierType = transactionIdentifierType;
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

    public BizTransactionTypeDefinition withAdditionalProperty(String name, Object value) {
        this.additionalProperties.put(name, value);
        return this;
    }

    @Override
    public String toString() {
        StringBuilder sb = new StringBuilder();
        sb.append(BizTransactionTypeDefinition.class.getName()).append('@').append(Integer.toHexString(System.identityHashCode(this))).append('[');
        sb.append("businessTransactionDate");
        sb.append('=');
        sb.append(((this.businessTransactionDate == null)?"<null>":this.businessTransactionDate));
        sb.append(',');
        sb.append("transactionIdentifierValue");
        sb.append('=');
        sb.append(((this.transactionIdentifierValue == null)?"<null>":this.transactionIdentifierValue));
        sb.append(',');
        sb.append("transactionIdentifierType");
        sb.append('=');
        sb.append(((this.transactionIdentifierType == null)?"<null>":this.transactionIdentifierType));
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
        result = ((result* 31)+((this.businessTransactionDate == null)? 0 :this.businessTransactionDate.hashCode()));
        result = ((result* 31)+((this.transactionIdentifierValue == null)? 0 :this.transactionIdentifierValue.hashCode()));
        result = ((result* 31)+((this.additionalProperties == null)? 0 :this.additionalProperties.hashCode()));
        result = ((result* 31)+((this.transactionIdentifierType == null)? 0 :this.transactionIdentifierType.hashCode()));
        return result;
    }

    @Override
    public boolean equals(Object other) {
        if (other == this) {
            return true;
        }
        if ((other instanceof BizTransactionTypeDefinition) == false) {
            return false;
        }
        BizTransactionTypeDefinition rhs = ((BizTransactionTypeDefinition) other);
        return (((((this.businessTransactionDate == rhs.businessTransactionDate)||((this.businessTransactionDate!= null)&&this.businessTransactionDate.equals(rhs.businessTransactionDate)))&&((this.transactionIdentifierValue == rhs.transactionIdentifierValue)||((this.transactionIdentifierValue!= null)&&this.transactionIdentifierValue.equals(rhs.transactionIdentifierValue))))&&((this.additionalProperties == rhs.additionalProperties)||((this.additionalProperties!= null)&&this.additionalProperties.equals(rhs.additionalProperties))))&&((this.transactionIdentifierType == rhs.transactionIdentifierType)||((this.transactionIdentifierType!= null)&&this.transactionIdentifierType.equals(rhs.transactionIdentifierType))));
    }

}
