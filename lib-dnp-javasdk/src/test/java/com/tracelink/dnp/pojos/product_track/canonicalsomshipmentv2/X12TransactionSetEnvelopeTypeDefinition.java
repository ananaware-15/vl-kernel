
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
 * X12 Transaction Set Envelope Type Definition.
 * X12 Transaction Set Envelope Type Definition.
 * 
 */
@JsonInclude(JsonInclude.Include.NON_NULL)
@JsonPropertyOrder({
    "transactionSetControlNumber",
    "implementationConventionReference"
})
public class X12TransactionSetEnvelopeTypeDefinition {

    /**
     * Transaction Set Control Number.
     * Transaction Set Control Number.
     * 
     */
    @JsonProperty("transactionSetControlNumber")
    @JsonPropertyDescription("Transaction Set Control Number")
    private String transactionSetControlNumber;
    /**
     * Implementation Convention Reference.
     * Implementation Convention Reference.
     * 
     */
    @JsonProperty("implementationConventionReference")
    @JsonPropertyDescription("Implementation Convention Reference")
    private String implementationConventionReference;
    @JsonIgnore
    private Map<String, Object> additionalProperties = new HashMap<String, Object>();

    /**
     * Transaction Set Control Number.
     * Transaction Set Control Number.
     * 
     */
    @JsonProperty("transactionSetControlNumber")
    public String getTransactionSetControlNumber() {
        return transactionSetControlNumber;
    }

    /**
     * Transaction Set Control Number.
     * Transaction Set Control Number.
     * 
     */
    @JsonProperty("transactionSetControlNumber")
    public void setTransactionSetControlNumber(String transactionSetControlNumber) {
        this.transactionSetControlNumber = transactionSetControlNumber;
    }

    public X12TransactionSetEnvelopeTypeDefinition withTransactionSetControlNumber(String transactionSetControlNumber) {
        this.transactionSetControlNumber = transactionSetControlNumber;
        return this;
    }

    /**
     * Implementation Convention Reference.
     * Implementation Convention Reference.
     * 
     */
    @JsonProperty("implementationConventionReference")
    public String getImplementationConventionReference() {
        return implementationConventionReference;
    }

    /**
     * Implementation Convention Reference.
     * Implementation Convention Reference.
     * 
     */
    @JsonProperty("implementationConventionReference")
    public void setImplementationConventionReference(String implementationConventionReference) {
        this.implementationConventionReference = implementationConventionReference;
    }

    public X12TransactionSetEnvelopeTypeDefinition withImplementationConventionReference(String implementationConventionReference) {
        this.implementationConventionReference = implementationConventionReference;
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

    public X12TransactionSetEnvelopeTypeDefinition withAdditionalProperty(String name, Object value) {
        this.additionalProperties.put(name, value);
        return this;
    }

    @Override
    public String toString() {
        StringBuilder sb = new StringBuilder();
        sb.append(X12TransactionSetEnvelopeTypeDefinition.class.getName()).append('@').append(Integer.toHexString(System.identityHashCode(this))).append('[');
        sb.append("transactionSetControlNumber");
        sb.append('=');
        sb.append(((this.transactionSetControlNumber == null)?"<null>":this.transactionSetControlNumber));
        sb.append(',');
        sb.append("implementationConventionReference");
        sb.append('=');
        sb.append(((this.implementationConventionReference == null)?"<null>":this.implementationConventionReference));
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
        result = ((result* 31)+((this.transactionSetControlNumber == null)? 0 :this.transactionSetControlNumber.hashCode()));
        result = ((result* 31)+((this.implementationConventionReference == null)? 0 :this.implementationConventionReference.hashCode()));
        return result;
    }

    @Override
    public boolean equals(Object other) {
        if (other == this) {
            return true;
        }
        if ((other instanceof X12TransactionSetEnvelopeTypeDefinition) == false) {
            return false;
        }
        X12TransactionSetEnvelopeTypeDefinition rhs = ((X12TransactionSetEnvelopeTypeDefinition) other);
        return ((((this.additionalProperties == rhs.additionalProperties)||((this.additionalProperties!= null)&&this.additionalProperties.equals(rhs.additionalProperties)))&&((this.transactionSetControlNumber == rhs.transactionSetControlNumber)||((this.transactionSetControlNumber!= null)&&this.transactionSetControlNumber.equals(rhs.transactionSetControlNumber))))&&((this.implementationConventionReference == rhs.implementationConventionReference)||((this.implementationConventionReference!= null)&&this.implementationConventionReference.equals(rhs.implementationConventionReference))));
    }

}
