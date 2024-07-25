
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
 * X12 Control File Header Type Definition.
 * X12 Control File Header Type Definition.
 * 
 */
@JsonInclude(JsonInclude.Include.NON_NULL)
@JsonPropertyOrder({
    "x12TransactionSetEnvelope",
    "x12InterchangeControlEnvelope",
    "x12TrailerSegments",
    "x12FunctionalGroupControlEnvelope"
})
public class X12ControlFileHeaderTypeDefinition {

    /**
     * X12 Transaction Set Envelope Type Definition.
     * X12 Transaction Set Envelope Type Definition.
     * 
     */
    @JsonProperty("x12TransactionSetEnvelope")
    @JsonPropertyDescription("X12 Transaction Set Envelope Type Definition")
    private X12TransactionSetEnvelopeTypeDefinition x12TransactionSetEnvelope;
    /**
     * X12 Interchange Control Envelope Type Definition.
     * X12 Interchange Control Envelope Type Definition.
     * 
     */
    @JsonProperty("x12InterchangeControlEnvelope")
    @JsonPropertyDescription("X12 Interchange Control Envelope Type Definition")
    private X12InterchangeControlEnvelopeTypeDefinition x12InterchangeControlEnvelope;
    @JsonProperty("x12TrailerSegments")
    private List<X12TrailerSegmentsTypeDefinition> x12TrailerSegments = new ArrayList<X12TrailerSegmentsTypeDefinition>();
    /**
     * X12 Group Header Type Definition.
     * X12 Group Header Type Definition.
     * 
     */
    @JsonProperty("x12FunctionalGroupControlEnvelope")
    @JsonPropertyDescription("X12 Group Header Type Definition")
    private X12GroupHeaderTypeDefinition x12FunctionalGroupControlEnvelope;
    @JsonIgnore
    private Map<String, Object> additionalProperties = new HashMap<String, Object>();

    /**
     * X12 Transaction Set Envelope Type Definition.
     * X12 Transaction Set Envelope Type Definition.
     * 
     */
    @JsonProperty("x12TransactionSetEnvelope")
    public X12TransactionSetEnvelopeTypeDefinition getX12TransactionSetEnvelope() {
        return x12TransactionSetEnvelope;
    }

    /**
     * X12 Transaction Set Envelope Type Definition.
     * X12 Transaction Set Envelope Type Definition.
     * 
     */
    @JsonProperty("x12TransactionSetEnvelope")
    public void setX12TransactionSetEnvelope(X12TransactionSetEnvelopeTypeDefinition x12TransactionSetEnvelope) {
        this.x12TransactionSetEnvelope = x12TransactionSetEnvelope;
    }

    public X12ControlFileHeaderTypeDefinition withX12TransactionSetEnvelope(X12TransactionSetEnvelopeTypeDefinition x12TransactionSetEnvelope) {
        this.x12TransactionSetEnvelope = x12TransactionSetEnvelope;
        return this;
    }

    /**
     * X12 Interchange Control Envelope Type Definition.
     * X12 Interchange Control Envelope Type Definition.
     * 
     */
    @JsonProperty("x12InterchangeControlEnvelope")
    public X12InterchangeControlEnvelopeTypeDefinition getX12InterchangeControlEnvelope() {
        return x12InterchangeControlEnvelope;
    }

    /**
     * X12 Interchange Control Envelope Type Definition.
     * X12 Interchange Control Envelope Type Definition.
     * 
     */
    @JsonProperty("x12InterchangeControlEnvelope")
    public void setX12InterchangeControlEnvelope(X12InterchangeControlEnvelopeTypeDefinition x12InterchangeControlEnvelope) {
        this.x12InterchangeControlEnvelope = x12InterchangeControlEnvelope;
    }

    public X12ControlFileHeaderTypeDefinition withX12InterchangeControlEnvelope(X12InterchangeControlEnvelopeTypeDefinition x12InterchangeControlEnvelope) {
        this.x12InterchangeControlEnvelope = x12InterchangeControlEnvelope;
        return this;
    }

    @JsonProperty("x12TrailerSegments")
    public List<X12TrailerSegmentsTypeDefinition> getX12TrailerSegments() {
        return x12TrailerSegments;
    }

    @JsonProperty("x12TrailerSegments")
    public void setX12TrailerSegments(List<X12TrailerSegmentsTypeDefinition> x12TrailerSegments) {
        this.x12TrailerSegments = x12TrailerSegments;
    }

    public X12ControlFileHeaderTypeDefinition withX12TrailerSegments(List<X12TrailerSegmentsTypeDefinition> x12TrailerSegments) {
        this.x12TrailerSegments = x12TrailerSegments;
        return this;
    }

    /**
     * X12 Group Header Type Definition.
     * X12 Group Header Type Definition.
     * 
     */
    @JsonProperty("x12FunctionalGroupControlEnvelope")
    public X12GroupHeaderTypeDefinition getX12FunctionalGroupControlEnvelope() {
        return x12FunctionalGroupControlEnvelope;
    }

    /**
     * X12 Group Header Type Definition.
     * X12 Group Header Type Definition.
     * 
     */
    @JsonProperty("x12FunctionalGroupControlEnvelope")
    public void setX12FunctionalGroupControlEnvelope(X12GroupHeaderTypeDefinition x12FunctionalGroupControlEnvelope) {
        this.x12FunctionalGroupControlEnvelope = x12FunctionalGroupControlEnvelope;
    }

    public X12ControlFileHeaderTypeDefinition withX12FunctionalGroupControlEnvelope(X12GroupHeaderTypeDefinition x12FunctionalGroupControlEnvelope) {
        this.x12FunctionalGroupControlEnvelope = x12FunctionalGroupControlEnvelope;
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

    public X12ControlFileHeaderTypeDefinition withAdditionalProperty(String name, Object value) {
        this.additionalProperties.put(name, value);
        return this;
    }

    @Override
    public String toString() {
        StringBuilder sb = new StringBuilder();
        sb.append(X12ControlFileHeaderTypeDefinition.class.getName()).append('@').append(Integer.toHexString(System.identityHashCode(this))).append('[');
        sb.append("x12TransactionSetEnvelope");
        sb.append('=');
        sb.append(((this.x12TransactionSetEnvelope == null)?"<null>":this.x12TransactionSetEnvelope));
        sb.append(',');
        sb.append("x12InterchangeControlEnvelope");
        sb.append('=');
        sb.append(((this.x12InterchangeControlEnvelope == null)?"<null>":this.x12InterchangeControlEnvelope));
        sb.append(',');
        sb.append("x12TrailerSegments");
        sb.append('=');
        sb.append(((this.x12TrailerSegments == null)?"<null>":this.x12TrailerSegments));
        sb.append(',');
        sb.append("x12FunctionalGroupControlEnvelope");
        sb.append('=');
        sb.append(((this.x12FunctionalGroupControlEnvelope == null)?"<null>":this.x12FunctionalGroupControlEnvelope));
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
        result = ((result* 31)+((this.x12TransactionSetEnvelope == null)? 0 :this.x12TransactionSetEnvelope.hashCode()));
        result = ((result* 31)+((this.additionalProperties == null)? 0 :this.additionalProperties.hashCode()));
        result = ((result* 31)+((this.x12InterchangeControlEnvelope == null)? 0 :this.x12InterchangeControlEnvelope.hashCode()));
        result = ((result* 31)+((this.x12FunctionalGroupControlEnvelope == null)? 0 :this.x12FunctionalGroupControlEnvelope.hashCode()));
        result = ((result* 31)+((this.x12TrailerSegments == null)? 0 :this.x12TrailerSegments.hashCode()));
        return result;
    }

    @Override
    public boolean equals(Object other) {
        if (other == this) {
            return true;
        }
        if ((other instanceof X12ControlFileHeaderTypeDefinition) == false) {
            return false;
        }
        X12ControlFileHeaderTypeDefinition rhs = ((X12ControlFileHeaderTypeDefinition) other);
        return ((((((this.x12TransactionSetEnvelope == rhs.x12TransactionSetEnvelope)||((this.x12TransactionSetEnvelope!= null)&&this.x12TransactionSetEnvelope.equals(rhs.x12TransactionSetEnvelope)))&&((this.additionalProperties == rhs.additionalProperties)||((this.additionalProperties!= null)&&this.additionalProperties.equals(rhs.additionalProperties))))&&((this.x12InterchangeControlEnvelope == rhs.x12InterchangeControlEnvelope)||((this.x12InterchangeControlEnvelope!= null)&&this.x12InterchangeControlEnvelope.equals(rhs.x12InterchangeControlEnvelope))))&&((this.x12FunctionalGroupControlEnvelope == rhs.x12FunctionalGroupControlEnvelope)||((this.x12FunctionalGroupControlEnvelope!= null)&&this.x12FunctionalGroupControlEnvelope.equals(rhs.x12FunctionalGroupControlEnvelope))))&&((this.x12TrailerSegments == rhs.x12TrailerSegments)||((this.x12TrailerSegments!= null)&&this.x12TrailerSegments.equals(rhs.x12TrailerSegments))));
    }

}
