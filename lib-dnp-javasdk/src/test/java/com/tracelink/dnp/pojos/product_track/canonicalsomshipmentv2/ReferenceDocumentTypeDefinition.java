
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
 * Reference Document Type Definition.
 * Reference Document Type Definition.
 * 
 */
@JsonInclude(JsonInclude.Include.NON_NULL)
@JsonPropertyOrder({
    "purchaseOrderNumber",
    "referenceIdentifier",
    "workOrderNumber",
    "purchaseOrderLineNumber"
})
public class ReferenceDocumentTypeDefinition {

    /**
     * Purchase Order Number.
     * Purchase Order Number.
     * 
     */
    @JsonProperty("purchaseOrderNumber")
    @JsonPropertyDescription("Purchase Order Number")
    private String purchaseOrderNumber;
    /**
     * Reference Identifier.
     * Reference Identifier.
     * 
     */
    @JsonProperty("referenceIdentifier")
    @JsonPropertyDescription("Reference Identifier")
    private String referenceIdentifier;
    /**
     * Work Order Number.
     * Work Order Number.
     * 
     */
    @JsonProperty("workOrderNumber")
    @JsonPropertyDescription("Work Order Number")
    private String workOrderNumber;
    /**
     * Purchase Order Line Number.
     * Purchase Order Line Number.
     * 
     */
    @JsonProperty("purchaseOrderLineNumber")
    @JsonPropertyDescription("Purchase Order Line Number")
    private String purchaseOrderLineNumber;
    @JsonIgnore
    private Map<String, Object> additionalProperties = new HashMap<String, Object>();

    /**
     * Purchase Order Number.
     * Purchase Order Number.
     * 
     */
    @JsonProperty("purchaseOrderNumber")
    public String getPurchaseOrderNumber() {
        return purchaseOrderNumber;
    }

    /**
     * Purchase Order Number.
     * Purchase Order Number.
     * 
     */
    @JsonProperty("purchaseOrderNumber")
    public void setPurchaseOrderNumber(String purchaseOrderNumber) {
        this.purchaseOrderNumber = purchaseOrderNumber;
    }

    public ReferenceDocumentTypeDefinition withPurchaseOrderNumber(String purchaseOrderNumber) {
        this.purchaseOrderNumber = purchaseOrderNumber;
        return this;
    }

    /**
     * Reference Identifier.
     * Reference Identifier.
     * 
     */
    @JsonProperty("referenceIdentifier")
    public String getReferenceIdentifier() {
        return referenceIdentifier;
    }

    /**
     * Reference Identifier.
     * Reference Identifier.
     * 
     */
    @JsonProperty("referenceIdentifier")
    public void setReferenceIdentifier(String referenceIdentifier) {
        this.referenceIdentifier = referenceIdentifier;
    }

    public ReferenceDocumentTypeDefinition withReferenceIdentifier(String referenceIdentifier) {
        this.referenceIdentifier = referenceIdentifier;
        return this;
    }

    /**
     * Work Order Number.
     * Work Order Number.
     * 
     */
    @JsonProperty("workOrderNumber")
    public String getWorkOrderNumber() {
        return workOrderNumber;
    }

    /**
     * Work Order Number.
     * Work Order Number.
     * 
     */
    @JsonProperty("workOrderNumber")
    public void setWorkOrderNumber(String workOrderNumber) {
        this.workOrderNumber = workOrderNumber;
    }

    public ReferenceDocumentTypeDefinition withWorkOrderNumber(String workOrderNumber) {
        this.workOrderNumber = workOrderNumber;
        return this;
    }

    /**
     * Purchase Order Line Number.
     * Purchase Order Line Number.
     * 
     */
    @JsonProperty("purchaseOrderLineNumber")
    public String getPurchaseOrderLineNumber() {
        return purchaseOrderLineNumber;
    }

    /**
     * Purchase Order Line Number.
     * Purchase Order Line Number.
     * 
     */
    @JsonProperty("purchaseOrderLineNumber")
    public void setPurchaseOrderLineNumber(String purchaseOrderLineNumber) {
        this.purchaseOrderLineNumber = purchaseOrderLineNumber;
    }

    public ReferenceDocumentTypeDefinition withPurchaseOrderLineNumber(String purchaseOrderLineNumber) {
        this.purchaseOrderLineNumber = purchaseOrderLineNumber;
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

    public ReferenceDocumentTypeDefinition withAdditionalProperty(String name, Object value) {
        this.additionalProperties.put(name, value);
        return this;
    }

    @Override
    public String toString() {
        StringBuilder sb = new StringBuilder();
        sb.append(ReferenceDocumentTypeDefinition.class.getName()).append('@').append(Integer.toHexString(System.identityHashCode(this))).append('[');
        sb.append("purchaseOrderNumber");
        sb.append('=');
        sb.append(((this.purchaseOrderNumber == null)?"<null>":this.purchaseOrderNumber));
        sb.append(',');
        sb.append("referenceIdentifier");
        sb.append('=');
        sb.append(((this.referenceIdentifier == null)?"<null>":this.referenceIdentifier));
        sb.append(',');
        sb.append("workOrderNumber");
        sb.append('=');
        sb.append(((this.workOrderNumber == null)?"<null>":this.workOrderNumber));
        sb.append(',');
        sb.append("purchaseOrderLineNumber");
        sb.append('=');
        sb.append(((this.purchaseOrderLineNumber == null)?"<null>":this.purchaseOrderLineNumber));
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
        result = ((result* 31)+((this.workOrderNumber == null)? 0 :this.workOrderNumber.hashCode()));
        result = ((result* 31)+((this.additionalProperties == null)? 0 :this.additionalProperties.hashCode()));
        result = ((result* 31)+((this.purchaseOrderLineNumber == null)? 0 :this.purchaseOrderLineNumber.hashCode()));
        result = ((result* 31)+((this.purchaseOrderNumber == null)? 0 :this.purchaseOrderNumber.hashCode()));
        result = ((result* 31)+((this.referenceIdentifier == null)? 0 :this.referenceIdentifier.hashCode()));
        return result;
    }

    @Override
    public boolean equals(Object other) {
        if (other == this) {
            return true;
        }
        if ((other instanceof ReferenceDocumentTypeDefinition) == false) {
            return false;
        }
        ReferenceDocumentTypeDefinition rhs = ((ReferenceDocumentTypeDefinition) other);
        return ((((((this.workOrderNumber == rhs.workOrderNumber)||((this.workOrderNumber!= null)&&this.workOrderNumber.equals(rhs.workOrderNumber)))&&((this.additionalProperties == rhs.additionalProperties)||((this.additionalProperties!= null)&&this.additionalProperties.equals(rhs.additionalProperties))))&&((this.purchaseOrderLineNumber == rhs.purchaseOrderLineNumber)||((this.purchaseOrderLineNumber!= null)&&this.purchaseOrderLineNumber.equals(rhs.purchaseOrderLineNumber))))&&((this.purchaseOrderNumber == rhs.purchaseOrderNumber)||((this.purchaseOrderNumber!= null)&&this.purchaseOrderNumber.equals(rhs.purchaseOrderNumber))))&&((this.referenceIdentifier == rhs.referenceIdentifier)||((this.referenceIdentifier!= null)&&this.referenceIdentifier.equals(rhs.referenceIdentifier))));
    }

}
