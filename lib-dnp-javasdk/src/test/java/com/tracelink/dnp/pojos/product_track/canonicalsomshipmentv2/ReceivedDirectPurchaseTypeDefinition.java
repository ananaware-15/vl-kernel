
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
 * Received Direct Purchase Type Definition.
 * Received Direct Purchase Type Definition.
 * 
 */
@JsonInclude(JsonInclude.Include.NON_NULL)
@JsonPropertyOrder({
    "isPurchaseQualifierEnabled",
    "previousReceivedIndirectPurchaseNumberlist",
    "receivedDirectPurchaseFromPreviousWholesaleDistributorStatement",
    "deliveryPurchaseQualifier"
})
public class ReceivedDirectPurchaseTypeDefinition {

    /**
     * Is Purchase Qualifier Enabled.
     * Is Purchase Qualifier Enabled.
     * 
     */
    @JsonProperty("isPurchaseQualifierEnabled")
    @JsonPropertyDescription("Is Purchase Qualifier Enabled")
    private Boolean isPurchaseQualifierEnabled;
    @JsonProperty("previousReceivedIndirectPurchaseNumberlist")
    private List<NamedSerialNumberListTypeDefinition> previousReceivedIndirectPurchaseNumberlist = new ArrayList<NamedSerialNumberListTypeDefinition>();
    /**
     * Received Direct Purchase From Previous Wholesale Distributor Statement.
     * Received Direct Purchase From Previous Wholesale Distributor Statement.
     * 
     */
    @JsonProperty("receivedDirectPurchaseFromPreviousWholesaleDistributorStatement")
    @JsonPropertyDescription("Received Direct Purchase From Previous Wholesale Distributor Statement")
    private String receivedDirectPurchaseFromPreviousWholesaleDistributorStatement;
    /**
     * Delivery Purchase Qualifier.
     * Delivery Purchase Qualifier.
     * 
     */
    @JsonProperty("deliveryPurchaseQualifier")
    @JsonPropertyDescription("Delivery Purchase Qualifier")
    private DirectPurchaseTypeDefinition.DeliveryPurchaseQualifier deliveryPurchaseQualifier;
    @JsonIgnore
    private Map<String, Object> additionalProperties = new HashMap<String, Object>();

    /**
     * Is Purchase Qualifier Enabled.
     * Is Purchase Qualifier Enabled.
     * 
     */
    @JsonProperty("isPurchaseQualifierEnabled")
    public Boolean getIsPurchaseQualifierEnabled() {
        return isPurchaseQualifierEnabled;
    }

    /**
     * Is Purchase Qualifier Enabled.
     * Is Purchase Qualifier Enabled.
     * 
     */
    @JsonProperty("isPurchaseQualifierEnabled")
    public void setIsPurchaseQualifierEnabled(Boolean isPurchaseQualifierEnabled) {
        this.isPurchaseQualifierEnabled = isPurchaseQualifierEnabled;
    }

    public ReceivedDirectPurchaseTypeDefinition withIsPurchaseQualifierEnabled(Boolean isPurchaseQualifierEnabled) {
        this.isPurchaseQualifierEnabled = isPurchaseQualifierEnabled;
        return this;
    }

    @JsonProperty("previousReceivedIndirectPurchaseNumberlist")
    public List<NamedSerialNumberListTypeDefinition> getPreviousReceivedIndirectPurchaseNumberlist() {
        return previousReceivedIndirectPurchaseNumberlist;
    }

    @JsonProperty("previousReceivedIndirectPurchaseNumberlist")
    public void setPreviousReceivedIndirectPurchaseNumberlist(List<NamedSerialNumberListTypeDefinition> previousReceivedIndirectPurchaseNumberlist) {
        this.previousReceivedIndirectPurchaseNumberlist = previousReceivedIndirectPurchaseNumberlist;
    }

    public ReceivedDirectPurchaseTypeDefinition withPreviousReceivedIndirectPurchaseNumberlist(List<NamedSerialNumberListTypeDefinition> previousReceivedIndirectPurchaseNumberlist) {
        this.previousReceivedIndirectPurchaseNumberlist = previousReceivedIndirectPurchaseNumberlist;
        return this;
    }

    /**
     * Received Direct Purchase From Previous Wholesale Distributor Statement.
     * Received Direct Purchase From Previous Wholesale Distributor Statement.
     * 
     */
    @JsonProperty("receivedDirectPurchaseFromPreviousWholesaleDistributorStatement")
    public String getReceivedDirectPurchaseFromPreviousWholesaleDistributorStatement() {
        return receivedDirectPurchaseFromPreviousWholesaleDistributorStatement;
    }

    /**
     * Received Direct Purchase From Previous Wholesale Distributor Statement.
     * Received Direct Purchase From Previous Wholesale Distributor Statement.
     * 
     */
    @JsonProperty("receivedDirectPurchaseFromPreviousWholesaleDistributorStatement")
    public void setReceivedDirectPurchaseFromPreviousWholesaleDistributorStatement(String receivedDirectPurchaseFromPreviousWholesaleDistributorStatement) {
        this.receivedDirectPurchaseFromPreviousWholesaleDistributorStatement = receivedDirectPurchaseFromPreviousWholesaleDistributorStatement;
    }

    public ReceivedDirectPurchaseTypeDefinition withReceivedDirectPurchaseFromPreviousWholesaleDistributorStatement(String receivedDirectPurchaseFromPreviousWholesaleDistributorStatement) {
        this.receivedDirectPurchaseFromPreviousWholesaleDistributorStatement = receivedDirectPurchaseFromPreviousWholesaleDistributorStatement;
        return this;
    }

    /**
     * Delivery Purchase Qualifier.
     * Delivery Purchase Qualifier.
     * 
     */
    @JsonProperty("deliveryPurchaseQualifier")
    public DirectPurchaseTypeDefinition.DeliveryPurchaseQualifier getDeliveryPurchaseQualifier() {
        return deliveryPurchaseQualifier;
    }

    /**
     * Delivery Purchase Qualifier.
     * Delivery Purchase Qualifier.
     * 
     */
    @JsonProperty("deliveryPurchaseQualifier")
    public void setDeliveryPurchaseQualifier(DirectPurchaseTypeDefinition.DeliveryPurchaseQualifier deliveryPurchaseQualifier) {
        this.deliveryPurchaseQualifier = deliveryPurchaseQualifier;
    }

    public ReceivedDirectPurchaseTypeDefinition withDeliveryPurchaseQualifier(DirectPurchaseTypeDefinition.DeliveryPurchaseQualifier deliveryPurchaseQualifier) {
        this.deliveryPurchaseQualifier = deliveryPurchaseQualifier;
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

    public ReceivedDirectPurchaseTypeDefinition withAdditionalProperty(String name, Object value) {
        this.additionalProperties.put(name, value);
        return this;
    }

    @Override
    public String toString() {
        StringBuilder sb = new StringBuilder();
        sb.append(ReceivedDirectPurchaseTypeDefinition.class.getName()).append('@').append(Integer.toHexString(System.identityHashCode(this))).append('[');
        sb.append("isPurchaseQualifierEnabled");
        sb.append('=');
        sb.append(((this.isPurchaseQualifierEnabled == null)?"<null>":this.isPurchaseQualifierEnabled));
        sb.append(',');
        sb.append("previousReceivedIndirectPurchaseNumberlist");
        sb.append('=');
        sb.append(((this.previousReceivedIndirectPurchaseNumberlist == null)?"<null>":this.previousReceivedIndirectPurchaseNumberlist));
        sb.append(',');
        sb.append("receivedDirectPurchaseFromPreviousWholesaleDistributorStatement");
        sb.append('=');
        sb.append(((this.receivedDirectPurchaseFromPreviousWholesaleDistributorStatement == null)?"<null>":this.receivedDirectPurchaseFromPreviousWholesaleDistributorStatement));
        sb.append(',');
        sb.append("deliveryPurchaseQualifier");
        sb.append('=');
        sb.append(((this.deliveryPurchaseQualifier == null)?"<null>":this.deliveryPurchaseQualifier));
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
        result = ((result* 31)+((this.isPurchaseQualifierEnabled == null)? 0 :this.isPurchaseQualifierEnabled.hashCode()));
        result = ((result* 31)+((this.previousReceivedIndirectPurchaseNumberlist == null)? 0 :this.previousReceivedIndirectPurchaseNumberlist.hashCode()));
        result = ((result* 31)+((this.receivedDirectPurchaseFromPreviousWholesaleDistributorStatement == null)? 0 :this.receivedDirectPurchaseFromPreviousWholesaleDistributorStatement.hashCode()));
        result = ((result* 31)+((this.deliveryPurchaseQualifier == null)? 0 :this.deliveryPurchaseQualifier.hashCode()));
        return result;
    }

    @Override
    public boolean equals(Object other) {
        if (other == this) {
            return true;
        }
        if ((other instanceof ReceivedDirectPurchaseTypeDefinition) == false) {
            return false;
        }
        ReceivedDirectPurchaseTypeDefinition rhs = ((ReceivedDirectPurchaseTypeDefinition) other);
        return ((((((this.additionalProperties == rhs.additionalProperties)||((this.additionalProperties!= null)&&this.additionalProperties.equals(rhs.additionalProperties)))&&((this.isPurchaseQualifierEnabled == rhs.isPurchaseQualifierEnabled)||((this.isPurchaseQualifierEnabled!= null)&&this.isPurchaseQualifierEnabled.equals(rhs.isPurchaseQualifierEnabled))))&&((this.previousReceivedIndirectPurchaseNumberlist == rhs.previousReceivedIndirectPurchaseNumberlist)||((this.previousReceivedIndirectPurchaseNumberlist!= null)&&this.previousReceivedIndirectPurchaseNumberlist.equals(rhs.previousReceivedIndirectPurchaseNumberlist))))&&((this.receivedDirectPurchaseFromPreviousWholesaleDistributorStatement == rhs.receivedDirectPurchaseFromPreviousWholesaleDistributorStatement)||((this.receivedDirectPurchaseFromPreviousWholesaleDistributorStatement!= null)&&this.receivedDirectPurchaseFromPreviousWholesaleDistributorStatement.equals(rhs.receivedDirectPurchaseFromPreviousWholesaleDistributorStatement))))&&((this.deliveryPurchaseQualifier == rhs.deliveryPurchaseQualifier)||((this.deliveryPurchaseQualifier!= null)&&this.deliveryPurchaseQualifier.equals(rhs.deliveryPurchaseQualifier))));
    }

}
