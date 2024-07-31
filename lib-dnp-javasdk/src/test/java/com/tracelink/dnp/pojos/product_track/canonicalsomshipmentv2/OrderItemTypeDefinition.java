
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
 * Order Item Type Definition.
 * Order Item Type Definition.
 * 
 */
@JsonInclude(JsonInclude.Include.NON_NULL)
@JsonPropertyOrder({
    "unitPrice",
    "valueAddedTax",
    "orderItemNumber",
    "shippedQuantity",
    "grossPrice",
    "lotNumber",
    "packagingCode",
    "internalMaterialCode",
    "transactionIdentifierList",
    "expirationDate"
})
public class OrderItemTypeDefinition {

    /**
     * Price Type Definition.
     * Price Type Definition.
     * 
     */
    @JsonProperty("unitPrice")
    @JsonPropertyDescription("Price Type Definition")
    private PriceTypeDefinition unitPrice;
    /**
     * Price Type Definition.
     * Price Type Definition.
     * 
     */
    @JsonProperty("valueAddedTax")
    @JsonPropertyDescription("Price Type Definition")
    private PriceTypeDefinition valueAddedTax;
    /**
     * Order Item Number.
     * Order Item Number.
     * 
     */
    @JsonProperty("orderItemNumber")
    @JsonPropertyDescription("Order Item Number")
    private String orderItemNumber;
    /**
     * Shipped Quantity.
     * Shipped Quantity.
     * 
     */
    @JsonProperty("shippedQuantity")
    @JsonPropertyDescription("Shipped Quantity")
    private Float shippedQuantity;
    /**
     * Price Type Definition.
     * Price Type Definition.
     * 
     */
    @JsonProperty("grossPrice")
    @JsonPropertyDescription("Price Type Definition")
    private PriceTypeDefinition grossPrice;
    /**
     * lotNumber.
     * lotNumber.
     * 
     */
    @JsonProperty("lotNumber")
    @JsonPropertyDescription("lotNumber")
    private String lotNumber;
    /**
     * Packaging Code Type Definition.
     * Packaging Code Type Definition.
     * 
     */
    @JsonProperty("packagingCode")
    @JsonPropertyDescription("Packaging Code Type Definition")
    private PackagingCodeTypeDefinition packagingCode;
    /**
     * Internal Material Code.
     * Internal Material Code.
     * 
     */
    @JsonProperty("internalMaterialCode")
    @JsonPropertyDescription("Internal Material Code")
    private String internalMaterialCode;
    @JsonProperty("transactionIdentifierList")
    private List<BizTransactionTypeDefinition> transactionIdentifierList = new ArrayList<BizTransactionTypeDefinition>();
    /**
     * ExpirationDate.
     * ExpirationDate.
     * 
     */
    @JsonProperty("expirationDate")
    @JsonPropertyDescription("ExpirationDate")
    private String expirationDate;
    @JsonIgnore
    private Map<String, Object> additionalProperties = new HashMap<String, Object>();

    /**
     * Price Type Definition.
     * Price Type Definition.
     * 
     */
    @JsonProperty("unitPrice")
    public PriceTypeDefinition getUnitPrice() {
        return unitPrice;
    }

    /**
     * Price Type Definition.
     * Price Type Definition.
     * 
     */
    @JsonProperty("unitPrice")
    public void setUnitPrice(PriceTypeDefinition unitPrice) {
        this.unitPrice = unitPrice;
    }

    public OrderItemTypeDefinition withUnitPrice(PriceTypeDefinition unitPrice) {
        this.unitPrice = unitPrice;
        return this;
    }

    /**
     * Price Type Definition.
     * Price Type Definition.
     * 
     */
    @JsonProperty("valueAddedTax")
    public PriceTypeDefinition getValueAddedTax() {
        return valueAddedTax;
    }

    /**
     * Price Type Definition.
     * Price Type Definition.
     * 
     */
    @JsonProperty("valueAddedTax")
    public void setValueAddedTax(PriceTypeDefinition valueAddedTax) {
        this.valueAddedTax = valueAddedTax;
    }

    public OrderItemTypeDefinition withValueAddedTax(PriceTypeDefinition valueAddedTax) {
        this.valueAddedTax = valueAddedTax;
        return this;
    }

    /**
     * Order Item Number.
     * Order Item Number.
     * 
     */
    @JsonProperty("orderItemNumber")
    public String getOrderItemNumber() {
        return orderItemNumber;
    }

    /**
     * Order Item Number.
     * Order Item Number.
     * 
     */
    @JsonProperty("orderItemNumber")
    public void setOrderItemNumber(String orderItemNumber) {
        this.orderItemNumber = orderItemNumber;
    }

    public OrderItemTypeDefinition withOrderItemNumber(String orderItemNumber) {
        this.orderItemNumber = orderItemNumber;
        return this;
    }

    /**
     * Shipped Quantity.
     * Shipped Quantity.
     * 
     */
    @JsonProperty("shippedQuantity")
    public Float getShippedQuantity() {
        return shippedQuantity;
    }

    /**
     * Shipped Quantity.
     * Shipped Quantity.
     * 
     */
    @JsonProperty("shippedQuantity")
    public void setShippedQuantity(Float shippedQuantity) {
        this.shippedQuantity = shippedQuantity;
    }

    public OrderItemTypeDefinition withShippedQuantity(Float shippedQuantity) {
        this.shippedQuantity = shippedQuantity;
        return this;
    }

    /**
     * Price Type Definition.
     * Price Type Definition.
     * 
     */
    @JsonProperty("grossPrice")
    public PriceTypeDefinition getGrossPrice() {
        return grossPrice;
    }

    /**
     * Price Type Definition.
     * Price Type Definition.
     * 
     */
    @JsonProperty("grossPrice")
    public void setGrossPrice(PriceTypeDefinition grossPrice) {
        this.grossPrice = grossPrice;
    }

    public OrderItemTypeDefinition withGrossPrice(PriceTypeDefinition grossPrice) {
        this.grossPrice = grossPrice;
        return this;
    }

    /**
     * lotNumber.
     * lotNumber.
     * 
     */
    @JsonProperty("lotNumber")
    public String getLotNumber() {
        return lotNumber;
    }

    /**
     * lotNumber.
     * lotNumber.
     * 
     */
    @JsonProperty("lotNumber")
    public void setLotNumber(String lotNumber) {
        this.lotNumber = lotNumber;
    }

    public OrderItemTypeDefinition withLotNumber(String lotNumber) {
        this.lotNumber = lotNumber;
        return this;
    }

    /**
     * Packaging Code Type Definition.
     * Packaging Code Type Definition.
     * 
     */
    @JsonProperty("packagingCode")
    public PackagingCodeTypeDefinition getPackagingCode() {
        return packagingCode;
    }

    /**
     * Packaging Code Type Definition.
     * Packaging Code Type Definition.
     * 
     */
    @JsonProperty("packagingCode")
    public void setPackagingCode(PackagingCodeTypeDefinition packagingCode) {
        this.packagingCode = packagingCode;
    }

    public OrderItemTypeDefinition withPackagingCode(PackagingCodeTypeDefinition packagingCode) {
        this.packagingCode = packagingCode;
        return this;
    }

    /**
     * Internal Material Code.
     * Internal Material Code.
     * 
     */
    @JsonProperty("internalMaterialCode")
    public String getInternalMaterialCode() {
        return internalMaterialCode;
    }

    /**
     * Internal Material Code.
     * Internal Material Code.
     * 
     */
    @JsonProperty("internalMaterialCode")
    public void setInternalMaterialCode(String internalMaterialCode) {
        this.internalMaterialCode = internalMaterialCode;
    }

    public OrderItemTypeDefinition withInternalMaterialCode(String internalMaterialCode) {
        this.internalMaterialCode = internalMaterialCode;
        return this;
    }

    @JsonProperty("transactionIdentifierList")
    public List<BizTransactionTypeDefinition> getTransactionIdentifierList() {
        return transactionIdentifierList;
    }

    @JsonProperty("transactionIdentifierList")
    public void setTransactionIdentifierList(List<BizTransactionTypeDefinition> transactionIdentifierList) {
        this.transactionIdentifierList = transactionIdentifierList;
    }

    public OrderItemTypeDefinition withTransactionIdentifierList(List<BizTransactionTypeDefinition> transactionIdentifierList) {
        this.transactionIdentifierList = transactionIdentifierList;
        return this;
    }

    /**
     * ExpirationDate.
     * ExpirationDate.
     * 
     */
    @JsonProperty("expirationDate")
    public String getExpirationDate() {
        return expirationDate;
    }

    /**
     * ExpirationDate.
     * ExpirationDate.
     * 
     */
    @JsonProperty("expirationDate")
    public void setExpirationDate(String expirationDate) {
        this.expirationDate = expirationDate;
    }

    public OrderItemTypeDefinition withExpirationDate(String expirationDate) {
        this.expirationDate = expirationDate;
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

    public OrderItemTypeDefinition withAdditionalProperty(String name, Object value) {
        this.additionalProperties.put(name, value);
        return this;
    }

    @Override
    public String toString() {
        StringBuilder sb = new StringBuilder();
        sb.append(OrderItemTypeDefinition.class.getName()).append('@').append(Integer.toHexString(System.identityHashCode(this))).append('[');
        sb.append("unitPrice");
        sb.append('=');
        sb.append(((this.unitPrice == null)?"<null>":this.unitPrice));
        sb.append(',');
        sb.append("valueAddedTax");
        sb.append('=');
        sb.append(((this.valueAddedTax == null)?"<null>":this.valueAddedTax));
        sb.append(',');
        sb.append("orderItemNumber");
        sb.append('=');
        sb.append(((this.orderItemNumber == null)?"<null>":this.orderItemNumber));
        sb.append(',');
        sb.append("shippedQuantity");
        sb.append('=');
        sb.append(((this.shippedQuantity == null)?"<null>":this.shippedQuantity));
        sb.append(',');
        sb.append("grossPrice");
        sb.append('=');
        sb.append(((this.grossPrice == null)?"<null>":this.grossPrice));
        sb.append(',');
        sb.append("lotNumber");
        sb.append('=');
        sb.append(((this.lotNumber == null)?"<null>":this.lotNumber));
        sb.append(',');
        sb.append("packagingCode");
        sb.append('=');
        sb.append(((this.packagingCode == null)?"<null>":this.packagingCode));
        sb.append(',');
        sb.append("internalMaterialCode");
        sb.append('=');
        sb.append(((this.internalMaterialCode == null)?"<null>":this.internalMaterialCode));
        sb.append(',');
        sb.append("transactionIdentifierList");
        sb.append('=');
        sb.append(((this.transactionIdentifierList == null)?"<null>":this.transactionIdentifierList));
        sb.append(',');
        sb.append("expirationDate");
        sb.append('=');
        sb.append(((this.expirationDate == null)?"<null>":this.expirationDate));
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
        result = ((result* 31)+((this.unitPrice == null)? 0 :this.unitPrice.hashCode()));
        result = ((result* 31)+((this.valueAddedTax == null)? 0 :this.valueAddedTax.hashCode()));
        result = ((result* 31)+((this.orderItemNumber == null)? 0 :this.orderItemNumber.hashCode()));
        result = ((result* 31)+((this.shippedQuantity == null)? 0 :this.shippedQuantity.hashCode()));
        result = ((result* 31)+((this.grossPrice == null)? 0 :this.grossPrice.hashCode()));
        result = ((result* 31)+((this.lotNumber == null)? 0 :this.lotNumber.hashCode()));
        result = ((result* 31)+((this.additionalProperties == null)? 0 :this.additionalProperties.hashCode()));
        result = ((result* 31)+((this.packagingCode == null)? 0 :this.packagingCode.hashCode()));
        result = ((result* 31)+((this.internalMaterialCode == null)? 0 :this.internalMaterialCode.hashCode()));
        result = ((result* 31)+((this.transactionIdentifierList == null)? 0 :this.transactionIdentifierList.hashCode()));
        result = ((result* 31)+((this.expirationDate == null)? 0 :this.expirationDate.hashCode()));
        return result;
    }

    @Override
    public boolean equals(Object other) {
        if (other == this) {
            return true;
        }
        if ((other instanceof OrderItemTypeDefinition) == false) {
            return false;
        }
        OrderItemTypeDefinition rhs = ((OrderItemTypeDefinition) other);
        return ((((((((((((this.unitPrice == rhs.unitPrice)||((this.unitPrice!= null)&&this.unitPrice.equals(rhs.unitPrice)))&&((this.valueAddedTax == rhs.valueAddedTax)||((this.valueAddedTax!= null)&&this.valueAddedTax.equals(rhs.valueAddedTax))))&&((this.orderItemNumber == rhs.orderItemNumber)||((this.orderItemNumber!= null)&&this.orderItemNumber.equals(rhs.orderItemNumber))))&&((this.shippedQuantity == rhs.shippedQuantity)||((this.shippedQuantity!= null)&&this.shippedQuantity.equals(rhs.shippedQuantity))))&&((this.grossPrice == rhs.grossPrice)||((this.grossPrice!= null)&&this.grossPrice.equals(rhs.grossPrice))))&&((this.lotNumber == rhs.lotNumber)||((this.lotNumber!= null)&&this.lotNumber.equals(rhs.lotNumber))))&&((this.additionalProperties == rhs.additionalProperties)||((this.additionalProperties!= null)&&this.additionalProperties.equals(rhs.additionalProperties))))&&((this.packagingCode == rhs.packagingCode)||((this.packagingCode!= null)&&this.packagingCode.equals(rhs.packagingCode))))&&((this.internalMaterialCode == rhs.internalMaterialCode)||((this.internalMaterialCode!= null)&&this.internalMaterialCode.equals(rhs.internalMaterialCode))))&&((this.transactionIdentifierList == rhs.transactionIdentifierList)||((this.transactionIdentifierList!= null)&&this.transactionIdentifierList.equals(rhs.transactionIdentifierList))))&&((this.expirationDate == rhs.expirationDate)||((this.expirationDate!= null)&&this.expirationDate.equals(rhs.expirationDate))));
    }

}
