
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
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;


/**
 * Direct Purchase Type Definition.
 * Direct Purchase Type Definition.
 * 
 */
@JsonInclude(JsonInclude.Include.NON_NULL)
@JsonPropertyOrder({
    "indirectPurchaseNumberlist",
    "isPurchaseQualifierEnabled",
    "directPurchaseStatement",
    "directPurchaseNumberlist",
    "deliveryPurchaseQualifier"
})
public class DirectPurchaseTypeDefinition {

    @JsonProperty("indirectPurchaseNumberlist")
    private List<NamedSerialNumberListTypeDefinition> indirectPurchaseNumberlist = new ArrayList<NamedSerialNumberListTypeDefinition>();
    /**
     * Is Purchase Qualifier Enabled.
     * Is Purchase Qualifier Enabled.
     * 
     */
    @JsonProperty("isPurchaseQualifierEnabled")
    @JsonPropertyDescription("Is Purchase Qualifier Enabled")
    private Boolean isPurchaseQualifierEnabled;
    /**
     * Direct Purchase Statement.
     * Direct Purchase Statement.
     * 
     */
    @JsonProperty("directPurchaseStatement")
    @JsonPropertyDescription("Direct Purchase Statement")
    private String directPurchaseStatement;
    @JsonProperty("directPurchaseNumberlist")
    private List<NamedSerialNumberListTypeDefinition> directPurchaseNumberlist = new ArrayList<NamedSerialNumberListTypeDefinition>();
    /**
     * Delivery Purchase Qualifier.
     * Delivery Purchase Qualifier.
     * 
     */
    @JsonProperty("deliveryPurchaseQualifier")
    @JsonPropertyDescription("Delivery Purchase Qualifier")
    private DeliveryPurchaseQualifier deliveryPurchaseQualifier;
    @JsonIgnore
    private Map<String, Object> additionalProperties = new HashMap<String, Object>();

    @JsonProperty("indirectPurchaseNumberlist")
    public List<NamedSerialNumberListTypeDefinition> getIndirectPurchaseNumberlist() {
        return indirectPurchaseNumberlist;
    }

    @JsonProperty("indirectPurchaseNumberlist")
    public void setIndirectPurchaseNumberlist(List<NamedSerialNumberListTypeDefinition> indirectPurchaseNumberlist) {
        this.indirectPurchaseNumberlist = indirectPurchaseNumberlist;
    }

    public DirectPurchaseTypeDefinition withIndirectPurchaseNumberlist(List<NamedSerialNumberListTypeDefinition> indirectPurchaseNumberlist) {
        this.indirectPurchaseNumberlist = indirectPurchaseNumberlist;
        return this;
    }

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

    public DirectPurchaseTypeDefinition withIsPurchaseQualifierEnabled(Boolean isPurchaseQualifierEnabled) {
        this.isPurchaseQualifierEnabled = isPurchaseQualifierEnabled;
        return this;
    }

    /**
     * Direct Purchase Statement.
     * Direct Purchase Statement.
     * 
     */
    @JsonProperty("directPurchaseStatement")
    public String getDirectPurchaseStatement() {
        return directPurchaseStatement;
    }

    /**
     * Direct Purchase Statement.
     * Direct Purchase Statement.
     * 
     */
    @JsonProperty("directPurchaseStatement")
    public void setDirectPurchaseStatement(String directPurchaseStatement) {
        this.directPurchaseStatement = directPurchaseStatement;
    }

    public DirectPurchaseTypeDefinition withDirectPurchaseStatement(String directPurchaseStatement) {
        this.directPurchaseStatement = directPurchaseStatement;
        return this;
    }

    @JsonProperty("directPurchaseNumberlist")
    public List<NamedSerialNumberListTypeDefinition> getDirectPurchaseNumberlist() {
        return directPurchaseNumberlist;
    }

    @JsonProperty("directPurchaseNumberlist")
    public void setDirectPurchaseNumberlist(List<NamedSerialNumberListTypeDefinition> directPurchaseNumberlist) {
        this.directPurchaseNumberlist = directPurchaseNumberlist;
    }

    public DirectPurchaseTypeDefinition withDirectPurchaseNumberlist(List<NamedSerialNumberListTypeDefinition> directPurchaseNumberlist) {
        this.directPurchaseNumberlist = directPurchaseNumberlist;
        return this;
    }

    /**
     * Delivery Purchase Qualifier.
     * Delivery Purchase Qualifier.
     * 
     */
    @JsonProperty("deliveryPurchaseQualifier")
    public DeliveryPurchaseQualifier getDeliveryPurchaseQualifier() {
        return deliveryPurchaseQualifier;
    }

    /**
     * Delivery Purchase Qualifier.
     * Delivery Purchase Qualifier.
     * 
     */
    @JsonProperty("deliveryPurchaseQualifier")
    public void setDeliveryPurchaseQualifier(DeliveryPurchaseQualifier deliveryPurchaseQualifier) {
        this.deliveryPurchaseQualifier = deliveryPurchaseQualifier;
    }

    public DirectPurchaseTypeDefinition withDeliveryPurchaseQualifier(DeliveryPurchaseQualifier deliveryPurchaseQualifier) {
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

    public DirectPurchaseTypeDefinition withAdditionalProperty(String name, Object value) {
        this.additionalProperties.put(name, value);
        return this;
    }

    @Override
    public String toString() {
        StringBuilder sb = new StringBuilder();
        sb.append(DirectPurchaseTypeDefinition.class.getName()).append('@').append(Integer.toHexString(System.identityHashCode(this))).append('[');
        sb.append("indirectPurchaseNumberlist");
        sb.append('=');
        sb.append(((this.indirectPurchaseNumberlist == null)?"<null>":this.indirectPurchaseNumberlist));
        sb.append(',');
        sb.append("isPurchaseQualifierEnabled");
        sb.append('=');
        sb.append(((this.isPurchaseQualifierEnabled == null)?"<null>":this.isPurchaseQualifierEnabled));
        sb.append(',');
        sb.append("directPurchaseStatement");
        sb.append('=');
        sb.append(((this.directPurchaseStatement == null)?"<null>":this.directPurchaseStatement));
        sb.append(',');
        sb.append("directPurchaseNumberlist");
        sb.append('=');
        sb.append(((this.directPurchaseNumberlist == null)?"<null>":this.directPurchaseNumberlist));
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
        result = ((result* 31)+((this.indirectPurchaseNumberlist == null)? 0 :this.indirectPurchaseNumberlist.hashCode()));
        result = ((result* 31)+((this.isPurchaseQualifierEnabled == null)? 0 :this.isPurchaseQualifierEnabled.hashCode()));
        result = ((result* 31)+((this.directPurchaseStatement == null)? 0 :this.directPurchaseStatement.hashCode()));
        result = ((result* 31)+((this.additionalProperties == null)? 0 :this.additionalProperties.hashCode()));
        result = ((result* 31)+((this.directPurchaseNumberlist == null)? 0 :this.directPurchaseNumberlist.hashCode()));
        result = ((result* 31)+((this.deliveryPurchaseQualifier == null)? 0 :this.deliveryPurchaseQualifier.hashCode()));
        return result;
    }

    @Override
    public boolean equals(Object other) {
        if (other == this) {
            return true;
        }
        if ((other instanceof DirectPurchaseTypeDefinition) == false) {
            return false;
        }
        DirectPurchaseTypeDefinition rhs = ((DirectPurchaseTypeDefinition) other);
        return (((((((this.indirectPurchaseNumberlist == rhs.indirectPurchaseNumberlist)||((this.indirectPurchaseNumberlist!= null)&&this.indirectPurchaseNumberlist.equals(rhs.indirectPurchaseNumberlist)))&&((this.isPurchaseQualifierEnabled == rhs.isPurchaseQualifierEnabled)||((this.isPurchaseQualifierEnabled!= null)&&this.isPurchaseQualifierEnabled.equals(rhs.isPurchaseQualifierEnabled))))&&((this.directPurchaseStatement == rhs.directPurchaseStatement)||((this.directPurchaseStatement!= null)&&this.directPurchaseStatement.equals(rhs.directPurchaseStatement))))&&((this.additionalProperties == rhs.additionalProperties)||((this.additionalProperties!= null)&&this.additionalProperties.equals(rhs.additionalProperties))))&&((this.directPurchaseNumberlist == rhs.directPurchaseNumberlist)||((this.directPurchaseNumberlist!= null)&&this.directPurchaseNumberlist.equals(rhs.directPurchaseNumberlist))))&&((this.deliveryPurchaseQualifier == rhs.deliveryPurchaseQualifier)||((this.deliveryPurchaseQualifier!= null)&&this.deliveryPurchaseQualifier.equals(rhs.deliveryPurchaseQualifier))));
    }


    /**
     * Delivery Purchase Qualifier.
     * Delivery Purchase Qualifier.
     * 
     */
    @Generated("jsonschema2pojo")
    public enum DeliveryPurchaseQualifier {

        ENTIRELY_DIRECT("ENTIRELY_DIRECT"),
        ENTIRELY_INDIRECT("ENTIRELY_INDIRECT"),
        PARTIALLY_DIRECT("PARTIALLY_DIRECT");
        private final String value;
        private final static Map<String, DeliveryPurchaseQualifier> CONSTANTS = new HashMap<String, DeliveryPurchaseQualifier>();

        static {
            for (DeliveryPurchaseQualifier c: values()) {
                CONSTANTS.put(c.value, c);
            }
        }

        DeliveryPurchaseQualifier(String value) {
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
        public static DeliveryPurchaseQualifier fromValue(String value) {
            DeliveryPurchaseQualifier constant = CONSTANTS.get(value);
            if (constant == null) {
                throw new IllegalArgumentException(value);
            } else {
                return constant;
            }
        }

    }

}
