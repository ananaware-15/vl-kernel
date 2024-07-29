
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
import java.util.HashMap;
import java.util.Map;


/**
 * Transaction Statement Type Definition.
 * Transaction Statement Type Definition.
 * 
 */
@JsonInclude(JsonInclude.Include.NON_NULL)
@JsonPropertyOrder({
    "transactionStatementAvailableIndicator",
    "transactionStatementText",
    "transactionStatementType"
})
public class TransactionStatementTypeDefinition {

    /**
     * Transaction Statement Available Indicator.
     * Transaction Statement Available Indicator.
     * 
     */
    @JsonProperty("transactionStatementAvailableIndicator")
    @JsonPropertyDescription("Transaction Statement Available Indicator")
    private Boolean transactionStatementAvailableIndicator;
    /**
     * Transaction Statement Text.
     * Transaction Statement Text.
     * 
     */
    @JsonProperty("transactionStatementText")
    @JsonPropertyDescription("Transaction Statement Text")
    private String transactionStatementText;
    /**
     * Transaction Statement Type.
     * Transaction Statement Type.
     * 
     */
    @JsonProperty("transactionStatementType")
    @JsonPropertyDescription("Transaction Statement Type")
    private TransactionStatementType transactionStatementType;
    @JsonIgnore
    private Map<String, Object> additionalProperties = new HashMap<String, Object>();

    /**
     * Transaction Statement Available Indicator.
     * Transaction Statement Available Indicator.
     * 
     */
    @JsonProperty("transactionStatementAvailableIndicator")
    public Boolean getTransactionStatementAvailableIndicator() {
        return transactionStatementAvailableIndicator;
    }

    /**
     * Transaction Statement Available Indicator.
     * Transaction Statement Available Indicator.
     * 
     */
    @JsonProperty("transactionStatementAvailableIndicator")
    public void setTransactionStatementAvailableIndicator(Boolean transactionStatementAvailableIndicator) {
        this.transactionStatementAvailableIndicator = transactionStatementAvailableIndicator;
    }

    public TransactionStatementTypeDefinition withTransactionStatementAvailableIndicator(Boolean transactionStatementAvailableIndicator) {
        this.transactionStatementAvailableIndicator = transactionStatementAvailableIndicator;
        return this;
    }

    /**
     * Transaction Statement Text.
     * Transaction Statement Text.
     * 
     */
    @JsonProperty("transactionStatementText")
    public String getTransactionStatementText() {
        return transactionStatementText;
    }

    /**
     * Transaction Statement Text.
     * Transaction Statement Text.
     * 
     */
    @JsonProperty("transactionStatementText")
    public void setTransactionStatementText(String transactionStatementText) {
        this.transactionStatementText = transactionStatementText;
    }

    public TransactionStatementTypeDefinition withTransactionStatementText(String transactionStatementText) {
        this.transactionStatementText = transactionStatementText;
        return this;
    }

    /**
     * Transaction Statement Type.
     * Transaction Statement Type.
     * 
     */
    @JsonProperty("transactionStatementType")
    public TransactionStatementType getTransactionStatementType() {
        return transactionStatementType;
    }

    /**
     * Transaction Statement Type.
     * Transaction Statement Type.
     * 
     */
    @JsonProperty("transactionStatementType")
    public void setTransactionStatementType(TransactionStatementType transactionStatementType) {
        this.transactionStatementType = transactionStatementType;
    }

    public TransactionStatementTypeDefinition withTransactionStatementType(TransactionStatementType transactionStatementType) {
        this.transactionStatementType = transactionStatementType;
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

    public TransactionStatementTypeDefinition withAdditionalProperty(String name, Object value) {
        this.additionalProperties.put(name, value);
        return this;
    }

    @Override
    public String toString() {
        StringBuilder sb = new StringBuilder();
        sb.append(TransactionStatementTypeDefinition.class.getName()).append('@').append(Integer.toHexString(System.identityHashCode(this))).append('[');
        sb.append("transactionStatementAvailableIndicator");
        sb.append('=');
        sb.append(((this.transactionStatementAvailableIndicator == null)?"<null>":this.transactionStatementAvailableIndicator));
        sb.append(',');
        sb.append("transactionStatementText");
        sb.append('=');
        sb.append(((this.transactionStatementText == null)?"<null>":this.transactionStatementText));
        sb.append(',');
        sb.append("transactionStatementType");
        sb.append('=');
        sb.append(((this.transactionStatementType == null)?"<null>":this.transactionStatementType));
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
        result = ((result* 31)+((this.transactionStatementAvailableIndicator == null)? 0 :this.transactionStatementAvailableIndicator.hashCode()));
        result = ((result* 31)+((this.transactionStatementText == null)? 0 :this.transactionStatementText.hashCode()));
        result = ((result* 31)+((this.additionalProperties == null)? 0 :this.additionalProperties.hashCode()));
        result = ((result* 31)+((this.transactionStatementType == null)? 0 :this.transactionStatementType.hashCode()));
        return result;
    }

    @Override
    public boolean equals(Object other) {
        if (other == this) {
            return true;
        }
        if ((other instanceof TransactionStatementTypeDefinition) == false) {
            return false;
        }
        TransactionStatementTypeDefinition rhs = ((TransactionStatementTypeDefinition) other);
        return (((((this.transactionStatementAvailableIndicator == rhs.transactionStatementAvailableIndicator)||((this.transactionStatementAvailableIndicator!= null)&&this.transactionStatementAvailableIndicator.equals(rhs.transactionStatementAvailableIndicator)))&&((this.transactionStatementText == rhs.transactionStatementText)||((this.transactionStatementText!= null)&&this.transactionStatementText.equals(rhs.transactionStatementText))))&&((this.additionalProperties == rhs.additionalProperties)||((this.additionalProperties!= null)&&this.additionalProperties.equals(rhs.additionalProperties))))&&((this.transactionStatementType == rhs.transactionStatementType)||((this.transactionStatementType!= null)&&this.transactionStatementType.equals(rhs.transactionStatementType))));
    }


    /**
     * Transaction Statement Type.
     * Transaction Statement Type.
     * 
     */
    @Generated("jsonschema2pojo")
    public enum TransactionStatementType {

        ACQUIREDASDIRECTPURCHASE("ACQUIREDASDIRECTPURCHASE"),
        AUTHORIZEDUNDERDSCSA("AUTHORIZEDUNDERDSCSA"),
        MEETSALLAPPLICABLETSREQTS("MEETSALLAPPLICABLETSREQTS"),
        MEETSECTION_852_REQTS("MEETSECTION852REQTS"),
        MEETSHIPMENTREQTS("MEETSHIPMENTREQTS"),
        MEETTHREQTS("MEETTHREQTS"),
        MEETTIREQTS("MEETTIREQTS"),
        RECEIVEDDIRECTPURCHASESTATEMENT("RECEIVEDDIRECTPURCHASESTATEMENT"),
        RECEIVEDFROMDSCSAAUTHORIZEDPARTY("RECEIVEDFROMDSCSAAUTHORIZEDPARTY"),
        RECEIVEDTIANDTS("RECEIVEDTIANDTS");
        private final String value;
        private final static Map<String, TransactionStatementType> CONSTANTS = new HashMap<String, TransactionStatementType>();

        static {
            for (TransactionStatementType c: values()) {
                CONSTANTS.put(c.value, c);
            }
        }

        TransactionStatementType(String value) {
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
        public static TransactionStatementType fromValue(String value) {
            TransactionStatementType constant = CONSTANTS.get(value);
            if (constant == null) {
                throw new IllegalArgumentException(value);
            } else {
                return constant;
            }
        }

    }

}
