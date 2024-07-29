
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
 * SOM Event Message Body Type Definition.
 * SOM Event Message Body Type Definition.
 * 
 */
@JsonInclude(JsonInclude.Include.NON_NULL)
@JsonPropertyOrder({
    "aggregationEvent",
    "transactionStatement",
    "messageSender",
    "messageRecipient",
    "shippingEvent",
    "commissionEvent"
})
public class SomEventMessageBodyTypeDefinition {

    @JsonProperty("aggregationEvent")
    private List<SomAggregationEventTypeDefinition> aggregationEvent = new ArrayList<SomAggregationEventTypeDefinition>();
    @JsonProperty("transactionStatement")
    private List<TransactionStatementTypeDefinition> transactionStatement = new ArrayList<TransactionStatementTypeDefinition>();
    /**
     * Compliance Location Identifier Type Definition.
     * Compliance Location Identifier Type Definition.
     * 
     */
    @JsonProperty("messageSender")
    @JsonPropertyDescription("Compliance Location Identifier Type Definition")
    private ComplianceLocationIdentifierTypeDefinition messageSender;
    /**
     * Compliance Location Identifier Type Definition.
     * Compliance Location Identifier Type Definition.
     * 
     */
    @JsonProperty("messageRecipient")
    @JsonPropertyDescription("Compliance Location Identifier Type Definition")
    private ComplianceLocationIdentifierTypeDefinition messageRecipient;
    @JsonProperty("shippingEvent")
    private List<SomShippingEventTypeDefinition> shippingEvent = new ArrayList<SomShippingEventTypeDefinition>();
    @JsonProperty("commissionEvent")
    private List<SomCommissionEventTypeDefinition> commissionEvent = new ArrayList<SomCommissionEventTypeDefinition>();
    @JsonIgnore
    private Map<String, Object> additionalProperties = new HashMap<String, Object>();

    @JsonProperty("aggregationEvent")
    public List<SomAggregationEventTypeDefinition> getAggregationEvent() {
        return aggregationEvent;
    }

    @JsonProperty("aggregationEvent")
    public void setAggregationEvent(List<SomAggregationEventTypeDefinition> aggregationEvent) {
        this.aggregationEvent = aggregationEvent;
    }

    public SomEventMessageBodyTypeDefinition withAggregationEvent(List<SomAggregationEventTypeDefinition> aggregationEvent) {
        this.aggregationEvent = aggregationEvent;
        return this;
    }

    @JsonProperty("transactionStatement")
    public List<TransactionStatementTypeDefinition> getTransactionStatement() {
        return transactionStatement;
    }

    @JsonProperty("transactionStatement")
    public void setTransactionStatement(List<TransactionStatementTypeDefinition> transactionStatement) {
        this.transactionStatement = transactionStatement;
    }

    public SomEventMessageBodyTypeDefinition withTransactionStatement(List<TransactionStatementTypeDefinition> transactionStatement) {
        this.transactionStatement = transactionStatement;
        return this;
    }

    /**
     * Compliance Location Identifier Type Definition.
     * Compliance Location Identifier Type Definition.
     * 
     */
    @JsonProperty("messageSender")
    public ComplianceLocationIdentifierTypeDefinition getMessageSender() {
        return messageSender;
    }

    /**
     * Compliance Location Identifier Type Definition.
     * Compliance Location Identifier Type Definition.
     * 
     */
    @JsonProperty("messageSender")
    public void setMessageSender(ComplianceLocationIdentifierTypeDefinition messageSender) {
        this.messageSender = messageSender;
    }

    public SomEventMessageBodyTypeDefinition withMessageSender(ComplianceLocationIdentifierTypeDefinition messageSender) {
        this.messageSender = messageSender;
        return this;
    }

    /**
     * Compliance Location Identifier Type Definition.
     * Compliance Location Identifier Type Definition.
     * 
     */
    @JsonProperty("messageRecipient")
    public ComplianceLocationIdentifierTypeDefinition getMessageRecipient() {
        return messageRecipient;
    }

    /**
     * Compliance Location Identifier Type Definition.
     * Compliance Location Identifier Type Definition.
     * 
     */
    @JsonProperty("messageRecipient")
    public void setMessageRecipient(ComplianceLocationIdentifierTypeDefinition messageRecipient) {
        this.messageRecipient = messageRecipient;
    }

    public SomEventMessageBodyTypeDefinition withMessageRecipient(ComplianceLocationIdentifierTypeDefinition messageRecipient) {
        this.messageRecipient = messageRecipient;
        return this;
    }

    @JsonProperty("shippingEvent")
    public List<SomShippingEventTypeDefinition> getShippingEvent() {
        return shippingEvent;
    }

    @JsonProperty("shippingEvent")
    public void setShippingEvent(List<SomShippingEventTypeDefinition> shippingEvent) {
        this.shippingEvent = shippingEvent;
    }

    public SomEventMessageBodyTypeDefinition withShippingEvent(List<SomShippingEventTypeDefinition> shippingEvent) {
        this.shippingEvent = shippingEvent;
        return this;
    }

    @JsonProperty("commissionEvent")
    public List<SomCommissionEventTypeDefinition> getCommissionEvent() {
        return commissionEvent;
    }

    @JsonProperty("commissionEvent")
    public void setCommissionEvent(List<SomCommissionEventTypeDefinition> commissionEvent) {
        this.commissionEvent = commissionEvent;
    }

    public SomEventMessageBodyTypeDefinition withCommissionEvent(List<SomCommissionEventTypeDefinition> commissionEvent) {
        this.commissionEvent = commissionEvent;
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

    public SomEventMessageBodyTypeDefinition withAdditionalProperty(String name, Object value) {
        this.additionalProperties.put(name, value);
        return this;
    }

    @Override
    public String toString() {
        StringBuilder sb = new StringBuilder();
        sb.append(SomEventMessageBodyTypeDefinition.class.getName()).append('@').append(Integer.toHexString(System.identityHashCode(this))).append('[');
        sb.append("aggregationEvent");
        sb.append('=');
        sb.append(((this.aggregationEvent == null)?"<null>":this.aggregationEvent));
        sb.append(',');
        sb.append("transactionStatement");
        sb.append('=');
        sb.append(((this.transactionStatement == null)?"<null>":this.transactionStatement));
        sb.append(',');
        sb.append("messageSender");
        sb.append('=');
        sb.append(((this.messageSender == null)?"<null>":this.messageSender));
        sb.append(',');
        sb.append("messageRecipient");
        sb.append('=');
        sb.append(((this.messageRecipient == null)?"<null>":this.messageRecipient));
        sb.append(',');
        sb.append("shippingEvent");
        sb.append('=');
        sb.append(((this.shippingEvent == null)?"<null>":this.shippingEvent));
        sb.append(',');
        sb.append("commissionEvent");
        sb.append('=');
        sb.append(((this.commissionEvent == null)?"<null>":this.commissionEvent));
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
        result = ((result* 31)+((this.aggregationEvent == null)? 0 :this.aggregationEvent.hashCode()));
        result = ((result* 31)+((this.transactionStatement == null)? 0 :this.transactionStatement.hashCode()));
        result = ((result* 31)+((this.messageSender == null)? 0 :this.messageSender.hashCode()));
        result = ((result* 31)+((this.messageRecipient == null)? 0 :this.messageRecipient.hashCode()));
        result = ((result* 31)+((this.shippingEvent == null)? 0 :this.shippingEvent.hashCode()));
        result = ((result* 31)+((this.additionalProperties == null)? 0 :this.additionalProperties.hashCode()));
        result = ((result* 31)+((this.commissionEvent == null)? 0 :this.commissionEvent.hashCode()));
        return result;
    }

    @Override
    public boolean equals(Object other) {
        if (other == this) {
            return true;
        }
        if ((other instanceof SomEventMessageBodyTypeDefinition) == false) {
            return false;
        }
        SomEventMessageBodyTypeDefinition rhs = ((SomEventMessageBodyTypeDefinition) other);
        return ((((((((this.aggregationEvent == rhs.aggregationEvent)||((this.aggregationEvent!= null)&&this.aggregationEvent.equals(rhs.aggregationEvent)))&&((this.transactionStatement == rhs.transactionStatement)||((this.transactionStatement!= null)&&this.transactionStatement.equals(rhs.transactionStatement))))&&((this.messageSender == rhs.messageSender)||((this.messageSender!= null)&&this.messageSender.equals(rhs.messageSender))))&&((this.messageRecipient == rhs.messageRecipient)||((this.messageRecipient!= null)&&this.messageRecipient.equals(rhs.messageRecipient))))&&((this.shippingEvent == rhs.shippingEvent)||((this.shippingEvent!= null)&&this.shippingEvent.equals(rhs.shippingEvent))))&&((this.additionalProperties == rhs.additionalProperties)||((this.additionalProperties!= null)&&this.additionalProperties.equals(rhs.additionalProperties))))&&((this.commissionEvent == rhs.commissionEvent)||((this.commissionEvent!= null)&&this.commissionEvent.equals(rhs.commissionEvent))));
    }

}
