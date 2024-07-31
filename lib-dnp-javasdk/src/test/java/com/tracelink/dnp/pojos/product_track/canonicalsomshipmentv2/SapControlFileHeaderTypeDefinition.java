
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
 * SAP Control File Header Type Definition.
 * SAP Control File Header Type Definition.
 * 
 */
@JsonInclude(JsonInclude.Include.NON_NULL)
@JsonPropertyOrder({
    "senderMessagePartnerTypeCode",
    "sapMessageCode",
    "receiverMessageLogicalAddress",
    "sapMessageUsageCode",
    "senderSystemPort",
    "senderMessagePartnerFunction",
    "serializationSequentialIdentifier",
    "sapClientIdentifier",
    "sapEDIControlExtension",
    "idocReleaseNumber",
    "sapMessageFunctionCode",
    "receiverSystemPort",
    "senderMessageLogicalAddress"
})
public class SapControlFileHeaderTypeDefinition {

    /**
     * Sender Message Partner Type Code.
     * Sender Message Partner Type Code.
     * 
     */
    @JsonProperty("senderMessagePartnerTypeCode")
    @JsonPropertyDescription("Sender Message Partner Type Code")
    private String senderMessagePartnerTypeCode;
    /**
     * SAP Message Code.
     * SAP Message Code.
     * 
     */
    @JsonProperty("sapMessageCode")
    @JsonPropertyDescription("SAP Message Code")
    private String sapMessageCode;
    /**
     * Receiver Message Logical Address.
     * Receiver Message Logical Address.
     * 
     */
    @JsonProperty("receiverMessageLogicalAddress")
    @JsonPropertyDescription("Receiver Message Logical Address")
    private String receiverMessageLogicalAddress;
    /**
     * SAP Message Usage Code.
     * SAP Message Usage Code.
     * 
     */
    @JsonProperty("sapMessageUsageCode")
    @JsonPropertyDescription("SAP Message Usage Code")
    private String sapMessageUsageCode;
    /**
     * Sender System Port.
     * Sender System Port.
     * 
     */
    @JsonProperty("senderSystemPort")
    @JsonPropertyDescription("Sender System Port")
    private String senderSystemPort;
    /**
     * Sender Message Partner Function.
     * Sender Message Partner Function.
     * 
     */
    @JsonProperty("senderMessagePartnerFunction")
    @JsonPropertyDescription("Sender Message Partner Function")
    private String senderMessagePartnerFunction;
    /**
     * Serialization Sequential Identifier.
     * Serialization Sequential Identifier.
     * 
     */
    @JsonProperty("serializationSequentialIdentifier")
    @JsonPropertyDescription("Serialization Sequential Identifier")
    private String serializationSequentialIdentifier;
    /**
     * SAP Client Identifier.
     * SAP Client Identifier.
     * 
     */
    @JsonProperty("sapClientIdentifier")
    @JsonPropertyDescription("SAP Client Identifier")
    private String sapClientIdentifier;
    /**
     * SAP EDI Control Extension Type Definition.
     * SAP EDI Control Extension Type Definition.
     * 
     */
    @JsonProperty("sapEDIControlExtension")
    @JsonPropertyDescription("SAP EDI Control Extension Type Definition")
    private SapEDIControlExtensionTypeDefinition sapEDIControlExtension;
    /**
     * Idoc Release Number.
     * Idoc Release Number.
     * 
     */
    @JsonProperty("idocReleaseNumber")
    @JsonPropertyDescription("Idoc Release Number")
    private String idocReleaseNumber;
    /**
     * SAP Message Function Code.
     * SAP Message Function Code.
     * 
     */
    @JsonProperty("sapMessageFunctionCode")
    @JsonPropertyDescription("SAP Message Function Code")
    private String sapMessageFunctionCode;
    /**
     * Receiver System Port.
     * Receiver System Port.
     * 
     */
    @JsonProperty("receiverSystemPort")
    @JsonPropertyDescription("Receiver System Port")
    private String receiverSystemPort;
    /**
     * Sender Message Logical Address.
     * Sender Message Logical Address.
     * 
     */
    @JsonProperty("senderMessageLogicalAddress")
    @JsonPropertyDescription("Sender Message Logical Address")
    private String senderMessageLogicalAddress;
    @JsonIgnore
    private Map<String, Object> additionalProperties = new HashMap<String, Object>();

    /**
     * Sender Message Partner Type Code.
     * Sender Message Partner Type Code.
     * 
     */
    @JsonProperty("senderMessagePartnerTypeCode")
    public String getSenderMessagePartnerTypeCode() {
        return senderMessagePartnerTypeCode;
    }

    /**
     * Sender Message Partner Type Code.
     * Sender Message Partner Type Code.
     * 
     */
    @JsonProperty("senderMessagePartnerTypeCode")
    public void setSenderMessagePartnerTypeCode(String senderMessagePartnerTypeCode) {
        this.senderMessagePartnerTypeCode = senderMessagePartnerTypeCode;
    }

    public SapControlFileHeaderTypeDefinition withSenderMessagePartnerTypeCode(String senderMessagePartnerTypeCode) {
        this.senderMessagePartnerTypeCode = senderMessagePartnerTypeCode;
        return this;
    }

    /**
     * SAP Message Code.
     * SAP Message Code.
     * 
     */
    @JsonProperty("sapMessageCode")
    public String getSapMessageCode() {
        return sapMessageCode;
    }

    /**
     * SAP Message Code.
     * SAP Message Code.
     * 
     */
    @JsonProperty("sapMessageCode")
    public void setSapMessageCode(String sapMessageCode) {
        this.sapMessageCode = sapMessageCode;
    }

    public SapControlFileHeaderTypeDefinition withSapMessageCode(String sapMessageCode) {
        this.sapMessageCode = sapMessageCode;
        return this;
    }

    /**
     * Receiver Message Logical Address.
     * Receiver Message Logical Address.
     * 
     */
    @JsonProperty("receiverMessageLogicalAddress")
    public String getReceiverMessageLogicalAddress() {
        return receiverMessageLogicalAddress;
    }

    /**
     * Receiver Message Logical Address.
     * Receiver Message Logical Address.
     * 
     */
    @JsonProperty("receiverMessageLogicalAddress")
    public void setReceiverMessageLogicalAddress(String receiverMessageLogicalAddress) {
        this.receiverMessageLogicalAddress = receiverMessageLogicalAddress;
    }

    public SapControlFileHeaderTypeDefinition withReceiverMessageLogicalAddress(String receiverMessageLogicalAddress) {
        this.receiverMessageLogicalAddress = receiverMessageLogicalAddress;
        return this;
    }

    /**
     * SAP Message Usage Code.
     * SAP Message Usage Code.
     * 
     */
    @JsonProperty("sapMessageUsageCode")
    public String getSapMessageUsageCode() {
        return sapMessageUsageCode;
    }

    /**
     * SAP Message Usage Code.
     * SAP Message Usage Code.
     * 
     */
    @JsonProperty("sapMessageUsageCode")
    public void setSapMessageUsageCode(String sapMessageUsageCode) {
        this.sapMessageUsageCode = sapMessageUsageCode;
    }

    public SapControlFileHeaderTypeDefinition withSapMessageUsageCode(String sapMessageUsageCode) {
        this.sapMessageUsageCode = sapMessageUsageCode;
        return this;
    }

    /**
     * Sender System Port.
     * Sender System Port.
     * 
     */
    @JsonProperty("senderSystemPort")
    public String getSenderSystemPort() {
        return senderSystemPort;
    }

    /**
     * Sender System Port.
     * Sender System Port.
     * 
     */
    @JsonProperty("senderSystemPort")
    public void setSenderSystemPort(String senderSystemPort) {
        this.senderSystemPort = senderSystemPort;
    }

    public SapControlFileHeaderTypeDefinition withSenderSystemPort(String senderSystemPort) {
        this.senderSystemPort = senderSystemPort;
        return this;
    }

    /**
     * Sender Message Partner Function.
     * Sender Message Partner Function.
     * 
     */
    @JsonProperty("senderMessagePartnerFunction")
    public String getSenderMessagePartnerFunction() {
        return senderMessagePartnerFunction;
    }

    /**
     * Sender Message Partner Function.
     * Sender Message Partner Function.
     * 
     */
    @JsonProperty("senderMessagePartnerFunction")
    public void setSenderMessagePartnerFunction(String senderMessagePartnerFunction) {
        this.senderMessagePartnerFunction = senderMessagePartnerFunction;
    }

    public SapControlFileHeaderTypeDefinition withSenderMessagePartnerFunction(String senderMessagePartnerFunction) {
        this.senderMessagePartnerFunction = senderMessagePartnerFunction;
        return this;
    }

    /**
     * Serialization Sequential Identifier.
     * Serialization Sequential Identifier.
     * 
     */
    @JsonProperty("serializationSequentialIdentifier")
    public String getSerializationSequentialIdentifier() {
        return serializationSequentialIdentifier;
    }

    /**
     * Serialization Sequential Identifier.
     * Serialization Sequential Identifier.
     * 
     */
    @JsonProperty("serializationSequentialIdentifier")
    public void setSerializationSequentialIdentifier(String serializationSequentialIdentifier) {
        this.serializationSequentialIdentifier = serializationSequentialIdentifier;
    }

    public SapControlFileHeaderTypeDefinition withSerializationSequentialIdentifier(String serializationSequentialIdentifier) {
        this.serializationSequentialIdentifier = serializationSequentialIdentifier;
        return this;
    }

    /**
     * SAP Client Identifier.
     * SAP Client Identifier.
     * 
     */
    @JsonProperty("sapClientIdentifier")
    public String getSapClientIdentifier() {
        return sapClientIdentifier;
    }

    /**
     * SAP Client Identifier.
     * SAP Client Identifier.
     * 
     */
    @JsonProperty("sapClientIdentifier")
    public void setSapClientIdentifier(String sapClientIdentifier) {
        this.sapClientIdentifier = sapClientIdentifier;
    }

    public SapControlFileHeaderTypeDefinition withSapClientIdentifier(String sapClientIdentifier) {
        this.sapClientIdentifier = sapClientIdentifier;
        return this;
    }

    /**
     * SAP EDI Control Extension Type Definition.
     * SAP EDI Control Extension Type Definition.
     * 
     */
    @JsonProperty("sapEDIControlExtension")
    public SapEDIControlExtensionTypeDefinition getSapEDIControlExtension() {
        return sapEDIControlExtension;
    }

    /**
     * SAP EDI Control Extension Type Definition.
     * SAP EDI Control Extension Type Definition.
     * 
     */
    @JsonProperty("sapEDIControlExtension")
    public void setSapEDIControlExtension(SapEDIControlExtensionTypeDefinition sapEDIControlExtension) {
        this.sapEDIControlExtension = sapEDIControlExtension;
    }

    public SapControlFileHeaderTypeDefinition withSapEDIControlExtension(SapEDIControlExtensionTypeDefinition sapEDIControlExtension) {
        this.sapEDIControlExtension = sapEDIControlExtension;
        return this;
    }

    /**
     * Idoc Release Number.
     * Idoc Release Number.
     * 
     */
    @JsonProperty("idocReleaseNumber")
    public String getIdocReleaseNumber() {
        return idocReleaseNumber;
    }

    /**
     * Idoc Release Number.
     * Idoc Release Number.
     * 
     */
    @JsonProperty("idocReleaseNumber")
    public void setIdocReleaseNumber(String idocReleaseNumber) {
        this.idocReleaseNumber = idocReleaseNumber;
    }

    public SapControlFileHeaderTypeDefinition withIdocReleaseNumber(String idocReleaseNumber) {
        this.idocReleaseNumber = idocReleaseNumber;
        return this;
    }

    /**
     * SAP Message Function Code.
     * SAP Message Function Code.
     * 
     */
    @JsonProperty("sapMessageFunctionCode")
    public String getSapMessageFunctionCode() {
        return sapMessageFunctionCode;
    }

    /**
     * SAP Message Function Code.
     * SAP Message Function Code.
     * 
     */
    @JsonProperty("sapMessageFunctionCode")
    public void setSapMessageFunctionCode(String sapMessageFunctionCode) {
        this.sapMessageFunctionCode = sapMessageFunctionCode;
    }

    public SapControlFileHeaderTypeDefinition withSapMessageFunctionCode(String sapMessageFunctionCode) {
        this.sapMessageFunctionCode = sapMessageFunctionCode;
        return this;
    }

    /**
     * Receiver System Port.
     * Receiver System Port.
     * 
     */
    @JsonProperty("receiverSystemPort")
    public String getReceiverSystemPort() {
        return receiverSystemPort;
    }

    /**
     * Receiver System Port.
     * Receiver System Port.
     * 
     */
    @JsonProperty("receiverSystemPort")
    public void setReceiverSystemPort(String receiverSystemPort) {
        this.receiverSystemPort = receiverSystemPort;
    }

    public SapControlFileHeaderTypeDefinition withReceiverSystemPort(String receiverSystemPort) {
        this.receiverSystemPort = receiverSystemPort;
        return this;
    }

    /**
     * Sender Message Logical Address.
     * Sender Message Logical Address.
     * 
     */
    @JsonProperty("senderMessageLogicalAddress")
    public String getSenderMessageLogicalAddress() {
        return senderMessageLogicalAddress;
    }

    /**
     * Sender Message Logical Address.
     * Sender Message Logical Address.
     * 
     */
    @JsonProperty("senderMessageLogicalAddress")
    public void setSenderMessageLogicalAddress(String senderMessageLogicalAddress) {
        this.senderMessageLogicalAddress = senderMessageLogicalAddress;
    }

    public SapControlFileHeaderTypeDefinition withSenderMessageLogicalAddress(String senderMessageLogicalAddress) {
        this.senderMessageLogicalAddress = senderMessageLogicalAddress;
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

    public SapControlFileHeaderTypeDefinition withAdditionalProperty(String name, Object value) {
        this.additionalProperties.put(name, value);
        return this;
    }

    @Override
    public String toString() {
        StringBuilder sb = new StringBuilder();
        sb.append(SapControlFileHeaderTypeDefinition.class.getName()).append('@').append(Integer.toHexString(System.identityHashCode(this))).append('[');
        sb.append("senderMessagePartnerTypeCode");
        sb.append('=');
        sb.append(((this.senderMessagePartnerTypeCode == null)?"<null>":this.senderMessagePartnerTypeCode));
        sb.append(',');
        sb.append("sapMessageCode");
        sb.append('=');
        sb.append(((this.sapMessageCode == null)?"<null>":this.sapMessageCode));
        sb.append(',');
        sb.append("receiverMessageLogicalAddress");
        sb.append('=');
        sb.append(((this.receiverMessageLogicalAddress == null)?"<null>":this.receiverMessageLogicalAddress));
        sb.append(',');
        sb.append("sapMessageUsageCode");
        sb.append('=');
        sb.append(((this.sapMessageUsageCode == null)?"<null>":this.sapMessageUsageCode));
        sb.append(',');
        sb.append("senderSystemPort");
        sb.append('=');
        sb.append(((this.senderSystemPort == null)?"<null>":this.senderSystemPort));
        sb.append(',');
        sb.append("senderMessagePartnerFunction");
        sb.append('=');
        sb.append(((this.senderMessagePartnerFunction == null)?"<null>":this.senderMessagePartnerFunction));
        sb.append(',');
        sb.append("serializationSequentialIdentifier");
        sb.append('=');
        sb.append(((this.serializationSequentialIdentifier == null)?"<null>":this.serializationSequentialIdentifier));
        sb.append(',');
        sb.append("sapClientIdentifier");
        sb.append('=');
        sb.append(((this.sapClientIdentifier == null)?"<null>":this.sapClientIdentifier));
        sb.append(',');
        sb.append("sapEDIControlExtension");
        sb.append('=');
        sb.append(((this.sapEDIControlExtension == null)?"<null>":this.sapEDIControlExtension));
        sb.append(',');
        sb.append("idocReleaseNumber");
        sb.append('=');
        sb.append(((this.idocReleaseNumber == null)?"<null>":this.idocReleaseNumber));
        sb.append(',');
        sb.append("sapMessageFunctionCode");
        sb.append('=');
        sb.append(((this.sapMessageFunctionCode == null)?"<null>":this.sapMessageFunctionCode));
        sb.append(',');
        sb.append("receiverSystemPort");
        sb.append('=');
        sb.append(((this.receiverSystemPort == null)?"<null>":this.receiverSystemPort));
        sb.append(',');
        sb.append("senderMessageLogicalAddress");
        sb.append('=');
        sb.append(((this.senderMessageLogicalAddress == null)?"<null>":this.senderMessageLogicalAddress));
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
        result = ((result* 31)+((this.senderMessagePartnerTypeCode == null)? 0 :this.senderMessagePartnerTypeCode.hashCode()));
        result = ((result* 31)+((this.sapMessageCode == null)? 0 :this.sapMessageCode.hashCode()));
        result = ((result* 31)+((this.receiverMessageLogicalAddress == null)? 0 :this.receiverMessageLogicalAddress.hashCode()));
        result = ((result* 31)+((this.sapMessageUsageCode == null)? 0 :this.sapMessageUsageCode.hashCode()));
        result = ((result* 31)+((this.senderSystemPort == null)? 0 :this.senderSystemPort.hashCode()));
        result = ((result* 31)+((this.senderMessagePartnerFunction == null)? 0 :this.senderMessagePartnerFunction.hashCode()));
        result = ((result* 31)+((this.serializationSequentialIdentifier == null)? 0 :this.serializationSequentialIdentifier.hashCode()));
        result = ((result* 31)+((this.sapClientIdentifier == null)? 0 :this.sapClientIdentifier.hashCode()));
        result = ((result* 31)+((this.sapEDIControlExtension == null)? 0 :this.sapEDIControlExtension.hashCode()));
        result = ((result* 31)+((this.idocReleaseNumber == null)? 0 :this.idocReleaseNumber.hashCode()));
        result = ((result* 31)+((this.additionalProperties == null)? 0 :this.additionalProperties.hashCode()));
        result = ((result* 31)+((this.sapMessageFunctionCode == null)? 0 :this.sapMessageFunctionCode.hashCode()));
        result = ((result* 31)+((this.receiverSystemPort == null)? 0 :this.receiverSystemPort.hashCode()));
        result = ((result* 31)+((this.senderMessageLogicalAddress == null)? 0 :this.senderMessageLogicalAddress.hashCode()));
        return result;
    }

    @Override
    public boolean equals(Object other) {
        if (other == this) {
            return true;
        }
        if ((other instanceof SapControlFileHeaderTypeDefinition) == false) {
            return false;
        }
        SapControlFileHeaderTypeDefinition rhs = ((SapControlFileHeaderTypeDefinition) other);
        return (((((((((((((((this.senderMessagePartnerTypeCode == rhs.senderMessagePartnerTypeCode)||((this.senderMessagePartnerTypeCode!= null)&&this.senderMessagePartnerTypeCode.equals(rhs.senderMessagePartnerTypeCode)))&&((this.sapMessageCode == rhs.sapMessageCode)||((this.sapMessageCode!= null)&&this.sapMessageCode.equals(rhs.sapMessageCode))))&&((this.receiverMessageLogicalAddress == rhs.receiverMessageLogicalAddress)||((this.receiverMessageLogicalAddress!= null)&&this.receiverMessageLogicalAddress.equals(rhs.receiverMessageLogicalAddress))))&&((this.sapMessageUsageCode == rhs.sapMessageUsageCode)||((this.sapMessageUsageCode!= null)&&this.sapMessageUsageCode.equals(rhs.sapMessageUsageCode))))&&((this.senderSystemPort == rhs.senderSystemPort)||((this.senderSystemPort!= null)&&this.senderSystemPort.equals(rhs.senderSystemPort))))&&((this.senderMessagePartnerFunction == rhs.senderMessagePartnerFunction)||((this.senderMessagePartnerFunction!= null)&&this.senderMessagePartnerFunction.equals(rhs.senderMessagePartnerFunction))))&&((this.serializationSequentialIdentifier == rhs.serializationSequentialIdentifier)||((this.serializationSequentialIdentifier!= null)&&this.serializationSequentialIdentifier.equals(rhs.serializationSequentialIdentifier))))&&((this.sapClientIdentifier == rhs.sapClientIdentifier)||((this.sapClientIdentifier!= null)&&this.sapClientIdentifier.equals(rhs.sapClientIdentifier))))&&((this.sapEDIControlExtension == rhs.sapEDIControlExtension)||((this.sapEDIControlExtension!= null)&&this.sapEDIControlExtension.equals(rhs.sapEDIControlExtension))))&&((this.idocReleaseNumber == rhs.idocReleaseNumber)||((this.idocReleaseNumber!= null)&&this.idocReleaseNumber.equals(rhs.idocReleaseNumber))))&&((this.additionalProperties == rhs.additionalProperties)||((this.additionalProperties!= null)&&this.additionalProperties.equals(rhs.additionalProperties))))&&((this.sapMessageFunctionCode == rhs.sapMessageFunctionCode)||((this.sapMessageFunctionCode!= null)&&this.sapMessageFunctionCode.equals(rhs.sapMessageFunctionCode))))&&((this.receiverSystemPort == rhs.receiverSystemPort)||((this.receiverSystemPort!= null)&&this.receiverSystemPort.equals(rhs.receiverSystemPort))))&&((this.senderMessageLogicalAddress == rhs.senderMessageLogicalAddress)||((this.senderMessageLogicalAddress!= null)&&this.senderMessageLogicalAddress.equals(rhs.senderMessageLogicalAddress))));
    }

}
