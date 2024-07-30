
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
 * SAP EDI Control Extension Type Definition.
 * SAP EDI Control Extension Type Definition.
 * 
 */
@JsonInclude(JsonInclude.Include.NON_NULL)
@JsonPropertyOrder({
    "interchangeControlIdentifier",
    "ediMessageVersionCode",
    "archiveReferenceIdentifier",
    "ediStandardCode",
    "transactionControlIdentifier",
    "ediTransactionType",
    "groupControlIdentifier"
})
public class SapEDIControlExtensionTypeDefinition {

    /**
     * Interchange Control Identifier.
     * Interchange Control Identifier.
     * 
     */
    @JsonProperty("interchangeControlIdentifier")
    @JsonPropertyDescription("Interchange Control Identifier")
    private String interchangeControlIdentifier;
    /**
     * EDI Message Version Code.
     * EDI Message Version Code.
     * 
     */
    @JsonProperty("ediMessageVersionCode")
    @JsonPropertyDescription("EDI Message Version Code")
    private String ediMessageVersionCode;
    /**
     * Archive Reference Identifier.
     * Archive Reference Identifier.
     * 
     */
    @JsonProperty("archiveReferenceIdentifier")
    @JsonPropertyDescription("Archive Reference Identifier")
    private String archiveReferenceIdentifier;
    /**
     * EDI Standard Code.
     * EDI Standard Code.
     * 
     */
    @JsonProperty("ediStandardCode")
    @JsonPropertyDescription("EDI Standard Code")
    private String ediStandardCode;
    /**
     * Transaction Control Identifier.
     * Transaction Control Identifier.
     * 
     */
    @JsonProperty("transactionControlIdentifier")
    @JsonPropertyDescription("Transaction Control Identifier")
    private String transactionControlIdentifier;
    /**
     * EDI Transaction Type.
     * EDI Transaction Type.
     * 
     */
    @JsonProperty("ediTransactionType")
    @JsonPropertyDescription("EDI Transaction Type")
    private String ediTransactionType;
    /**
     * Group Control Identifier.
     * Group Control Identifier.
     * 
     */
    @JsonProperty("groupControlIdentifier")
    @JsonPropertyDescription("Group Control Identifier")
    private String groupControlIdentifier;
    @JsonIgnore
    private Map<String, Object> additionalProperties = new HashMap<String, Object>();

    /**
     * Interchange Control Identifier.
     * Interchange Control Identifier.
     * 
     */
    @JsonProperty("interchangeControlIdentifier")
    public String getInterchangeControlIdentifier() {
        return interchangeControlIdentifier;
    }

    /**
     * Interchange Control Identifier.
     * Interchange Control Identifier.
     * 
     */
    @JsonProperty("interchangeControlIdentifier")
    public void setInterchangeControlIdentifier(String interchangeControlIdentifier) {
        this.interchangeControlIdentifier = interchangeControlIdentifier;
    }

    public SapEDIControlExtensionTypeDefinition withInterchangeControlIdentifier(String interchangeControlIdentifier) {
        this.interchangeControlIdentifier = interchangeControlIdentifier;
        return this;
    }

    /**
     * EDI Message Version Code.
     * EDI Message Version Code.
     * 
     */
    @JsonProperty("ediMessageVersionCode")
    public String getEdiMessageVersionCode() {
        return ediMessageVersionCode;
    }

    /**
     * EDI Message Version Code.
     * EDI Message Version Code.
     * 
     */
    @JsonProperty("ediMessageVersionCode")
    public void setEdiMessageVersionCode(String ediMessageVersionCode) {
        this.ediMessageVersionCode = ediMessageVersionCode;
    }

    public SapEDIControlExtensionTypeDefinition withEdiMessageVersionCode(String ediMessageVersionCode) {
        this.ediMessageVersionCode = ediMessageVersionCode;
        return this;
    }

    /**
     * Archive Reference Identifier.
     * Archive Reference Identifier.
     * 
     */
    @JsonProperty("archiveReferenceIdentifier")
    public String getArchiveReferenceIdentifier() {
        return archiveReferenceIdentifier;
    }

    /**
     * Archive Reference Identifier.
     * Archive Reference Identifier.
     * 
     */
    @JsonProperty("archiveReferenceIdentifier")
    public void setArchiveReferenceIdentifier(String archiveReferenceIdentifier) {
        this.archiveReferenceIdentifier = archiveReferenceIdentifier;
    }

    public SapEDIControlExtensionTypeDefinition withArchiveReferenceIdentifier(String archiveReferenceIdentifier) {
        this.archiveReferenceIdentifier = archiveReferenceIdentifier;
        return this;
    }

    /**
     * EDI Standard Code.
     * EDI Standard Code.
     * 
     */
    @JsonProperty("ediStandardCode")
    public String getEdiStandardCode() {
        return ediStandardCode;
    }

    /**
     * EDI Standard Code.
     * EDI Standard Code.
     * 
     */
    @JsonProperty("ediStandardCode")
    public void setEdiStandardCode(String ediStandardCode) {
        this.ediStandardCode = ediStandardCode;
    }

    public SapEDIControlExtensionTypeDefinition withEdiStandardCode(String ediStandardCode) {
        this.ediStandardCode = ediStandardCode;
        return this;
    }

    /**
     * Transaction Control Identifier.
     * Transaction Control Identifier.
     * 
     */
    @JsonProperty("transactionControlIdentifier")
    public String getTransactionControlIdentifier() {
        return transactionControlIdentifier;
    }

    /**
     * Transaction Control Identifier.
     * Transaction Control Identifier.
     * 
     */
    @JsonProperty("transactionControlIdentifier")
    public void setTransactionControlIdentifier(String transactionControlIdentifier) {
        this.transactionControlIdentifier = transactionControlIdentifier;
    }

    public SapEDIControlExtensionTypeDefinition withTransactionControlIdentifier(String transactionControlIdentifier) {
        this.transactionControlIdentifier = transactionControlIdentifier;
        return this;
    }

    /**
     * EDI Transaction Type.
     * EDI Transaction Type.
     * 
     */
    @JsonProperty("ediTransactionType")
    public String getEdiTransactionType() {
        return ediTransactionType;
    }

    /**
     * EDI Transaction Type.
     * EDI Transaction Type.
     * 
     */
    @JsonProperty("ediTransactionType")
    public void setEdiTransactionType(String ediTransactionType) {
        this.ediTransactionType = ediTransactionType;
    }

    public SapEDIControlExtensionTypeDefinition withEdiTransactionType(String ediTransactionType) {
        this.ediTransactionType = ediTransactionType;
        return this;
    }

    /**
     * Group Control Identifier.
     * Group Control Identifier.
     * 
     */
    @JsonProperty("groupControlIdentifier")
    public String getGroupControlIdentifier() {
        return groupControlIdentifier;
    }

    /**
     * Group Control Identifier.
     * Group Control Identifier.
     * 
     */
    @JsonProperty("groupControlIdentifier")
    public void setGroupControlIdentifier(String groupControlIdentifier) {
        this.groupControlIdentifier = groupControlIdentifier;
    }

    public SapEDIControlExtensionTypeDefinition withGroupControlIdentifier(String groupControlIdentifier) {
        this.groupControlIdentifier = groupControlIdentifier;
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

    public SapEDIControlExtensionTypeDefinition withAdditionalProperty(String name, Object value) {
        this.additionalProperties.put(name, value);
        return this;
    }

    @Override
    public String toString() {
        StringBuilder sb = new StringBuilder();
        sb.append(SapEDIControlExtensionTypeDefinition.class.getName()).append('@').append(Integer.toHexString(System.identityHashCode(this))).append('[');
        sb.append("interchangeControlIdentifier");
        sb.append('=');
        sb.append(((this.interchangeControlIdentifier == null)?"<null>":this.interchangeControlIdentifier));
        sb.append(',');
        sb.append("ediMessageVersionCode");
        sb.append('=');
        sb.append(((this.ediMessageVersionCode == null)?"<null>":this.ediMessageVersionCode));
        sb.append(',');
        sb.append("archiveReferenceIdentifier");
        sb.append('=');
        sb.append(((this.archiveReferenceIdentifier == null)?"<null>":this.archiveReferenceIdentifier));
        sb.append(',');
        sb.append("ediStandardCode");
        sb.append('=');
        sb.append(((this.ediStandardCode == null)?"<null>":this.ediStandardCode));
        sb.append(',');
        sb.append("transactionControlIdentifier");
        sb.append('=');
        sb.append(((this.transactionControlIdentifier == null)?"<null>":this.transactionControlIdentifier));
        sb.append(',');
        sb.append("ediTransactionType");
        sb.append('=');
        sb.append(((this.ediTransactionType == null)?"<null>":this.ediTransactionType));
        sb.append(',');
        sb.append("groupControlIdentifier");
        sb.append('=');
        sb.append(((this.groupControlIdentifier == null)?"<null>":this.groupControlIdentifier));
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
        result = ((result* 31)+((this.interchangeControlIdentifier == null)? 0 :this.interchangeControlIdentifier.hashCode()));
        result = ((result* 31)+((this.ediMessageVersionCode == null)? 0 :this.ediMessageVersionCode.hashCode()));
        result = ((result* 31)+((this.archiveReferenceIdentifier == null)? 0 :this.archiveReferenceIdentifier.hashCode()));
        result = ((result* 31)+((this.ediStandardCode == null)? 0 :this.ediStandardCode.hashCode()));
        result = ((result* 31)+((this.transactionControlIdentifier == null)? 0 :this.transactionControlIdentifier.hashCode()));
        result = ((result* 31)+((this.ediTransactionType == null)? 0 :this.ediTransactionType.hashCode()));
        result = ((result* 31)+((this.additionalProperties == null)? 0 :this.additionalProperties.hashCode()));
        result = ((result* 31)+((this.groupControlIdentifier == null)? 0 :this.groupControlIdentifier.hashCode()));
        return result;
    }

    @Override
    public boolean equals(Object other) {
        if (other == this) {
            return true;
        }
        if ((other instanceof SapEDIControlExtensionTypeDefinition) == false) {
            return false;
        }
        SapEDIControlExtensionTypeDefinition rhs = ((SapEDIControlExtensionTypeDefinition) other);
        return (((((((((this.interchangeControlIdentifier == rhs.interchangeControlIdentifier)||((this.interchangeControlIdentifier!= null)&&this.interchangeControlIdentifier.equals(rhs.interchangeControlIdentifier)))&&((this.ediMessageVersionCode == rhs.ediMessageVersionCode)||((this.ediMessageVersionCode!= null)&&this.ediMessageVersionCode.equals(rhs.ediMessageVersionCode))))&&((this.archiveReferenceIdentifier == rhs.archiveReferenceIdentifier)||((this.archiveReferenceIdentifier!= null)&&this.archiveReferenceIdentifier.equals(rhs.archiveReferenceIdentifier))))&&((this.ediStandardCode == rhs.ediStandardCode)||((this.ediStandardCode!= null)&&this.ediStandardCode.equals(rhs.ediStandardCode))))&&((this.transactionControlIdentifier == rhs.transactionControlIdentifier)||((this.transactionControlIdentifier!= null)&&this.transactionControlIdentifier.equals(rhs.transactionControlIdentifier))))&&((this.ediTransactionType == rhs.ediTransactionType)||((this.ediTransactionType!= null)&&this.ediTransactionType.equals(rhs.ediTransactionType))))&&((this.additionalProperties == rhs.additionalProperties)||((this.additionalProperties!= null)&&this.additionalProperties.equals(rhs.additionalProperties))))&&((this.groupControlIdentifier == rhs.groupControlIdentifier)||((this.groupControlIdentifier!= null)&&this.groupControlIdentifier.equals(rhs.groupControlIdentifier))));
    }

}
