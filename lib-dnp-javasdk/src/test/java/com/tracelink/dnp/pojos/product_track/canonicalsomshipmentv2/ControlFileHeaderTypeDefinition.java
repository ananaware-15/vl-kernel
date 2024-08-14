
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
 * Control File Header Type Definition.
 * Control File Header Type Definition.
 * 
 */
@JsonInclude(JsonInclude.Include.NON_NULL)
@JsonPropertyOrder({
    "fileReceiverNumber",
    "fileControlNumber",
    "fileDateTime",
    "edifactControlFileHeader",
    "sapControlFileHeader",
    "linkIdentifier",
    "b2bTransactionTypeName",
    "fileSenderNumber",
    "x12ControlFileHeader"
})
public class ControlFileHeaderTypeDefinition {

    /**
     * File Receiver Number.
     * File Receiver Number.
     * 
     */
    @JsonProperty("fileReceiverNumber")
    @JsonPropertyDescription("File Receiver Number")
    private String fileReceiverNumber;
    /**
     * File Control Number.
     * File Control Number.
     * 
     */
    @JsonProperty("fileControlNumber")
    @JsonPropertyDescription("File Control Number")
    private String fileControlNumber;
    /**
     * File Date Time.
     * File Date Time.
     * 
     */
    @JsonProperty("fileDateTime")
    @JsonPropertyDescription("File Date Time")
    private String fileDateTime;
    /**
     * EDIFACT Control File Header Type Definition.
     * EDIFACT Control File Header Type Definition.
     * 
     */
    @JsonProperty("edifactControlFileHeader")
    @JsonPropertyDescription("EDIFACT Control File Header Type Definition")
    private EdifactControlFileHeaderTypeDefinition edifactControlFileHeader;
    /**
     * SAP Control File Header Type Definition.
     * SAP Control File Header Type Definition.
     * 
     */
    @JsonProperty("sapControlFileHeader")
    @JsonPropertyDescription("SAP Control File Header Type Definition")
    private SapControlFileHeaderTypeDefinition sapControlFileHeader;
    /**
     * Link Identifier.
     * Link Identifier.
     * 
     */
    @JsonProperty("linkIdentifier")
    @JsonPropertyDescription("Link Identifier")
    private String linkIdentifier;
    /**
     * B2b Transaction Type Name.
     * B2b Transaction Type Name.
     * 
     */
    @JsonProperty("b2bTransactionTypeName")
    @JsonPropertyDescription("B2b Transaction Type Name")
    private String b2bTransactionTypeName;
    /**
     * File Sender Number.
     * File Sender Number.
     * 
     */
    @JsonProperty("fileSenderNumber")
    @JsonPropertyDescription("File Sender Number")
    private String fileSenderNumber;
    /**
     * X12 Control File Header Type Definition.
     * X12 Control File Header Type Definition.
     * 
     */
    @JsonProperty("x12ControlFileHeader")
    @JsonPropertyDescription("X12 Control File Header Type Definition")
    private X12ControlFileHeaderTypeDefinition x12ControlFileHeader;
    @JsonIgnore
    private Map<String, Object> additionalProperties = new HashMap<String, Object>();

    /**
     * File Receiver Number.
     * File Receiver Number.
     * 
     */
    @JsonProperty("fileReceiverNumber")
    public String getFileReceiverNumber() {
        return fileReceiverNumber;
    }

    /**
     * File Receiver Number.
     * File Receiver Number.
     * 
     */
    @JsonProperty("fileReceiverNumber")
    public void setFileReceiverNumber(String fileReceiverNumber) {
        this.fileReceiverNumber = fileReceiverNumber;
    }

    public ControlFileHeaderTypeDefinition withFileReceiverNumber(String fileReceiverNumber) {
        this.fileReceiverNumber = fileReceiverNumber;
        return this;
    }

    /**
     * File Control Number.
     * File Control Number.
     * 
     */
    @JsonProperty("fileControlNumber")
    public String getFileControlNumber() {
        return fileControlNumber;
    }

    /**
     * File Control Number.
     * File Control Number.
     * 
     */
    @JsonProperty("fileControlNumber")
    public void setFileControlNumber(String fileControlNumber) {
        this.fileControlNumber = fileControlNumber;
    }

    public ControlFileHeaderTypeDefinition withFileControlNumber(String fileControlNumber) {
        this.fileControlNumber = fileControlNumber;
        return this;
    }

    /**
     * File Date Time.
     * File Date Time.
     * 
     */
    @JsonProperty("fileDateTime")
    public String getFileDateTime() {
        return fileDateTime;
    }

    /**
     * File Date Time.
     * File Date Time.
     * 
     */
    @JsonProperty("fileDateTime")
    public void setFileDateTime(String fileDateTime) {
        this.fileDateTime = fileDateTime;
    }

    public ControlFileHeaderTypeDefinition withFileDateTime(String fileDateTime) {
        this.fileDateTime = fileDateTime;
        return this;
    }

    /**
     * EDIFACT Control File Header Type Definition.
     * EDIFACT Control File Header Type Definition.
     * 
     */
    @JsonProperty("edifactControlFileHeader")
    public EdifactControlFileHeaderTypeDefinition getEdifactControlFileHeader() {
        return edifactControlFileHeader;
    }

    /**
     * EDIFACT Control File Header Type Definition.
     * EDIFACT Control File Header Type Definition.
     * 
     */
    @JsonProperty("edifactControlFileHeader")
    public void setEdifactControlFileHeader(EdifactControlFileHeaderTypeDefinition edifactControlFileHeader) {
        this.edifactControlFileHeader = edifactControlFileHeader;
    }

    public ControlFileHeaderTypeDefinition withEdifactControlFileHeader(EdifactControlFileHeaderTypeDefinition edifactControlFileHeader) {
        this.edifactControlFileHeader = edifactControlFileHeader;
        return this;
    }

    /**
     * SAP Control File Header Type Definition.
     * SAP Control File Header Type Definition.
     * 
     */
    @JsonProperty("sapControlFileHeader")
    public SapControlFileHeaderTypeDefinition getSapControlFileHeader() {
        return sapControlFileHeader;
    }

    /**
     * SAP Control File Header Type Definition.
     * SAP Control File Header Type Definition.
     * 
     */
    @JsonProperty("sapControlFileHeader")
    public void setSapControlFileHeader(SapControlFileHeaderTypeDefinition sapControlFileHeader) {
        this.sapControlFileHeader = sapControlFileHeader;
    }

    public ControlFileHeaderTypeDefinition withSapControlFileHeader(SapControlFileHeaderTypeDefinition sapControlFileHeader) {
        this.sapControlFileHeader = sapControlFileHeader;
        return this;
    }

    /**
     * Link Identifier.
     * Link Identifier.
     * 
     */
    @JsonProperty("linkIdentifier")
    public String getLinkIdentifier() {
        return linkIdentifier;
    }

    /**
     * Link Identifier.
     * Link Identifier.
     * 
     */
    @JsonProperty("linkIdentifier")
    public void setLinkIdentifier(String linkIdentifier) {
        this.linkIdentifier = linkIdentifier;
    }

    public ControlFileHeaderTypeDefinition withLinkIdentifier(String linkIdentifier) {
        this.linkIdentifier = linkIdentifier;
        return this;
    }

    /**
     * B2b Transaction Type Name.
     * B2b Transaction Type Name.
     * 
     */
    @JsonProperty("b2bTransactionTypeName")
    public String getB2bTransactionTypeName() {
        return b2bTransactionTypeName;
    }

    /**
     * B2b Transaction Type Name.
     * B2b Transaction Type Name.
     * 
     */
    @JsonProperty("b2bTransactionTypeName")
    public void setB2bTransactionTypeName(String b2bTransactionTypeName) {
        this.b2bTransactionTypeName = b2bTransactionTypeName;
    }

    public ControlFileHeaderTypeDefinition withB2bTransactionTypeName(String b2bTransactionTypeName) {
        this.b2bTransactionTypeName = b2bTransactionTypeName;
        return this;
    }

    /**
     * File Sender Number.
     * File Sender Number.
     * 
     */
    @JsonProperty("fileSenderNumber")
    public String getFileSenderNumber() {
        return fileSenderNumber;
    }

    /**
     * File Sender Number.
     * File Sender Number.
     * 
     */
    @JsonProperty("fileSenderNumber")
    public void setFileSenderNumber(String fileSenderNumber) {
        this.fileSenderNumber = fileSenderNumber;
    }

    public ControlFileHeaderTypeDefinition withFileSenderNumber(String fileSenderNumber) {
        this.fileSenderNumber = fileSenderNumber;
        return this;
    }

    /**
     * X12 Control File Header Type Definition.
     * X12 Control File Header Type Definition.
     * 
     */
    @JsonProperty("x12ControlFileHeader")
    public X12ControlFileHeaderTypeDefinition getX12ControlFileHeader() {
        return x12ControlFileHeader;
    }

    /**
     * X12 Control File Header Type Definition.
     * X12 Control File Header Type Definition.
     * 
     */
    @JsonProperty("x12ControlFileHeader")
    public void setX12ControlFileHeader(X12ControlFileHeaderTypeDefinition x12ControlFileHeader) {
        this.x12ControlFileHeader = x12ControlFileHeader;
    }

    public ControlFileHeaderTypeDefinition withX12ControlFileHeader(X12ControlFileHeaderTypeDefinition x12ControlFileHeader) {
        this.x12ControlFileHeader = x12ControlFileHeader;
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

    public ControlFileHeaderTypeDefinition withAdditionalProperty(String name, Object value) {
        this.additionalProperties.put(name, value);
        return this;
    }

    @Override
    public String toString() {
        StringBuilder sb = new StringBuilder();
        sb.append(ControlFileHeaderTypeDefinition.class.getName()).append('@').append(Integer.toHexString(System.identityHashCode(this))).append('[');
        sb.append("fileReceiverNumber");
        sb.append('=');
        sb.append(((this.fileReceiverNumber == null)?"<null>":this.fileReceiverNumber));
        sb.append(',');
        sb.append("fileControlNumber");
        sb.append('=');
        sb.append(((this.fileControlNumber == null)?"<null>":this.fileControlNumber));
        sb.append(',');
        sb.append("fileDateTime");
        sb.append('=');
        sb.append(((this.fileDateTime == null)?"<null>":this.fileDateTime));
        sb.append(',');
        sb.append("edifactControlFileHeader");
        sb.append('=');
        sb.append(((this.edifactControlFileHeader == null)?"<null>":this.edifactControlFileHeader));
        sb.append(',');
        sb.append("sapControlFileHeader");
        sb.append('=');
        sb.append(((this.sapControlFileHeader == null)?"<null>":this.sapControlFileHeader));
        sb.append(',');
        sb.append("linkIdentifier");
        sb.append('=');
        sb.append(((this.linkIdentifier == null)?"<null>":this.linkIdentifier));
        sb.append(',');
        sb.append("b2bTransactionTypeName");
        sb.append('=');
        sb.append(((this.b2bTransactionTypeName == null)?"<null>":this.b2bTransactionTypeName));
        sb.append(',');
        sb.append("fileSenderNumber");
        sb.append('=');
        sb.append(((this.fileSenderNumber == null)?"<null>":this.fileSenderNumber));
        sb.append(',');
        sb.append("x12ControlFileHeader");
        sb.append('=');
        sb.append(((this.x12ControlFileHeader == null)?"<null>":this.x12ControlFileHeader));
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
        result = ((result* 31)+((this.fileReceiverNumber == null)? 0 :this.fileReceiverNumber.hashCode()));
        result = ((result* 31)+((this.fileControlNumber == null)? 0 :this.fileControlNumber.hashCode()));
        result = ((result* 31)+((this.fileDateTime == null)? 0 :this.fileDateTime.hashCode()));
        result = ((result* 31)+((this.edifactControlFileHeader == null)? 0 :this.edifactControlFileHeader.hashCode()));
        result = ((result* 31)+((this.sapControlFileHeader == null)? 0 :this.sapControlFileHeader.hashCode()));
        result = ((result* 31)+((this.linkIdentifier == null)? 0 :this.linkIdentifier.hashCode()));
        result = ((result* 31)+((this.b2bTransactionTypeName == null)? 0 :this.b2bTransactionTypeName.hashCode()));
        result = ((result* 31)+((this.additionalProperties == null)? 0 :this.additionalProperties.hashCode()));
        result = ((result* 31)+((this.fileSenderNumber == null)? 0 :this.fileSenderNumber.hashCode()));
        result = ((result* 31)+((this.x12ControlFileHeader == null)? 0 :this.x12ControlFileHeader.hashCode()));
        return result;
    }

    @Override
    public boolean equals(Object other) {
        if (other == this) {
            return true;
        }
        if ((other instanceof ControlFileHeaderTypeDefinition) == false) {
            return false;
        }
        ControlFileHeaderTypeDefinition rhs = ((ControlFileHeaderTypeDefinition) other);
        return (((((((((((this.fileReceiverNumber == rhs.fileReceiverNumber)||((this.fileReceiverNumber!= null)&&this.fileReceiverNumber.equals(rhs.fileReceiverNumber)))&&((this.fileControlNumber == rhs.fileControlNumber)||((this.fileControlNumber!= null)&&this.fileControlNumber.equals(rhs.fileControlNumber))))&&((this.fileDateTime == rhs.fileDateTime)||((this.fileDateTime!= null)&&this.fileDateTime.equals(rhs.fileDateTime))))&&((this.edifactControlFileHeader == rhs.edifactControlFileHeader)||((this.edifactControlFileHeader!= null)&&this.edifactControlFileHeader.equals(rhs.edifactControlFileHeader))))&&((this.sapControlFileHeader == rhs.sapControlFileHeader)||((this.sapControlFileHeader!= null)&&this.sapControlFileHeader.equals(rhs.sapControlFileHeader))))&&((this.linkIdentifier == rhs.linkIdentifier)||((this.linkIdentifier!= null)&&this.linkIdentifier.equals(rhs.linkIdentifier))))&&((this.b2bTransactionTypeName == rhs.b2bTransactionTypeName)||((this.b2bTransactionTypeName!= null)&&this.b2bTransactionTypeName.equals(rhs.b2bTransactionTypeName))))&&((this.additionalProperties == rhs.additionalProperties)||((this.additionalProperties!= null)&&this.additionalProperties.equals(rhs.additionalProperties))))&&((this.fileSenderNumber == rhs.fileSenderNumber)||((this.fileSenderNumber!= null)&&this.fileSenderNumber.equals(rhs.fileSenderNumber))))&&((this.x12ControlFileHeader == rhs.x12ControlFileHeader)||((this.x12ControlFileHeader!= null)&&this.x12ControlFileHeader.equals(rhs.x12ControlFileHeader))));
    }

}
