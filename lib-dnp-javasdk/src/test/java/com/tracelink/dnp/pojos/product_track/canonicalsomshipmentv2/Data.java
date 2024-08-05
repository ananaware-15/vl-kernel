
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

@JsonInclude(JsonInclude.Include.NON_NULL)
@JsonPropertyOrder({
    "controlFileHeader",
    "messageBody",
    "customFields"
})
public class Data {

    /**
     * Control File Header Type Definition.
     * Control File Header Type Definition.
     * 
     */
    @JsonProperty("controlFileHeader")
    @JsonPropertyDescription("Control File Header Type Definition")
    private ControlFileHeaderTypeDefinition controlFileHeader;
    /**
     * SOM Event Message Body Type Definition.
     * SOM Event Message Body Type Definition.
     * 
     */
    @JsonProperty("messageBody")
    @JsonPropertyDescription("SOM Event Message Body Type Definition")
    private SomEventMessageBodyTypeDefinition messageBody;
    @JsonProperty("customFields")
    private List<NameValueTypeDefinition> customFields = new ArrayList<NameValueTypeDefinition>();
    @JsonIgnore
    private Map<String, Object> additionalProperties = new HashMap<String, Object>();

    /**
     * Control File Header Type Definition.
     * Control File Header Type Definition.
     * 
     */
    @JsonProperty("controlFileHeader")
    public ControlFileHeaderTypeDefinition getControlFileHeader() {
        return controlFileHeader;
    }

    /**
     * Control File Header Type Definition.
     * Control File Header Type Definition.
     * 
     */
    @JsonProperty("controlFileHeader")
    public void setControlFileHeader(ControlFileHeaderTypeDefinition controlFileHeader) {
        this.controlFileHeader = controlFileHeader;
    }

    public Data withControlFileHeader(ControlFileHeaderTypeDefinition controlFileHeader) {
        this.controlFileHeader = controlFileHeader;
        return this;
    }

    /**
     * SOM Event Message Body Type Definition.
     * SOM Event Message Body Type Definition.
     * 
     */
    @JsonProperty("messageBody")
    public SomEventMessageBodyTypeDefinition getMessageBody() {
        return messageBody;
    }

    /**
     * SOM Event Message Body Type Definition.
     * SOM Event Message Body Type Definition.
     * 
     */
    @JsonProperty("messageBody")
    public void setMessageBody(SomEventMessageBodyTypeDefinition messageBody) {
        this.messageBody = messageBody;
    }

    public Data withMessageBody(SomEventMessageBodyTypeDefinition messageBody) {
        this.messageBody = messageBody;
        return this;
    }

    @JsonProperty("customFields")
    public List<NameValueTypeDefinition> getCustomFields() {
        return customFields;
    }

    @JsonProperty("customFields")
    public void setCustomFields(List<NameValueTypeDefinition> customFields) {
        this.customFields = customFields;
    }

    public Data withCustomFields(List<NameValueTypeDefinition> customFields) {
        this.customFields = customFields;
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

    public Data withAdditionalProperty(String name, Object value) {
        this.additionalProperties.put(name, value);
        return this;
    }

    @Override
    public String toString() {
        StringBuilder sb = new StringBuilder();
        sb.append(Data.class.getName()).append('@').append(Integer.toHexString(System.identityHashCode(this))).append('[');
        sb.append("controlFileHeader");
        sb.append('=');
        sb.append(((this.controlFileHeader == null)?"<null>":this.controlFileHeader));
        sb.append(',');
        sb.append("messageBody");
        sb.append('=');
        sb.append(((this.messageBody == null)?"<null>":this.messageBody));
        sb.append(',');
        sb.append("customFields");
        sb.append('=');
        sb.append(((this.customFields == null)?"<null>":this.customFields));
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
        result = ((result* 31)+((this.controlFileHeader == null)? 0 :this.controlFileHeader.hashCode()));
        result = ((result* 31)+((this.additionalProperties == null)? 0 :this.additionalProperties.hashCode()));
        result = ((result* 31)+((this.messageBody == null)? 0 :this.messageBody.hashCode()));
        result = ((result* 31)+((this.customFields == null)? 0 :this.customFields.hashCode()));
        return result;
    }

    @Override
    public boolean equals(Object other) {
        if (other == this) {
            return true;
        }
        if ((other instanceof Data) == false) {
            return false;
        }
        Data rhs = ((Data) other);
        return (((((this.controlFileHeader == rhs.controlFileHeader)||((this.controlFileHeader!= null)&&this.controlFileHeader.equals(rhs.controlFileHeader)))&&((this.additionalProperties == rhs.additionalProperties)||((this.additionalProperties!= null)&&this.additionalProperties.equals(rhs.additionalProperties))))&&((this.messageBody == rhs.messageBody)||((this.messageBody!= null)&&this.messageBody.equals(rhs.messageBody))))&&((this.customFields == rhs.customFields)||((this.customFields!= null)&&this.customFields.equals(rhs.customFields))));
    }

}
