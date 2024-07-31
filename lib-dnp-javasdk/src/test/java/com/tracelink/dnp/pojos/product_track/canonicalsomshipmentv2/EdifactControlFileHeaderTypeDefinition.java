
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
 * EDIFACT Control File Header Type Definition.
 * EDIFACT Control File Header Type Definition.
 * 
 */
@JsonInclude(JsonInclude.Include.NON_NULL)
@JsonPropertyOrder({
    "edifactMessageHeader",
    "edifactInterchangeHeader",
    "edifactEnvelopeTrailerSegments",
    "edifactGroupHeader"
})
public class EdifactControlFileHeaderTypeDefinition {

    /**
     * EDIFACT Message Header Type Definition.
     * EDIFACT Message Header Type Definition.
     * 
     */
    @JsonProperty("edifactMessageHeader")
    @JsonPropertyDescription("EDIFACT Message Header Type Definition")
    private EdifactMessageHeaderTypeDefinition edifactMessageHeader;
    /**
     * EDIFACT Interchange Header Type Definition.
     * EDIFACT Interchange Header Type Definition.
     * 
     */
    @JsonProperty("edifactInterchangeHeader")
    @JsonPropertyDescription("EDIFACT Interchange Header Type Definition")
    private EdifactInterchangeHeaderTypeDefinition edifactInterchangeHeader;
    @JsonProperty("edifactEnvelopeTrailerSegments")
    private List<EdifactEnvelopeTrailerSegmentsTypeDefinition> edifactEnvelopeTrailerSegments = new ArrayList<EdifactEnvelopeTrailerSegmentsTypeDefinition>();
    /**
     * EDIFACT Group Header Type Definition.
     * EDIFACT Group Header Type Definition.
     * 
     */
    @JsonProperty("edifactGroupHeader")
    @JsonPropertyDescription("EDIFACT Group Header Type Definition")
    private EdifactGroupHeaderTypeDefinition edifactGroupHeader;
    @JsonIgnore
    private Map<String, Object> additionalProperties = new HashMap<String, Object>();

    /**
     * EDIFACT Message Header Type Definition.
     * EDIFACT Message Header Type Definition.
     * 
     */
    @JsonProperty("edifactMessageHeader")
    public EdifactMessageHeaderTypeDefinition getEdifactMessageHeader() {
        return edifactMessageHeader;
    }

    /**
     * EDIFACT Message Header Type Definition.
     * EDIFACT Message Header Type Definition.
     * 
     */
    @JsonProperty("edifactMessageHeader")
    public void setEdifactMessageHeader(EdifactMessageHeaderTypeDefinition edifactMessageHeader) {
        this.edifactMessageHeader = edifactMessageHeader;
    }

    public EdifactControlFileHeaderTypeDefinition withEdifactMessageHeader(EdifactMessageHeaderTypeDefinition edifactMessageHeader) {
        this.edifactMessageHeader = edifactMessageHeader;
        return this;
    }

    /**
     * EDIFACT Interchange Header Type Definition.
     * EDIFACT Interchange Header Type Definition.
     * 
     */
    @JsonProperty("edifactInterchangeHeader")
    public EdifactInterchangeHeaderTypeDefinition getEdifactInterchangeHeader() {
        return edifactInterchangeHeader;
    }

    /**
     * EDIFACT Interchange Header Type Definition.
     * EDIFACT Interchange Header Type Definition.
     * 
     */
    @JsonProperty("edifactInterchangeHeader")
    public void setEdifactInterchangeHeader(EdifactInterchangeHeaderTypeDefinition edifactInterchangeHeader) {
        this.edifactInterchangeHeader = edifactInterchangeHeader;
    }

    public EdifactControlFileHeaderTypeDefinition withEdifactInterchangeHeader(EdifactInterchangeHeaderTypeDefinition edifactInterchangeHeader) {
        this.edifactInterchangeHeader = edifactInterchangeHeader;
        return this;
    }

    @JsonProperty("edifactEnvelopeTrailerSegments")
    public List<EdifactEnvelopeTrailerSegmentsTypeDefinition> getEdifactEnvelopeTrailerSegments() {
        return edifactEnvelopeTrailerSegments;
    }

    @JsonProperty("edifactEnvelopeTrailerSegments")
    public void setEdifactEnvelopeTrailerSegments(List<EdifactEnvelopeTrailerSegmentsTypeDefinition> edifactEnvelopeTrailerSegments) {
        this.edifactEnvelopeTrailerSegments = edifactEnvelopeTrailerSegments;
    }

    public EdifactControlFileHeaderTypeDefinition withEdifactEnvelopeTrailerSegments(List<EdifactEnvelopeTrailerSegmentsTypeDefinition> edifactEnvelopeTrailerSegments) {
        this.edifactEnvelopeTrailerSegments = edifactEnvelopeTrailerSegments;
        return this;
    }

    /**
     * EDIFACT Group Header Type Definition.
     * EDIFACT Group Header Type Definition.
     * 
     */
    @JsonProperty("edifactGroupHeader")
    public EdifactGroupHeaderTypeDefinition getEdifactGroupHeader() {
        return edifactGroupHeader;
    }

    /**
     * EDIFACT Group Header Type Definition.
     * EDIFACT Group Header Type Definition.
     * 
     */
    @JsonProperty("edifactGroupHeader")
    public void setEdifactGroupHeader(EdifactGroupHeaderTypeDefinition edifactGroupHeader) {
        this.edifactGroupHeader = edifactGroupHeader;
    }

    public EdifactControlFileHeaderTypeDefinition withEdifactGroupHeader(EdifactGroupHeaderTypeDefinition edifactGroupHeader) {
        this.edifactGroupHeader = edifactGroupHeader;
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

    public EdifactControlFileHeaderTypeDefinition withAdditionalProperty(String name, Object value) {
        this.additionalProperties.put(name, value);
        return this;
    }

    @Override
    public String toString() {
        StringBuilder sb = new StringBuilder();
        sb.append(EdifactControlFileHeaderTypeDefinition.class.getName()).append('@').append(Integer.toHexString(System.identityHashCode(this))).append('[');
        sb.append("edifactMessageHeader");
        sb.append('=');
        sb.append(((this.edifactMessageHeader == null)?"<null>":this.edifactMessageHeader));
        sb.append(',');
        sb.append("edifactInterchangeHeader");
        sb.append('=');
        sb.append(((this.edifactInterchangeHeader == null)?"<null>":this.edifactInterchangeHeader));
        sb.append(',');
        sb.append("edifactEnvelopeTrailerSegments");
        sb.append('=');
        sb.append(((this.edifactEnvelopeTrailerSegments == null)?"<null>":this.edifactEnvelopeTrailerSegments));
        sb.append(',');
        sb.append("edifactGroupHeader");
        sb.append('=');
        sb.append(((this.edifactGroupHeader == null)?"<null>":this.edifactGroupHeader));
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
        result = ((result* 31)+((this.edifactInterchangeHeader == null)? 0 :this.edifactInterchangeHeader.hashCode()));
        result = ((result* 31)+((this.edifactEnvelopeTrailerSegments == null)? 0 :this.edifactEnvelopeTrailerSegments.hashCode()));
        result = ((result* 31)+((this.additionalProperties == null)? 0 :this.additionalProperties.hashCode()));
        result = ((result* 31)+((this.edifactMessageHeader == null)? 0 :this.edifactMessageHeader.hashCode()));
        result = ((result* 31)+((this.edifactGroupHeader == null)? 0 :this.edifactGroupHeader.hashCode()));
        return result;
    }

    @Override
    public boolean equals(Object other) {
        if (other == this) {
            return true;
        }
        if ((other instanceof EdifactControlFileHeaderTypeDefinition) == false) {
            return false;
        }
        EdifactControlFileHeaderTypeDefinition rhs = ((EdifactControlFileHeaderTypeDefinition) other);
        return ((((((this.edifactInterchangeHeader == rhs.edifactInterchangeHeader)||((this.edifactInterchangeHeader!= null)&&this.edifactInterchangeHeader.equals(rhs.edifactInterchangeHeader)))&&((this.edifactEnvelopeTrailerSegments == rhs.edifactEnvelopeTrailerSegments)||((this.edifactEnvelopeTrailerSegments!= null)&&this.edifactEnvelopeTrailerSegments.equals(rhs.edifactEnvelopeTrailerSegments))))&&((this.additionalProperties == rhs.additionalProperties)||((this.additionalProperties!= null)&&this.additionalProperties.equals(rhs.additionalProperties))))&&((this.edifactMessageHeader == rhs.edifactMessageHeader)||((this.edifactMessageHeader!= null)&&this.edifactMessageHeader.equals(rhs.edifactMessageHeader))))&&((this.edifactGroupHeader == rhs.edifactGroupHeader)||((this.edifactGroupHeader!= null)&&this.edifactGroupHeader.equals(rhs.edifactGroupHeader))));
    }

}
