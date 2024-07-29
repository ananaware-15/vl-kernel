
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
 * EDIFACT Envelope Trailer Segments Type Definition.
 * EDIFACT Envelope Trailer Segments Type Definition.
 * 
 */
@JsonInclude(JsonInclude.Include.NON_NULL)
@JsonPropertyOrder({
    "trailerSegmentType",
    "trailerSegmentIdentifier",
    "trailerSegmentCount"
})
public class EdifactEnvelopeTrailerSegmentsTypeDefinition {

    /**
     * Trailer Segment Type.
     * Trailer Segment Type.
     * 
     */
    @JsonProperty("trailerSegmentType")
    @JsonPropertyDescription("Trailer Segment Type")
    private TrailerSegmentType trailerSegmentType;
    /**
     * Trailer Segment Identifier.
     * Trailer Segment Identifier.
     * 
     */
    @JsonProperty("trailerSegmentIdentifier")
    @JsonPropertyDescription("Trailer Segment Identifier")
    private String trailerSegmentIdentifier;
    /**
     * Trailer Segment Count.
     * Trailer Segment Count.
     * 
     */
    @JsonProperty("trailerSegmentCount")
    @JsonPropertyDescription("Trailer Segment Count")
    private Integer trailerSegmentCount;
    @JsonIgnore
    private Map<String, Object> additionalProperties = new HashMap<String, Object>();

    /**
     * Trailer Segment Type.
     * Trailer Segment Type.
     * 
     */
    @JsonProperty("trailerSegmentType")
    public TrailerSegmentType getTrailerSegmentType() {
        return trailerSegmentType;
    }

    /**
     * Trailer Segment Type.
     * Trailer Segment Type.
     * 
     */
    @JsonProperty("trailerSegmentType")
    public void setTrailerSegmentType(TrailerSegmentType trailerSegmentType) {
        this.trailerSegmentType = trailerSegmentType;
    }

    public EdifactEnvelopeTrailerSegmentsTypeDefinition withTrailerSegmentType(TrailerSegmentType trailerSegmentType) {
        this.trailerSegmentType = trailerSegmentType;
        return this;
    }

    /**
     * Trailer Segment Identifier.
     * Trailer Segment Identifier.
     * 
     */
    @JsonProperty("trailerSegmentIdentifier")
    public String getTrailerSegmentIdentifier() {
        return trailerSegmentIdentifier;
    }

    /**
     * Trailer Segment Identifier.
     * Trailer Segment Identifier.
     * 
     */
    @JsonProperty("trailerSegmentIdentifier")
    public void setTrailerSegmentIdentifier(String trailerSegmentIdentifier) {
        this.trailerSegmentIdentifier = trailerSegmentIdentifier;
    }

    public EdifactEnvelopeTrailerSegmentsTypeDefinition withTrailerSegmentIdentifier(String trailerSegmentIdentifier) {
        this.trailerSegmentIdentifier = trailerSegmentIdentifier;
        return this;
    }

    /**
     * Trailer Segment Count.
     * Trailer Segment Count.
     * 
     */
    @JsonProperty("trailerSegmentCount")
    public Integer getTrailerSegmentCount() {
        return trailerSegmentCount;
    }

    /**
     * Trailer Segment Count.
     * Trailer Segment Count.
     * 
     */
    @JsonProperty("trailerSegmentCount")
    public void setTrailerSegmentCount(Integer trailerSegmentCount) {
        this.trailerSegmentCount = trailerSegmentCount;
    }

    public EdifactEnvelopeTrailerSegmentsTypeDefinition withTrailerSegmentCount(Integer trailerSegmentCount) {
        this.trailerSegmentCount = trailerSegmentCount;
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

    public EdifactEnvelopeTrailerSegmentsTypeDefinition withAdditionalProperty(String name, Object value) {
        this.additionalProperties.put(name, value);
        return this;
    }

    @Override
    public String toString() {
        StringBuilder sb = new StringBuilder();
        sb.append(EdifactEnvelopeTrailerSegmentsTypeDefinition.class.getName()).append('@').append(Integer.toHexString(System.identityHashCode(this))).append('[');
        sb.append("trailerSegmentType");
        sb.append('=');
        sb.append(((this.trailerSegmentType == null)?"<null>":this.trailerSegmentType));
        sb.append(',');
        sb.append("trailerSegmentIdentifier");
        sb.append('=');
        sb.append(((this.trailerSegmentIdentifier == null)?"<null>":this.trailerSegmentIdentifier));
        sb.append(',');
        sb.append("trailerSegmentCount");
        sb.append('=');
        sb.append(((this.trailerSegmentCount == null)?"<null>":this.trailerSegmentCount));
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
        result = ((result* 31)+((this.trailerSegmentIdentifier == null)? 0 :this.trailerSegmentIdentifier.hashCode()));
        result = ((result* 31)+((this.additionalProperties == null)? 0 :this.additionalProperties.hashCode()));
        result = ((result* 31)+((this.trailerSegmentType == null)? 0 :this.trailerSegmentType.hashCode()));
        result = ((result* 31)+((this.trailerSegmentCount == null)? 0 :this.trailerSegmentCount.hashCode()));
        return result;
    }

    @Override
    public boolean equals(Object other) {
        if (other == this) {
            return true;
        }
        if ((other instanceof EdifactEnvelopeTrailerSegmentsTypeDefinition) == false) {
            return false;
        }
        EdifactEnvelopeTrailerSegmentsTypeDefinition rhs = ((EdifactEnvelopeTrailerSegmentsTypeDefinition) other);
        return (((((this.trailerSegmentIdentifier == rhs.trailerSegmentIdentifier)||((this.trailerSegmentIdentifier!= null)&&this.trailerSegmentIdentifier.equals(rhs.trailerSegmentIdentifier)))&&((this.additionalProperties == rhs.additionalProperties)||((this.additionalProperties!= null)&&this.additionalProperties.equals(rhs.additionalProperties))))&&((this.trailerSegmentType == rhs.trailerSegmentType)||((this.trailerSegmentType!= null)&&this.trailerSegmentType.equals(rhs.trailerSegmentType))))&&((this.trailerSegmentCount == rhs.trailerSegmentCount)||((this.trailerSegmentCount!= null)&&this.trailerSegmentCount.equals(rhs.trailerSegmentCount))));
    }


    /**
     * Trailer Segment Type.
     * Trailer Segment Type.
     * 
     */
    @Generated("jsonschema2pojo")
    public enum TrailerSegmentType {

        TRANSACTION("TRANSACTION"),
        GROUP("GROUP"),
        INTERCHANGE("INTERCHANGE");
        private final String value;
        private final static Map<String, TrailerSegmentType> CONSTANTS = new HashMap<String, TrailerSegmentType>();

        static {
            for (TrailerSegmentType c: values()) {
                CONSTANTS.put(c.value, c);
            }
        }

        TrailerSegmentType(String value) {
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
        public static TrailerSegmentType fromValue(String value) {
            TrailerSegmentType constant = CONSTANTS.get(value);
            if (constant == null) {
                throw new IllegalArgumentException(value);
            } else {
                return constant;
            }
        }

    }

}
