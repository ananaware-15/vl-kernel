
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
 * SOM Commission Event Detail Type Definition.
 * SOM Commission Event Detail Type Definition.
 * 
 */
@JsonInclude(JsonInclude.Include.NON_NULL)
@JsonPropertyOrder({
    "eventDateTime",
    "eventTimeZoneOffset",
    "filterValue",
    "serialNumberList",
    "packagingLevel"
})
public class SomCommissionEventDetailTypeDefinition {

    /**
     * Event Date Time.
     * Event Date Time.
     * 
     */
    @JsonProperty("eventDateTime")
    @JsonPropertyDescription("Event Date Time")
    private String eventDateTime;
    /**
     * Event Time Zone Offset.
     * Event Time Zone Offset.
     * 
     */
    @JsonProperty("eventTimeZoneOffset")
    @JsonPropertyDescription("Event Time Zone Offset")
    private String eventTimeZoneOffset;
    /**
     * Filter Value.
     * Filter Value.
     * 
     */
    @JsonProperty("filterValue")
    @JsonPropertyDescription("Filter Value")
    private String filterValue;
    @JsonProperty("serialNumberList")
    private List<NamedSerialNumberListTypeDefinition> serialNumberList = new ArrayList<NamedSerialNumberListTypeDefinition>();
    /**
     * Packaging Level.
     * Packaging Level.
     * 
     */
    @JsonProperty("packagingLevel")
    @JsonPropertyDescription("Packaging Level")
    private String packagingLevel;
    @JsonIgnore
    private Map<String, Object> additionalProperties = new HashMap<String, Object>();

    /**
     * Event Date Time.
     * Event Date Time.
     * 
     */
    @JsonProperty("eventDateTime")
    public String getEventDateTime() {
        return eventDateTime;
    }

    /**
     * Event Date Time.
     * Event Date Time.
     * 
     */
    @JsonProperty("eventDateTime")
    public void setEventDateTime(String eventDateTime) {
        this.eventDateTime = eventDateTime;
    }

    public SomCommissionEventDetailTypeDefinition withEventDateTime(String eventDateTime) {
        this.eventDateTime = eventDateTime;
        return this;
    }

    /**
     * Event Time Zone Offset.
     * Event Time Zone Offset.
     * 
     */
    @JsonProperty("eventTimeZoneOffset")
    public String getEventTimeZoneOffset() {
        return eventTimeZoneOffset;
    }

    /**
     * Event Time Zone Offset.
     * Event Time Zone Offset.
     * 
     */
    @JsonProperty("eventTimeZoneOffset")
    public void setEventTimeZoneOffset(String eventTimeZoneOffset) {
        this.eventTimeZoneOffset = eventTimeZoneOffset;
    }

    public SomCommissionEventDetailTypeDefinition withEventTimeZoneOffset(String eventTimeZoneOffset) {
        this.eventTimeZoneOffset = eventTimeZoneOffset;
        return this;
    }

    /**
     * Filter Value.
     * Filter Value.
     * 
     */
    @JsonProperty("filterValue")
    public String getFilterValue() {
        return filterValue;
    }

    /**
     * Filter Value.
     * Filter Value.
     * 
     */
    @JsonProperty("filterValue")
    public void setFilterValue(String filterValue) {
        this.filterValue = filterValue;
    }

    public SomCommissionEventDetailTypeDefinition withFilterValue(String filterValue) {
        this.filterValue = filterValue;
        return this;
    }

    @JsonProperty("serialNumberList")
    public List<NamedSerialNumberListTypeDefinition> getSerialNumberList() {
        return serialNumberList;
    }

    @JsonProperty("serialNumberList")
    public void setSerialNumberList(List<NamedSerialNumberListTypeDefinition> serialNumberList) {
        this.serialNumberList = serialNumberList;
    }

    public SomCommissionEventDetailTypeDefinition withSerialNumberList(List<NamedSerialNumberListTypeDefinition> serialNumberList) {
        this.serialNumberList = serialNumberList;
        return this;
    }

    /**
     * Packaging Level.
     * Packaging Level.
     * 
     */
    @JsonProperty("packagingLevel")
    public String getPackagingLevel() {
        return packagingLevel;
    }

    /**
     * Packaging Level.
     * Packaging Level.
     * 
     */
    @JsonProperty("packagingLevel")
    public void setPackagingLevel(String packagingLevel) {
        this.packagingLevel = packagingLevel;
    }

    public SomCommissionEventDetailTypeDefinition withPackagingLevel(String packagingLevel) {
        this.packagingLevel = packagingLevel;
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

    public SomCommissionEventDetailTypeDefinition withAdditionalProperty(String name, Object value) {
        this.additionalProperties.put(name, value);
        return this;
    }

    @Override
    public String toString() {
        StringBuilder sb = new StringBuilder();
        sb.append(SomCommissionEventDetailTypeDefinition.class.getName()).append('@').append(Integer.toHexString(System.identityHashCode(this))).append('[');
        sb.append("eventDateTime");
        sb.append('=');
        sb.append(((this.eventDateTime == null)?"<null>":this.eventDateTime));
        sb.append(',');
        sb.append("eventTimeZoneOffset");
        sb.append('=');
        sb.append(((this.eventTimeZoneOffset == null)?"<null>":this.eventTimeZoneOffset));
        sb.append(',');
        sb.append("filterValue");
        sb.append('=');
        sb.append(((this.filterValue == null)?"<null>":this.filterValue));
        sb.append(',');
        sb.append("serialNumberList");
        sb.append('=');
        sb.append(((this.serialNumberList == null)?"<null>":this.serialNumberList));
        sb.append(',');
        sb.append("packagingLevel");
        sb.append('=');
        sb.append(((this.packagingLevel == null)?"<null>":this.packagingLevel));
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
        result = ((result* 31)+((this.eventDateTime == null)? 0 :this.eventDateTime.hashCode()));
        result = ((result* 31)+((this.eventTimeZoneOffset == null)? 0 :this.eventTimeZoneOffset.hashCode()));
        result = ((result* 31)+((this.filterValue == null)? 0 :this.filterValue.hashCode()));
        result = ((result* 31)+((this.serialNumberList == null)? 0 :this.serialNumberList.hashCode()));
        result = ((result* 31)+((this.additionalProperties == null)? 0 :this.additionalProperties.hashCode()));
        result = ((result* 31)+((this.packagingLevel == null)? 0 :this.packagingLevel.hashCode()));
        return result;
    }

    @Override
    public boolean equals(Object other) {
        if (other == this) {
            return true;
        }
        if ((other instanceof SomCommissionEventDetailTypeDefinition) == false) {
            return false;
        }
        SomCommissionEventDetailTypeDefinition rhs = ((SomCommissionEventDetailTypeDefinition) other);
        return (((((((this.eventDateTime == rhs.eventDateTime)||((this.eventDateTime!= null)&&this.eventDateTime.equals(rhs.eventDateTime)))&&((this.eventTimeZoneOffset == rhs.eventTimeZoneOffset)||((this.eventTimeZoneOffset!= null)&&this.eventTimeZoneOffset.equals(rhs.eventTimeZoneOffset))))&&((this.filterValue == rhs.filterValue)||((this.filterValue!= null)&&this.filterValue.equals(rhs.filterValue))))&&((this.serialNumberList == rhs.serialNumberList)||((this.serialNumberList!= null)&&this.serialNumberList.equals(rhs.serialNumberList))))&&((this.additionalProperties == rhs.additionalProperties)||((this.additionalProperties!= null)&&this.additionalProperties.equals(rhs.additionalProperties))))&&((this.packagingLevel == rhs.packagingLevel)||((this.packagingLevel!= null)&&this.packagingLevel.equals(rhs.packagingLevel))));
    }

}
