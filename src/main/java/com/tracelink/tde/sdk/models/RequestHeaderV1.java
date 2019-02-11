package com.tracelink.tde.sdk.models;

import java.util.HashMap;
import java.util.Map;
import com.fasterxml.jackson.annotation.JsonAnyGetter;
import com.fasterxml.jackson.annotation.JsonAnySetter;
import com.fasterxml.jackson.annotation.JsonIgnore;
import com.fasterxml.jackson.annotation.JsonInclude;
import com.fasterxml.jackson.annotation.JsonProperty;
import com.fasterxml.jackson.annotation.JsonPropertyDescription;
import com.fasterxml.jackson.annotation.JsonPropertyOrder;
import org.apache.commons.lang3.builder.EqualsBuilder;
import org.apache.commons.lang3.builder.HashCodeBuilder;
import org.apache.commons.lang3.builder.ToStringBuilder;

@JsonInclude(JsonInclude.Include.NON_NULL)
@JsonPropertyOrder({
        "headerVersion",
        "eventName",
        "eventVersion",
        "correlationId",
        "licensePlate",
        "localizationCode",
        "isMock",
        "context"})
public class RequestHeaderV1 {

    /**
     * Version
     * <p>
     * Header version
     * (Required)
     *
     */
    @JsonProperty("headerVersion")
    @JsonPropertyDescription("Header version")
    private Integer headerVersion;
    /**
     * Event Name
     * <p>
     * The string representing the event name
     * (Required)
     *
     */
    @JsonProperty("eventName")
    @JsonPropertyDescription("The string representing the event name")
    private String eventName;
    /**
     * Event Version
     * <p>
     * The string representing the event version
     * (Required)
     *
     */
    @JsonProperty("eventVersion")
    @JsonPropertyDescription("The string representing the event version")
    private String eventVersion;
    /**
     * Correlation UUID
     * <p>
     * The unique identifier used to identify which command the responses belong to
     *
     */
    @JsonProperty("correlationId")
    @JsonPropertyDescription("The unique identifier used to identify which command the responses belong to")
    private String correlationId;
    /**
     * Log license plate
     * <p>
     * The log license plate.
     * (Required)
     *
     */
    @JsonProperty("licensePlate")
    @JsonPropertyDescription("The log license plate.")
    private String licensePlate;
    /**
     * Localization Code
     * <p>
     * The language code that this message is localized for.
     *
     */
    @JsonProperty("localizationCode")
    @JsonPropertyDescription("The language code that this message is localized for.")
    private String localizationCode;
    /**
     * Is Mock Message
     * <p>
     * Flag to indicate that message is for test purposes and should return default mock.
     *
     */
    @JsonProperty("isMock")
    @JsonPropertyDescription("Flag to indicate that message is for test purposes and should return default mock.")
    private Boolean isMock;
    /**
     *
     * (Required)
     *
     */
    @JsonProperty("context")
    private ContextV1 context;
    @JsonIgnore
    private Map<String, Object> additionalProperties = new HashMap<String, Object>();

    /**
     * Version
     * <p>
     * Header version
     * (Required)
     *
     * @return Header version
     */
    @JsonProperty("headerVersion")
    public Integer getHeaderVersion() {
        return headerVersion;
    }

    /**
     * Version
     * <p>
     * Header version
     * (Required)
     *
     * @param headerVersion - Header version to set
     */
    @JsonProperty("headerVersion")
    public void setHeaderVersion(Integer headerVersion) {
        this.headerVersion = headerVersion;
    }

    public RequestHeaderV1 withHeaderVersion(Integer headerVersion) {
        this.headerVersion = headerVersion;
        return this;
    }

    /**
     * Event Name
     * <p>
     * The string representing the event name
     * (Required)
     *
     * @return The event name
     */
    @JsonProperty("eventName")
    public String getEventName() {
        return eventName;
    }

    /**
     * Event Name
     * <p>
     * The string representing the event name
     * (Required)
     *
     * @param eventName - The event name to set
     */
    @JsonProperty("eventName")
    public void setEventName(String eventName) {
        this.eventName = eventName;
    }

    public RequestHeaderV1 withEventName(String eventName) {
        this.eventName = eventName;
        return this;
    }

    /**
     * Event Version
     * <p>
     * The string representing the event version
     * (Required)
     *
     * @return The event version
     */
    @JsonProperty("eventVersion")
    public String getEventVersion() {
        return eventVersion;
    }

    /**
     * Event Version
     * <p>
     * The string representing the event version
     * (Required)
     *
     * @param eventVersion - The event version to set
     */
    @JsonProperty("eventVersion")
    public void setEventVersion(String eventVersion) {
        this.eventVersion = eventVersion;
    }

    public RequestHeaderV1 withEventVersion(String eventVersion) {
        this.eventVersion = eventVersion;
        return this;
    }

    /**
     * Correlation UUID
     * <p>
     * The unique identifier used to identify which command the responses belong to
     *
     * @return The correlation ID
     */
    @JsonProperty("correlationId")
    public String getCorrelationId() {
        return correlationId;
    }

    /**
     * Correlation UUID
     * <p>
     * The unique identifier used to identify which command the responses belong to
     *
     * @param correlationId - The correlationId to set
     */
    @JsonProperty("correlationId")
    public void setCorrelationId(String correlationId) {
        this.correlationId = correlationId;
    }

    public RequestHeaderV1 withCorrelationId(String correlationId) {
        this.correlationId = correlationId;
        return this;
    }

    /**
     * Log license plate
     * <p>
     * The log license plate.
     * (Required)
     *
     * @return The license plate
     */
    @JsonProperty("licensePlate")
    public String getLicensePlate() {
        return licensePlate;
    }

    /**
     * Log license plate
     * <p>
     * The log license plate.
     * (Required)
     *
     * @param licensePlate - The license plate to set
     */
    @JsonProperty("licensePlate")
    public void setLicensePlate(String licensePlate) {
        this.licensePlate = licensePlate;
    }

    public RequestHeaderV1 withLicensePlate(String licensePlate) {
        this.licensePlate = licensePlate;
        return this;
    }

    /**
     * Localization Code
     * <p>
     * The language code that this message is localized for.
     *
     * @return The localization code
     */
    @JsonProperty("localizationCode")
    public String getLocalizationCode() {
        return localizationCode;
    }

    /**
     * Localization Code
     * <p>
     * The language code that this message is localized for.
     *
     * @param localizationCode - The localization code to set
     */
    @JsonProperty("localizationCode")
    public void setLocalizationCode(String localizationCode) {
        this.localizationCode = localizationCode;
    }

    public RequestHeaderV1 withLocalizationCode(String localizationCode) {
        this.localizationCode = localizationCode;
        return this;
    }

    /**
     * Is Mock Message
     * <p>
     * Flag to indicate that message is for test purposes and should return default mock.
     *
     * @return Is mock
     */
    @JsonProperty("isMock")
    public Boolean getIsMock() {
        return isMock;
    }

    /**
     * Is Mock Message
     * <p>
     * Flag to indicate that message is for test purposes and should return default mock.
     *
     * @param isMock - Is Mock to set
     */
    @JsonProperty("isMock")
    public void setIsMock(Boolean isMock) {
        this.isMock = isMock;
    }

    public RequestHeaderV1 withIsMock(Boolean isMock) {
        this.isMock = isMock;
        return this;
    }

    /**
     *
     * (Required)
     * @return Context
     */
    @JsonProperty("context")
    public ContextV1 getContext() {
        return context;
    }

    /**
     *
     * (Required)
     * @param context Context to set
     */
    @JsonProperty("context")
    public void setContext(ContextV1 context) {
        this.context = context;
    }

    public RequestHeaderV1 withContext(ContextV1 context) {
        this.context = context;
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

    public RequestHeaderV1 withAdditionalProperty(String name, Object value) {
        this.additionalProperties.put(name, value);
        return this;
    }

    @Override
    public String toString() {
        return new ToStringBuilder(this)
                .append("headerVersion", headerVersion)
                .append("eventName", eventName)
                .append("eventVersion", eventVersion)
                .append("correlationId", correlationId)
                .append("licensePlate", licensePlate)
                .append("localizationCode", localizationCode)
                .append("isMock", isMock)
                .append("context", context)
                .append("additionalProperties", additionalProperties)
                .toString();
    }

    @Override
    public int hashCode() {
        return new HashCodeBuilder()
                .append(correlationId)
                .append(isMock)
                .append(additionalProperties)
                .append(localizationCode)
                .append(context)
                .append(eventVersion)
                .append(eventName)
                .append(headerVersion)
                .append(licensePlate)
                .toHashCode();
    }

    @Override
    public boolean equals(Object other) {
        if (other == this) {
            return true;
        }
        if ((other instanceof RequestHeaderV1) == false) {
            return false;
        }
        RequestHeaderV1 rhs = ((RequestHeaderV1) other);
        return new EqualsBuilder()
                .append(correlationId, rhs.correlationId)
                .append(isMock, rhs.isMock)
                .append(additionalProperties, rhs.additionalProperties)
                .append(localizationCode, rhs.localizationCode)
                .append(context, rhs.context).append(eventVersion, rhs.eventVersion)
                .append(eventName, rhs.eventName).append(headerVersion, rhs.headerVersion)
                .append(licensePlate, rhs.licensePlate)
                .isEquals();
    }

}