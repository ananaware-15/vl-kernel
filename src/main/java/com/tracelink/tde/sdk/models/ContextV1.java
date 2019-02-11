package com.tracelink.tde.sdk.models;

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

import java.util.HashMap;
import java.util.Map;

@JsonInclude(JsonInclude.Include.NON_NULL)
@JsonPropertyOrder({
        "publisher",
        "timestamp",
        "ownerId",
        "eventId",
        "authzToken",
        "payloadUri"})
public class ContextV1 {

    /**
     * Publisher
     * <p>
     * Microservice that published the event
     *
     */
    @JsonProperty("publisher")
    @JsonPropertyDescription("Microservice that published the event")
    private String publisher;
    /**
     * UTC Pub Timestamp
     * <p>
     * The UTC time (seconds since UNIX epoch) that this message was published.
     *
     */
    @JsonProperty("timestamp")
    @JsonPropertyDescription("The UTC time (seconds since UNIX epoch) that this message was published.")
    private Long timestamp;
    /**
     * Owner ID
     * <p>
     * The unique identifier assigned to the owner that is the owning context
     *
     */
    @JsonProperty("ownerId")
    @JsonPropertyDescription("The unique identifier assigned to the owner that is the owning context")
    private String ownerId;
    /**
     * Event ID
     * <p>
     * The unique identifier for this event.
     *
     */
    @JsonProperty("eventId")
    @JsonPropertyDescription("The unique identifier for this event.")
    private String eventId;
    /**
     * Authz Token
     * <p>
     * Authz token that has user Id, company, location, and roles
     *
     */
    @JsonProperty("authzToken")
    @JsonPropertyDescription("Authz token that has user Id, company, location, and roles")
    private String authzToken;
    /**
     * URI of payload
     * <p>
     * URI of payload when payload is too large to send on bus
     *
     */
    @JsonProperty("payloadUri")
    @JsonPropertyDescription("URI of payload when payload is too large to send on bus")
    private String payloadUri;
    @JsonIgnore
    private Map<String, Object> additionalProperties = new HashMap<String, Object>();

    /**
     * Publisher
     * <p>
     * Microservice that published the event
     *
     * @return Publisher
     */
    @JsonProperty("publisher")
    public String getPublisher() {
        return publisher;
    }

    /**
     * Publisher
     * <p>
     * Microservice that published the event
     *
     * @param publisher - Publisher to set
     */
    @JsonProperty("publisher")
    public void setPublisher(String publisher) {
        this.publisher = publisher;
    }

    /**
     * Builder method for adding publisher
     * @param publisher - Publisher ID
     * @return ContextV1 for building
     */
    public ContextV1 withPublisher(String publisher) {
        this.publisher = publisher;
        return this;
    }

    /**
     * UTC Pub Timestamp
     * <p>
     * The UTC time (seconds since UNIX epoch) that this message was published.
     *
     * @return Timestamp
     */
    @JsonProperty("timestamp")
    public Long getTimestamp() {
        return timestamp;
    }

    /**
     * UTC Pub Timestamp
     * <p>
     * The UTC time (seconds since UNIX epoch) that this message was published.
     *
     * @param timestamp - Timestamp to set
     */
    @JsonProperty("timestamp")
    public void setTimestamp(Long timestamp) {
        this.timestamp = timestamp;
    }

    public ContextV1 withTimestamp(Long timestamp) {
        this.timestamp = timestamp;
        return this;
    }

    /**
     * Owner ID
     * <p>
     * The unique identifier assigned to the owner that is the owning context
     *
     * @return The ownerId
     */
    @JsonProperty("ownerId")
    public String getOwnerId() {
        return ownerId;
    }

    /**
     * Owner ID
     * <p>
     * The unique identifier assigned to the owner that is the owning context
     *
     * @param ownerId - The owner to set
     */
    @JsonProperty("ownerId")
    public void setOwnerId(String ownerId) {
        this.ownerId = ownerId;
    }

    public ContextV1 withOwnerId(String ownerId) {
        this.ownerId = ownerId;
        return this;
    }

    /**
     * Event ID
     * <p>
     * The unique identifier for this event.
     *
     * @return Event Id
     */
    @JsonProperty("eventId")
    public String getEventId() {
        return eventId;
    }

    /**
     * Event ID
     * <p>
     * The unique identifier for this event.
     *
     * @param eventId - The event Id to set
     */
    @JsonProperty("eventId")
    public void setEventId(String eventId) {
        this.eventId = eventId;
    }

    public ContextV1 withEventId(String eventId) {
        this.eventId = eventId;
        return this;
    }

    /**
     * Authz Token
     * <p>
     * Authz token that has user Id, company, location, and roles
     *
     * @return The authz token
     */
    @JsonProperty("authzToken")
    public String getAuthzToken() {
        return authzToken;
    }

    /**
     * Authz Token
     * <p>
     * Authz token that has user Id, company, location, and roles
     *
     * @param authzToken - The authorization token to set
     */
    @JsonProperty("authzToken")
    public void setAuthzToken(String authzToken) {
        this.authzToken = authzToken;
    }

    public ContextV1 withAuthzToken(String authzToken) {
        this.authzToken = authzToken;
        return this;
    }

    /**
     * URI of payload
     * <p>
     * URI of payload when payload is too large to send on bus
     *
     * @return Payload URI
     */
    @JsonProperty("payloadUri")
    public String getPayloadUri() {
        return payloadUri;
    }

    /**
     * URI of payload
     * <p>
     * URI of payload when payload is too large to send on bus
     *
     * @param payloadUri - The payload URI to set
     */
    @JsonProperty("payloadUri")
    public void setPayloadUri(String payloadUri) {
        this.payloadUri = payloadUri;
    }

    public ContextV1 withPayloadUri(String payloadUri) {
        this.payloadUri = payloadUri;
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

    public ContextV1 withAdditionalProperty(String name, Object value) {
        this.additionalProperties.put(name, value);
        return this;
    }

    @Override
    public String toString() {
        return new ToStringBuilder(this)
                .append("publisher", publisher)
                .append("timestamp", timestamp)
                .append("ownerId", ownerId)
                .append("eventId", eventId)
                .append("authzToken", authzToken)
                .append("payloadUri", payloadUri)
                .append("additionalProperties", additionalProperties)
                .toString();
    }

    @Override
    public int hashCode() {
        return new HashCodeBuilder()
                .append(timestamp)
                .append(eventId)
                .append(additionalProperties)
                .append(ownerId)
                .append(authzToken)
                .append(payloadUri)
                .append(publisher)
                .toHashCode();
    }

    @Override
    public boolean equals(Object other) {
        if (other == this) {
            return true;
        }
        if ((other instanceof ContextV1) == false) {
            return false;
        }
        ContextV1 rhs = ((ContextV1) other);
        return new EqualsBuilder()
                .append(timestamp, rhs.timestamp)
                .append(eventId, rhs.eventId)
                .append(additionalProperties, rhs.additionalProperties)
                .append(ownerId, rhs.ownerId)
                .append(authzToken, rhs.authzToken)
                .append(payloadUri, rhs.payloadUri)
                .append(publisher, rhs.publisher)
                .isEquals();
    }

}
