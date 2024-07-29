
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
 * X12 Interchange Control Envelope Type Definition.
 * X12 Interchange Control Envelope Type Definition.
 * 
 */
@JsonInclude(JsonInclude.Include.NON_NULL)
@JsonPropertyOrder({
    "interchangeControlVersion",
    "securityInformationType",
    "usageIndicator",
    "isAcknowledgmentRequired",
    "x12FileReceiverType",
    "componentSeparator",
    "x12FileSenderType",
    "repetitionSeparator",
    "authorizationInformationType",
    "securityInformationValue",
    "authorizationInformationValue"
})
public class X12InterchangeControlEnvelopeTypeDefinition {

    /**
     * Interchange Control Version.
     * Interchange Control Version.
     * 
     */
    @JsonProperty("interchangeControlVersion")
    @JsonPropertyDescription("Interchange Control Version")
    private String interchangeControlVersion;
    /**
     * Security Information Type.
     * Security Information Type.
     * 
     */
    @JsonProperty("securityInformationType")
    @JsonPropertyDescription("Security Information Type")
    private SecurityInformationType securityInformationType;
    /**
     * Usage Indicator.
     * Usage Indicator.
     * 
     */
    @JsonProperty("usageIndicator")
    @JsonPropertyDescription("Usage Indicator")
    private EdifactInterchangeHeaderTypeDefinition.UsageIndicator usageIndicator;
    /**
     * Is Acknowledgment Required.
     * Is Acknowledgment Required.
     * 
     */
    @JsonProperty("isAcknowledgmentRequired")
    @JsonPropertyDescription("Is Acknowledgment Required")
    private Boolean isAcknowledgmentRequired;
    /**
     * X12 Envelope Party Type Definition.
     * X12 Envelope Party Type Definition.
     * 
     */
    @JsonProperty("x12FileReceiverType")
    @JsonPropertyDescription("X12 Envelope Party Type Definition")
    private X12EnvelopePartyTypeDefinition x12FileReceiverType;
    /**
     * Component Separator.
     * Component Separator.
     * 
     */
    @JsonProperty("componentSeparator")
    @JsonPropertyDescription("Component Separator")
    private String componentSeparator;
    /**
     * X12 Envelope Party Type Definition.
     * X12 Envelope Party Type Definition.
     * 
     */
    @JsonProperty("x12FileSenderType")
    @JsonPropertyDescription("X12 Envelope Party Type Definition")
    private X12EnvelopePartyTypeDefinition x12FileSenderType;
    /**
     * Repetition Separator.
     * Repetition Separator.
     * 
     */
    @JsonProperty("repetitionSeparator")
    @JsonPropertyDescription("Repetition Separator")
    private String repetitionSeparator;
    /**
     * Authorization Information Type.
     * Authorization Information Type.
     * 
     */
    @JsonProperty("authorizationInformationType")
    @JsonPropertyDescription("Authorization Information Type")
    private AuthorizationInformationType authorizationInformationType;
    /**
     * Security Information Value.
     * Security Information Value.
     * 
     */
    @JsonProperty("securityInformationValue")
    @JsonPropertyDescription("Security Information Value")
    private String securityInformationValue;
    /**
     * Authorization Information Value.
     * Authorization Information Value.
     * 
     */
    @JsonProperty("authorizationInformationValue")
    @JsonPropertyDescription("Authorization Information Value")
    private String authorizationInformationValue;
    @JsonIgnore
    private Map<String, Object> additionalProperties = new HashMap<String, Object>();

    /**
     * Interchange Control Version.
     * Interchange Control Version.
     * 
     */
    @JsonProperty("interchangeControlVersion")
    public String getInterchangeControlVersion() {
        return interchangeControlVersion;
    }

    /**
     * Interchange Control Version.
     * Interchange Control Version.
     * 
     */
    @JsonProperty("interchangeControlVersion")
    public void setInterchangeControlVersion(String interchangeControlVersion) {
        this.interchangeControlVersion = interchangeControlVersion;
    }

    public X12InterchangeControlEnvelopeTypeDefinition withInterchangeControlVersion(String interchangeControlVersion) {
        this.interchangeControlVersion = interchangeControlVersion;
        return this;
    }

    /**
     * Security Information Type.
     * Security Information Type.
     * 
     */
    @JsonProperty("securityInformationType")
    public SecurityInformationType getSecurityInformationType() {
        return securityInformationType;
    }

    /**
     * Security Information Type.
     * Security Information Type.
     * 
     */
    @JsonProperty("securityInformationType")
    public void setSecurityInformationType(SecurityInformationType securityInformationType) {
        this.securityInformationType = securityInformationType;
    }

    public X12InterchangeControlEnvelopeTypeDefinition withSecurityInformationType(SecurityInformationType securityInformationType) {
        this.securityInformationType = securityInformationType;
        return this;
    }

    /**
     * Usage Indicator.
     * Usage Indicator.
     * 
     */
    @JsonProperty("usageIndicator")
    public EdifactInterchangeHeaderTypeDefinition.UsageIndicator getUsageIndicator() {
        return usageIndicator;
    }

    /**
     * Usage Indicator.
     * Usage Indicator.
     * 
     */
    @JsonProperty("usageIndicator")
    public void setUsageIndicator(EdifactInterchangeHeaderTypeDefinition.UsageIndicator usageIndicator) {
        this.usageIndicator = usageIndicator;
    }

    public X12InterchangeControlEnvelopeTypeDefinition withUsageIndicator(EdifactInterchangeHeaderTypeDefinition.UsageIndicator usageIndicator) {
        this.usageIndicator = usageIndicator;
        return this;
    }

    /**
     * Is Acknowledgment Required.
     * Is Acknowledgment Required.
     * 
     */
    @JsonProperty("isAcknowledgmentRequired")
    public Boolean getIsAcknowledgmentRequired() {
        return isAcknowledgmentRequired;
    }

    /**
     * Is Acknowledgment Required.
     * Is Acknowledgment Required.
     * 
     */
    @JsonProperty("isAcknowledgmentRequired")
    public void setIsAcknowledgmentRequired(Boolean isAcknowledgmentRequired) {
        this.isAcknowledgmentRequired = isAcknowledgmentRequired;
    }

    public X12InterchangeControlEnvelopeTypeDefinition withIsAcknowledgmentRequired(Boolean isAcknowledgmentRequired) {
        this.isAcknowledgmentRequired = isAcknowledgmentRequired;
        return this;
    }

    /**
     * X12 Envelope Party Type Definition.
     * X12 Envelope Party Type Definition.
     * 
     */
    @JsonProperty("x12FileReceiverType")
    public X12EnvelopePartyTypeDefinition getX12FileReceiverType() {
        return x12FileReceiverType;
    }

    /**
     * X12 Envelope Party Type Definition.
     * X12 Envelope Party Type Definition.
     * 
     */
    @JsonProperty("x12FileReceiverType")
    public void setX12FileReceiverType(X12EnvelopePartyTypeDefinition x12FileReceiverType) {
        this.x12FileReceiverType = x12FileReceiverType;
    }

    public X12InterchangeControlEnvelopeTypeDefinition withX12FileReceiverType(X12EnvelopePartyTypeDefinition x12FileReceiverType) {
        this.x12FileReceiverType = x12FileReceiverType;
        return this;
    }

    /**
     * Component Separator.
     * Component Separator.
     * 
     */
    @JsonProperty("componentSeparator")
    public String getComponentSeparator() {
        return componentSeparator;
    }

    /**
     * Component Separator.
     * Component Separator.
     * 
     */
    @JsonProperty("componentSeparator")
    public void setComponentSeparator(String componentSeparator) {
        this.componentSeparator = componentSeparator;
    }

    public X12InterchangeControlEnvelopeTypeDefinition withComponentSeparator(String componentSeparator) {
        this.componentSeparator = componentSeparator;
        return this;
    }

    /**
     * X12 Envelope Party Type Definition.
     * X12 Envelope Party Type Definition.
     * 
     */
    @JsonProperty("x12FileSenderType")
    public X12EnvelopePartyTypeDefinition getX12FileSenderType() {
        return x12FileSenderType;
    }

    /**
     * X12 Envelope Party Type Definition.
     * X12 Envelope Party Type Definition.
     * 
     */
    @JsonProperty("x12FileSenderType")
    public void setX12FileSenderType(X12EnvelopePartyTypeDefinition x12FileSenderType) {
        this.x12FileSenderType = x12FileSenderType;
    }

    public X12InterchangeControlEnvelopeTypeDefinition withX12FileSenderType(X12EnvelopePartyTypeDefinition x12FileSenderType) {
        this.x12FileSenderType = x12FileSenderType;
        return this;
    }

    /**
     * Repetition Separator.
     * Repetition Separator.
     * 
     */
    @JsonProperty("repetitionSeparator")
    public String getRepetitionSeparator() {
        return repetitionSeparator;
    }

    /**
     * Repetition Separator.
     * Repetition Separator.
     * 
     */
    @JsonProperty("repetitionSeparator")
    public void setRepetitionSeparator(String repetitionSeparator) {
        this.repetitionSeparator = repetitionSeparator;
    }

    public X12InterchangeControlEnvelopeTypeDefinition withRepetitionSeparator(String repetitionSeparator) {
        this.repetitionSeparator = repetitionSeparator;
        return this;
    }

    /**
     * Authorization Information Type.
     * Authorization Information Type.
     * 
     */
    @JsonProperty("authorizationInformationType")
    public AuthorizationInformationType getAuthorizationInformationType() {
        return authorizationInformationType;
    }

    /**
     * Authorization Information Type.
     * Authorization Information Type.
     * 
     */
    @JsonProperty("authorizationInformationType")
    public void setAuthorizationInformationType(AuthorizationInformationType authorizationInformationType) {
        this.authorizationInformationType = authorizationInformationType;
    }

    public X12InterchangeControlEnvelopeTypeDefinition withAuthorizationInformationType(AuthorizationInformationType authorizationInformationType) {
        this.authorizationInformationType = authorizationInformationType;
        return this;
    }

    /**
     * Security Information Value.
     * Security Information Value.
     * 
     */
    @JsonProperty("securityInformationValue")
    public String getSecurityInformationValue() {
        return securityInformationValue;
    }

    /**
     * Security Information Value.
     * Security Information Value.
     * 
     */
    @JsonProperty("securityInformationValue")
    public void setSecurityInformationValue(String securityInformationValue) {
        this.securityInformationValue = securityInformationValue;
    }

    public X12InterchangeControlEnvelopeTypeDefinition withSecurityInformationValue(String securityInformationValue) {
        this.securityInformationValue = securityInformationValue;
        return this;
    }

    /**
     * Authorization Information Value.
     * Authorization Information Value.
     * 
     */
    @JsonProperty("authorizationInformationValue")
    public String getAuthorizationInformationValue() {
        return authorizationInformationValue;
    }

    /**
     * Authorization Information Value.
     * Authorization Information Value.
     * 
     */
    @JsonProperty("authorizationInformationValue")
    public void setAuthorizationInformationValue(String authorizationInformationValue) {
        this.authorizationInformationValue = authorizationInformationValue;
    }

    public X12InterchangeControlEnvelopeTypeDefinition withAuthorizationInformationValue(String authorizationInformationValue) {
        this.authorizationInformationValue = authorizationInformationValue;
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

    public X12InterchangeControlEnvelopeTypeDefinition withAdditionalProperty(String name, Object value) {
        this.additionalProperties.put(name, value);
        return this;
    }

    @Override
    public String toString() {
        StringBuilder sb = new StringBuilder();
        sb.append(X12InterchangeControlEnvelopeTypeDefinition.class.getName()).append('@').append(Integer.toHexString(System.identityHashCode(this))).append('[');
        sb.append("interchangeControlVersion");
        sb.append('=');
        sb.append(((this.interchangeControlVersion == null)?"<null>":this.interchangeControlVersion));
        sb.append(',');
        sb.append("securityInformationType");
        sb.append('=');
        sb.append(((this.securityInformationType == null)?"<null>":this.securityInformationType));
        sb.append(',');
        sb.append("usageIndicator");
        sb.append('=');
        sb.append(((this.usageIndicator == null)?"<null>":this.usageIndicator));
        sb.append(',');
        sb.append("isAcknowledgmentRequired");
        sb.append('=');
        sb.append(((this.isAcknowledgmentRequired == null)?"<null>":this.isAcknowledgmentRequired));
        sb.append(',');
        sb.append("x12FileReceiverType");
        sb.append('=');
        sb.append(((this.x12FileReceiverType == null)?"<null>":this.x12FileReceiverType));
        sb.append(',');
        sb.append("componentSeparator");
        sb.append('=');
        sb.append(((this.componentSeparator == null)?"<null>":this.componentSeparator));
        sb.append(',');
        sb.append("x12FileSenderType");
        sb.append('=');
        sb.append(((this.x12FileSenderType == null)?"<null>":this.x12FileSenderType));
        sb.append(',');
        sb.append("repetitionSeparator");
        sb.append('=');
        sb.append(((this.repetitionSeparator == null)?"<null>":this.repetitionSeparator));
        sb.append(',');
        sb.append("authorizationInformationType");
        sb.append('=');
        sb.append(((this.authorizationInformationType == null)?"<null>":this.authorizationInformationType));
        sb.append(',');
        sb.append("securityInformationValue");
        sb.append('=');
        sb.append(((this.securityInformationValue == null)?"<null>":this.securityInformationValue));
        sb.append(',');
        sb.append("authorizationInformationValue");
        sb.append('=');
        sb.append(((this.authorizationInformationValue == null)?"<null>":this.authorizationInformationValue));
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
        result = ((result* 31)+((this.interchangeControlVersion == null)? 0 :this.interchangeControlVersion.hashCode()));
        result = ((result* 31)+((this.securityInformationType == null)? 0 :this.securityInformationType.hashCode()));
        result = ((result* 31)+((this.usageIndicator == null)? 0 :this.usageIndicator.hashCode()));
        result = ((result* 31)+((this.componentSeparator == null)? 0 :this.componentSeparator.hashCode()));
        result = ((result* 31)+((this.repetitionSeparator == null)? 0 :this.repetitionSeparator.hashCode()));
        result = ((result* 31)+((this.authorizationInformationType == null)? 0 :this.authorizationInformationType.hashCode()));
        result = ((result* 31)+((this.securityInformationValue == null)? 0 :this.securityInformationValue.hashCode()));
        result = ((result* 31)+((this.isAcknowledgmentRequired == null)? 0 :this.isAcknowledgmentRequired.hashCode()));
        result = ((result* 31)+((this.x12FileReceiverType == null)? 0 :this.x12FileReceiverType.hashCode()));
        result = ((result* 31)+((this.x12FileSenderType == null)? 0 :this.x12FileSenderType.hashCode()));
        result = ((result* 31)+((this.additionalProperties == null)? 0 :this.additionalProperties.hashCode()));
        result = ((result* 31)+((this.authorizationInformationValue == null)? 0 :this.authorizationInformationValue.hashCode()));
        return result;
    }

    @Override
    public boolean equals(Object other) {
        if (other == this) {
            return true;
        }
        if ((other instanceof X12InterchangeControlEnvelopeTypeDefinition) == false) {
            return false;
        }
        X12InterchangeControlEnvelopeTypeDefinition rhs = ((X12InterchangeControlEnvelopeTypeDefinition) other);
        return (((((((((((((this.interchangeControlVersion == rhs.interchangeControlVersion)||((this.interchangeControlVersion!= null)&&this.interchangeControlVersion.equals(rhs.interchangeControlVersion)))&&((this.securityInformationType == rhs.securityInformationType)||((this.securityInformationType!= null)&&this.securityInformationType.equals(rhs.securityInformationType))))&&((this.usageIndicator == rhs.usageIndicator)||((this.usageIndicator!= null)&&this.usageIndicator.equals(rhs.usageIndicator))))&&((this.componentSeparator == rhs.componentSeparator)||((this.componentSeparator!= null)&&this.componentSeparator.equals(rhs.componentSeparator))))&&((this.repetitionSeparator == rhs.repetitionSeparator)||((this.repetitionSeparator!= null)&&this.repetitionSeparator.equals(rhs.repetitionSeparator))))&&((this.authorizationInformationType == rhs.authorizationInformationType)||((this.authorizationInformationType!= null)&&this.authorizationInformationType.equals(rhs.authorizationInformationType))))&&((this.securityInformationValue == rhs.securityInformationValue)||((this.securityInformationValue!= null)&&this.securityInformationValue.equals(rhs.securityInformationValue))))&&((this.isAcknowledgmentRequired == rhs.isAcknowledgmentRequired)||((this.isAcknowledgmentRequired!= null)&&this.isAcknowledgmentRequired.equals(rhs.isAcknowledgmentRequired))))&&((this.x12FileReceiverType == rhs.x12FileReceiverType)||((this.x12FileReceiverType!= null)&&this.x12FileReceiverType.equals(rhs.x12FileReceiverType))))&&((this.x12FileSenderType == rhs.x12FileSenderType)||((this.x12FileSenderType!= null)&&this.x12FileSenderType.equals(rhs.x12FileSenderType))))&&((this.additionalProperties == rhs.additionalProperties)||((this.additionalProperties!= null)&&this.additionalProperties.equals(rhs.additionalProperties))))&&((this.authorizationInformationValue == rhs.authorizationInformationValue)||((this.authorizationInformationValue!= null)&&this.authorizationInformationValue.equals(rhs.authorizationInformationValue))));
    }


    /**
     * Authorization Information Type.
     * Authorization Information Type.
     * 
     */
    @Generated("jsonschema2pojo")
    public enum AuthorizationInformationType {

        NOAUTHORIZATION("NOAUTHORIZATION"),
        UCS("UCS"),
        EDX("EDX"),
        ADDITIONAL("ADDITIONAL"),
        RAILCOM("RAILCOM"),
        DODCOM("DODCOM"),
        USFEDIDENTIFIER("USFEDIDENTIFIER");
        private final String value;
        private final static Map<String, AuthorizationInformationType> CONSTANTS = new HashMap<String, AuthorizationInformationType>();

        static {
            for (AuthorizationInformationType c: values()) {
                CONSTANTS.put(c.value, c);
            }
        }

        AuthorizationInformationType(String value) {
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
        public static AuthorizationInformationType fromValue(String value) {
            AuthorizationInformationType constant = CONSTANTS.get(value);
            if (constant == null) {
                throw new IllegalArgumentException(value);
            } else {
                return constant;
            }
        }

    }


    /**
     * Security Information Type.
     * Security Information Type.
     * 
     */
    @Generated("jsonschema2pojo")
    public enum SecurityInformationType {

        NOSECURITY("NOSECURITY"),
        PASSWORD("PASSWORD");
        private final String value;
        private final static Map<String, SecurityInformationType> CONSTANTS = new HashMap<String, SecurityInformationType>();

        static {
            for (SecurityInformationType c: values()) {
                CONSTANTS.put(c.value, c);
            }
        }

        SecurityInformationType(String value) {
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
        public static SecurityInformationType fromValue(String value) {
            SecurityInformationType constant = CONSTANTS.get(value);
            if (constant == null) {
                throw new IllegalArgumentException(value);
            } else {
                return constant;
            }
        }

    }

}
