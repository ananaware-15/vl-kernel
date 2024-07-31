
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
 * EDIFACT Interchange Header Type Definition.
 * EDIFACT Interchange Header Type Definition.
 * 
 */
@JsonInclude(JsonInclude.Include.NON_NULL)
@JsonPropertyOrder({
    "applicationReferenceIdentifier",
    "recipientPasswordType",
    "syntaxEncodingIdentifier",
    "usageIndicator",
    "isAcknowledgmentRequired",
    "syntaxEncodingVersionString",
    "interchangeAgreementIdentifier",
    "edifactFileSenderType",
    "edifactFileReceiverType",
    "recipientPasswordValue"
})
public class EdifactInterchangeHeaderTypeDefinition {

    /**
     * Application Reference Identifier.
     * Application Reference Identifier.
     * 
     */
    @JsonProperty("applicationReferenceIdentifier")
    @JsonPropertyDescription("Application Reference Identifier")
    private String applicationReferenceIdentifier;
    /**
     * Recipient Password Type.
     * Recipient Password Type.
     * 
     */
    @JsonProperty("recipientPasswordType")
    @JsonPropertyDescription("Recipient Password Type")
    private RecipientPasswordType recipientPasswordType;
    /**
     * Syntax Encoding Identifier.
     * Syntax Encoding Identifier.
     * 
     */
    @JsonProperty("syntaxEncodingIdentifier")
    @JsonPropertyDescription("Syntax Encoding Identifier")
    private SyntaxEncodingIdentifier syntaxEncodingIdentifier;
    /**
     * Usage Indicator.
     * Usage Indicator.
     * 
     */
    @JsonProperty("usageIndicator")
    @JsonPropertyDescription("Usage Indicator")
    private UsageIndicator usageIndicator;
    /**
     * Is Acknowledgment Required.
     * Is Acknowledgment Required.
     * 
     */
    @JsonProperty("isAcknowledgmentRequired")
    @JsonPropertyDescription("Is Acknowledgment Required")
    private Boolean isAcknowledgmentRequired;
    /**
     * Syntax Encoding Version String.
     * Syntax Encoding Version String.
     * 
     */
    @JsonProperty("syntaxEncodingVersionString")
    @JsonPropertyDescription("Syntax Encoding Version String")
    private String syntaxEncodingVersionString;
    /**
     * Interchange Agreement Identifier.
     * Interchange Agreement Identifier.
     * 
     */
    @JsonProperty("interchangeAgreementIdentifier")
    @JsonPropertyDescription("Interchange Agreement Identifier")
    private String interchangeAgreementIdentifier;
    /**
     * EDIFACT Envelope Party Type Definition.
     * EDIFACT Envelope Party Type Definition.
     * 
     */
    @JsonProperty("edifactFileSenderType")
    @JsonPropertyDescription("EDIFACT Envelope Party Type Definition")
    private EdifactEnvelopePartyTypeDefinition edifactFileSenderType;
    /**
     * EDIFACT Envelope Party Type Definition.
     * EDIFACT Envelope Party Type Definition.
     * 
     */
    @JsonProperty("edifactFileReceiverType")
    @JsonPropertyDescription("EDIFACT Envelope Party Type Definition")
    private EdifactEnvelopePartyTypeDefinition edifactFileReceiverType;
    /**
     * Recipient Password Value.
     * Recipient Password Value.
     * 
     */
    @JsonProperty("recipientPasswordValue")
    @JsonPropertyDescription("Recipient Password Value")
    private String recipientPasswordValue;
    @JsonIgnore
    private Map<String, Object> additionalProperties = new HashMap<String, Object>();

    /**
     * Application Reference Identifier.
     * Application Reference Identifier.
     * 
     */
    @JsonProperty("applicationReferenceIdentifier")
    public String getApplicationReferenceIdentifier() {
        return applicationReferenceIdentifier;
    }

    /**
     * Application Reference Identifier.
     * Application Reference Identifier.
     * 
     */
    @JsonProperty("applicationReferenceIdentifier")
    public void setApplicationReferenceIdentifier(String applicationReferenceIdentifier) {
        this.applicationReferenceIdentifier = applicationReferenceIdentifier;
    }

    public EdifactInterchangeHeaderTypeDefinition withApplicationReferenceIdentifier(String applicationReferenceIdentifier) {
        this.applicationReferenceIdentifier = applicationReferenceIdentifier;
        return this;
    }

    /**
     * Recipient Password Type.
     * Recipient Password Type.
     * 
     */
    @JsonProperty("recipientPasswordType")
    public RecipientPasswordType getRecipientPasswordType() {
        return recipientPasswordType;
    }

    /**
     * Recipient Password Type.
     * Recipient Password Type.
     * 
     */
    @JsonProperty("recipientPasswordType")
    public void setRecipientPasswordType(RecipientPasswordType recipientPasswordType) {
        this.recipientPasswordType = recipientPasswordType;
    }

    public EdifactInterchangeHeaderTypeDefinition withRecipientPasswordType(RecipientPasswordType recipientPasswordType) {
        this.recipientPasswordType = recipientPasswordType;
        return this;
    }

    /**
     * Syntax Encoding Identifier.
     * Syntax Encoding Identifier.
     * 
     */
    @JsonProperty("syntaxEncodingIdentifier")
    public SyntaxEncodingIdentifier getSyntaxEncodingIdentifier() {
        return syntaxEncodingIdentifier;
    }

    /**
     * Syntax Encoding Identifier.
     * Syntax Encoding Identifier.
     * 
     */
    @JsonProperty("syntaxEncodingIdentifier")
    public void setSyntaxEncodingIdentifier(SyntaxEncodingIdentifier syntaxEncodingIdentifier) {
        this.syntaxEncodingIdentifier = syntaxEncodingIdentifier;
    }

    public EdifactInterchangeHeaderTypeDefinition withSyntaxEncodingIdentifier(SyntaxEncodingIdentifier syntaxEncodingIdentifier) {
        this.syntaxEncodingIdentifier = syntaxEncodingIdentifier;
        return this;
    }

    /**
     * Usage Indicator.
     * Usage Indicator.
     * 
     */
    @JsonProperty("usageIndicator")
    public UsageIndicator getUsageIndicator() {
        return usageIndicator;
    }

    /**
     * Usage Indicator.
     * Usage Indicator.
     * 
     */
    @JsonProperty("usageIndicator")
    public void setUsageIndicator(UsageIndicator usageIndicator) {
        this.usageIndicator = usageIndicator;
    }

    public EdifactInterchangeHeaderTypeDefinition withUsageIndicator(UsageIndicator usageIndicator) {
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

    public EdifactInterchangeHeaderTypeDefinition withIsAcknowledgmentRequired(Boolean isAcknowledgmentRequired) {
        this.isAcknowledgmentRequired = isAcknowledgmentRequired;
        return this;
    }

    /**
     * Syntax Encoding Version String.
     * Syntax Encoding Version String.
     * 
     */
    @JsonProperty("syntaxEncodingVersionString")
    public String getSyntaxEncodingVersionString() {
        return syntaxEncodingVersionString;
    }

    /**
     * Syntax Encoding Version String.
     * Syntax Encoding Version String.
     * 
     */
    @JsonProperty("syntaxEncodingVersionString")
    public void setSyntaxEncodingVersionString(String syntaxEncodingVersionString) {
        this.syntaxEncodingVersionString = syntaxEncodingVersionString;
    }

    public EdifactInterchangeHeaderTypeDefinition withSyntaxEncodingVersionString(String syntaxEncodingVersionString) {
        this.syntaxEncodingVersionString = syntaxEncodingVersionString;
        return this;
    }

    /**
     * Interchange Agreement Identifier.
     * Interchange Agreement Identifier.
     * 
     */
    @JsonProperty("interchangeAgreementIdentifier")
    public String getInterchangeAgreementIdentifier() {
        return interchangeAgreementIdentifier;
    }

    /**
     * Interchange Agreement Identifier.
     * Interchange Agreement Identifier.
     * 
     */
    @JsonProperty("interchangeAgreementIdentifier")
    public void setInterchangeAgreementIdentifier(String interchangeAgreementIdentifier) {
        this.interchangeAgreementIdentifier = interchangeAgreementIdentifier;
    }

    public EdifactInterchangeHeaderTypeDefinition withInterchangeAgreementIdentifier(String interchangeAgreementIdentifier) {
        this.interchangeAgreementIdentifier = interchangeAgreementIdentifier;
        return this;
    }

    /**
     * EDIFACT Envelope Party Type Definition.
     * EDIFACT Envelope Party Type Definition.
     * 
     */
    @JsonProperty("edifactFileSenderType")
    public EdifactEnvelopePartyTypeDefinition getEdifactFileSenderType() {
        return edifactFileSenderType;
    }

    /**
     * EDIFACT Envelope Party Type Definition.
     * EDIFACT Envelope Party Type Definition.
     * 
     */
    @JsonProperty("edifactFileSenderType")
    public void setEdifactFileSenderType(EdifactEnvelopePartyTypeDefinition edifactFileSenderType) {
        this.edifactFileSenderType = edifactFileSenderType;
    }

    public EdifactInterchangeHeaderTypeDefinition withEdifactFileSenderType(EdifactEnvelopePartyTypeDefinition edifactFileSenderType) {
        this.edifactFileSenderType = edifactFileSenderType;
        return this;
    }

    /**
     * EDIFACT Envelope Party Type Definition.
     * EDIFACT Envelope Party Type Definition.
     * 
     */
    @JsonProperty("edifactFileReceiverType")
    public EdifactEnvelopePartyTypeDefinition getEdifactFileReceiverType() {
        return edifactFileReceiverType;
    }

    /**
     * EDIFACT Envelope Party Type Definition.
     * EDIFACT Envelope Party Type Definition.
     * 
     */
    @JsonProperty("edifactFileReceiverType")
    public void setEdifactFileReceiverType(EdifactEnvelopePartyTypeDefinition edifactFileReceiverType) {
        this.edifactFileReceiverType = edifactFileReceiverType;
    }

    public EdifactInterchangeHeaderTypeDefinition withEdifactFileReceiverType(EdifactEnvelopePartyTypeDefinition edifactFileReceiverType) {
        this.edifactFileReceiverType = edifactFileReceiverType;
        return this;
    }

    /**
     * Recipient Password Value.
     * Recipient Password Value.
     * 
     */
    @JsonProperty("recipientPasswordValue")
    public String getRecipientPasswordValue() {
        return recipientPasswordValue;
    }

    /**
     * Recipient Password Value.
     * Recipient Password Value.
     * 
     */
    @JsonProperty("recipientPasswordValue")
    public void setRecipientPasswordValue(String recipientPasswordValue) {
        this.recipientPasswordValue = recipientPasswordValue;
    }

    public EdifactInterchangeHeaderTypeDefinition withRecipientPasswordValue(String recipientPasswordValue) {
        this.recipientPasswordValue = recipientPasswordValue;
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

    public EdifactInterchangeHeaderTypeDefinition withAdditionalProperty(String name, Object value) {
        this.additionalProperties.put(name, value);
        return this;
    }

    @Override
    public String toString() {
        StringBuilder sb = new StringBuilder();
        sb.append(EdifactInterchangeHeaderTypeDefinition.class.getName()).append('@').append(Integer.toHexString(System.identityHashCode(this))).append('[');
        sb.append("applicationReferenceIdentifier");
        sb.append('=');
        sb.append(((this.applicationReferenceIdentifier == null)?"<null>":this.applicationReferenceIdentifier));
        sb.append(',');
        sb.append("recipientPasswordType");
        sb.append('=');
        sb.append(((this.recipientPasswordType == null)?"<null>":this.recipientPasswordType));
        sb.append(',');
        sb.append("syntaxEncodingIdentifier");
        sb.append('=');
        sb.append(((this.syntaxEncodingIdentifier == null)?"<null>":this.syntaxEncodingIdentifier));
        sb.append(',');
        sb.append("usageIndicator");
        sb.append('=');
        sb.append(((this.usageIndicator == null)?"<null>":this.usageIndicator));
        sb.append(',');
        sb.append("isAcknowledgmentRequired");
        sb.append('=');
        sb.append(((this.isAcknowledgmentRequired == null)?"<null>":this.isAcknowledgmentRequired));
        sb.append(',');
        sb.append("syntaxEncodingVersionString");
        sb.append('=');
        sb.append(((this.syntaxEncodingVersionString == null)?"<null>":this.syntaxEncodingVersionString));
        sb.append(',');
        sb.append("interchangeAgreementIdentifier");
        sb.append('=');
        sb.append(((this.interchangeAgreementIdentifier == null)?"<null>":this.interchangeAgreementIdentifier));
        sb.append(',');
        sb.append("edifactFileSenderType");
        sb.append('=');
        sb.append(((this.edifactFileSenderType == null)?"<null>":this.edifactFileSenderType));
        sb.append(',');
        sb.append("edifactFileReceiverType");
        sb.append('=');
        sb.append(((this.edifactFileReceiverType == null)?"<null>":this.edifactFileReceiverType));
        sb.append(',');
        sb.append("recipientPasswordValue");
        sb.append('=');
        sb.append(((this.recipientPasswordValue == null)?"<null>":this.recipientPasswordValue));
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
        result = ((result* 31)+((this.applicationReferenceIdentifier == null)? 0 :this.applicationReferenceIdentifier.hashCode()));
        result = ((result* 31)+((this.recipientPasswordType == null)? 0 :this.recipientPasswordType.hashCode()));
        result = ((result* 31)+((this.syntaxEncodingIdentifier == null)? 0 :this.syntaxEncodingIdentifier.hashCode()));
        result = ((result* 31)+((this.usageIndicator == null)? 0 :this.usageIndicator.hashCode()));
        result = ((result* 31)+((this.isAcknowledgmentRequired == null)? 0 :this.isAcknowledgmentRequired.hashCode()));
        result = ((result* 31)+((this.syntaxEncodingVersionString == null)? 0 :this.syntaxEncodingVersionString.hashCode()));
        result = ((result* 31)+((this.interchangeAgreementIdentifier == null)? 0 :this.interchangeAgreementIdentifier.hashCode()));
        result = ((result* 31)+((this.edifactFileSenderType == null)? 0 :this.edifactFileSenderType.hashCode()));
        result = ((result* 31)+((this.additionalProperties == null)? 0 :this.additionalProperties.hashCode()));
        result = ((result* 31)+((this.edifactFileReceiverType == null)? 0 :this.edifactFileReceiverType.hashCode()));
        result = ((result* 31)+((this.recipientPasswordValue == null)? 0 :this.recipientPasswordValue.hashCode()));
        return result;
    }

    @Override
    public boolean equals(Object other) {
        if (other == this) {
            return true;
        }
        if ((other instanceof EdifactInterchangeHeaderTypeDefinition) == false) {
            return false;
        }
        EdifactInterchangeHeaderTypeDefinition rhs = ((EdifactInterchangeHeaderTypeDefinition) other);
        return ((((((((((((this.applicationReferenceIdentifier == rhs.applicationReferenceIdentifier)||((this.applicationReferenceIdentifier!= null)&&this.applicationReferenceIdentifier.equals(rhs.applicationReferenceIdentifier)))&&((this.recipientPasswordType == rhs.recipientPasswordType)||((this.recipientPasswordType!= null)&&this.recipientPasswordType.equals(rhs.recipientPasswordType))))&&((this.syntaxEncodingIdentifier == rhs.syntaxEncodingIdentifier)||((this.syntaxEncodingIdentifier!= null)&&this.syntaxEncodingIdentifier.equals(rhs.syntaxEncodingIdentifier))))&&((this.usageIndicator == rhs.usageIndicator)||((this.usageIndicator!= null)&&this.usageIndicator.equals(rhs.usageIndicator))))&&((this.isAcknowledgmentRequired == rhs.isAcknowledgmentRequired)||((this.isAcknowledgmentRequired!= null)&&this.isAcknowledgmentRequired.equals(rhs.isAcknowledgmentRequired))))&&((this.syntaxEncodingVersionString == rhs.syntaxEncodingVersionString)||((this.syntaxEncodingVersionString!= null)&&this.syntaxEncodingVersionString.equals(rhs.syntaxEncodingVersionString))))&&((this.interchangeAgreementIdentifier == rhs.interchangeAgreementIdentifier)||((this.interchangeAgreementIdentifier!= null)&&this.interchangeAgreementIdentifier.equals(rhs.interchangeAgreementIdentifier))))&&((this.edifactFileSenderType == rhs.edifactFileSenderType)||((this.edifactFileSenderType!= null)&&this.edifactFileSenderType.equals(rhs.edifactFileSenderType))))&&((this.additionalProperties == rhs.additionalProperties)||((this.additionalProperties!= null)&&this.additionalProperties.equals(rhs.additionalProperties))))&&((this.edifactFileReceiverType == rhs.edifactFileReceiverType)||((this.edifactFileReceiverType!= null)&&this.edifactFileReceiverType.equals(rhs.edifactFileReceiverType))))&&((this.recipientPasswordValue == rhs.recipientPasswordValue)||((this.recipientPasswordValue!= null)&&this.recipientPasswordValue.equals(rhs.recipientPasswordValue))));
    }


    /**
     * Recipient Password Type.
     * Recipient Password Type.
     * 
     */
    @Generated("jsonschema2pojo")
    public enum RecipientPasswordType {

        REFERENCE("REFERENCE"),
        PASSWORD("PASSWORD");
        private final String value;
        private final static Map<String, RecipientPasswordType> CONSTANTS = new HashMap<String, RecipientPasswordType>();

        static {
            for (RecipientPasswordType c: values()) {
                CONSTANTS.put(c.value, c);
            }
        }

        RecipientPasswordType(String value) {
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
        public static RecipientPasswordType fromValue(String value) {
            RecipientPasswordType constant = CONSTANTS.get(value);
            if (constant == null) {
                throw new IllegalArgumentException(value);
            } else {
                return constant;
            }
        }

    }


    /**
     * Syntax Encoding Identifier.
     * Syntax Encoding Identifier.
     * 
     */
    @Generated("jsonschema2pojo")
    public enum SyntaxEncodingIdentifier {

        UNOA("UNOA"),
        UNOB("UNOB"),
        UNOC("UNOC"),
        UNOD("UNOD"),
        UNOE("UNOE"),
        UNOF("UNOF"),
        UNOG("UNOG"),
        UNOH("UNOH"),
        UNOI("UNOI"),
        UNOJ("UNOJ"),
        UNOK("UNOK"),
        UNOL("UNOL"),
        UNOW("UNOW"),
        UNOX("UNOX"),
        UNOY("UNOY");
        private final String value;
        private final static Map<String, SyntaxEncodingIdentifier> CONSTANTS = new HashMap<String, SyntaxEncodingIdentifier>();

        static {
            for (SyntaxEncodingIdentifier c: values()) {
                CONSTANTS.put(c.value, c);
            }
        }

        SyntaxEncodingIdentifier(String value) {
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
        public static SyntaxEncodingIdentifier fromValue(String value) {
            SyntaxEncodingIdentifier constant = CONSTANTS.get(value);
            if (constant == null) {
                throw new IllegalArgumentException(value);
            } else {
                return constant;
            }
        }

    }


    /**
     * Usage Indicator.
     * Usage Indicator.
     * 
     */
    @Generated("jsonschema2pojo")
    public enum UsageIndicator {

        INFORMATION("INFORMATION"),
        PRODUCTION("PRODUCTION"),
        TEST("TEST");
        private final String value;
        private final static Map<String, UsageIndicator> CONSTANTS = new HashMap<String, UsageIndicator>();

        static {
            for (UsageIndicator c: values()) {
                CONSTANTS.put(c.value, c);
            }
        }

        UsageIndicator(String value) {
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
        public static UsageIndicator fromValue(String value) {
            UsageIndicator constant = CONSTANTS.get(value);
            if (constant == null) {
                throw new IllegalArgumentException(value);
            } else {
                return constant;
            }
        }

    }

}
