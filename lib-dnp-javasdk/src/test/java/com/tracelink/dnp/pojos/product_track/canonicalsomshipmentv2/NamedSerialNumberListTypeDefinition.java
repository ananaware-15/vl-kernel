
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
 * Named Serial Number List Type Definition.
 * Named Serial Number List Type Definition.
 * 
 */
@JsonInclude(JsonInclude.Include.NON_NULL)
@JsonPropertyOrder({
    "companyPrefix",
    "packedStatus",
    "filterValue",
    "serialNumberFormat",
    "serialNumberValue",
    "orderItemNumber",
    "barcodeContent",
    "packLevel",
    "purchaseQualifier"
})
public class NamedSerialNumberListTypeDefinition {

    /**
     * Company Prefix.
     * Company Prefix.
     * 
     */
    @JsonProperty("companyPrefix")
    @JsonPropertyDescription("Company Prefix")
    private String companyPrefix;
    /**
     * Packed Status.
     * Packed Status.
     * 
     */
    @JsonProperty("packedStatus")
    @JsonPropertyDescription("Packed Status")
    private String packedStatus;
    /**
     * Filter Value.
     * Filter Value.
     * 
     */
    @JsonProperty("filterValue")
    @JsonPropertyDescription("Filter Value")
    private String filterValue;
    /**
     * Serial Number Format.
     * Serial Number Format.
     * 
     */
    @JsonProperty("serialNumberFormat")
    @JsonPropertyDescription("Serial Number Format")
    private SerialNumberFormat serialNumberFormat;
    /**
     * Serial Number Value.
     * Serial Number Value.
     * 
     */
    @JsonProperty("serialNumberValue")
    @JsonPropertyDescription("Serial Number Value")
    private String serialNumberValue;
    /**
     * Order Item Number.
     * Order Item Number.
     * 
     */
    @JsonProperty("orderItemNumber")
    @JsonPropertyDescription("Order Item Number")
    private String orderItemNumber;
    /**
     * Barcode Content.
     * Barcode Content.
     * 
     */
    @JsonProperty("barcodeContent")
    @JsonPropertyDescription("Barcode Content")
    private String barcodeContent;
    /**
     * Pack Level.
     * Pack Level.
     * 
     */
    @JsonProperty("packLevel")
    @JsonPropertyDescription("Pack Level")
    private String packLevel;
    /**
     * Purchase Qualifier.
     * Purchase Qualifier.
     * 
     */
    @JsonProperty("purchaseQualifier")
    @JsonPropertyDescription("Purchase Qualifier")
    private PurchaseQualifier purchaseQualifier;
    @JsonIgnore
    private Map<String, Object> additionalProperties = new HashMap<String, Object>();

    /**
     * Company Prefix.
     * Company Prefix.
     * 
     */
    @JsonProperty("companyPrefix")
    public String getCompanyPrefix() {
        return companyPrefix;
    }

    /**
     * Company Prefix.
     * Company Prefix.
     * 
     */
    @JsonProperty("companyPrefix")
    public void setCompanyPrefix(String companyPrefix) {
        this.companyPrefix = companyPrefix;
    }

    public NamedSerialNumberListTypeDefinition withCompanyPrefix(String companyPrefix) {
        this.companyPrefix = companyPrefix;
        return this;
    }

    /**
     * Packed Status.
     * Packed Status.
     * 
     */
    @JsonProperty("packedStatus")
    public String getPackedStatus() {
        return packedStatus;
    }

    /**
     * Packed Status.
     * Packed Status.
     * 
     */
    @JsonProperty("packedStatus")
    public void setPackedStatus(String packedStatus) {
        this.packedStatus = packedStatus;
    }

    public NamedSerialNumberListTypeDefinition withPackedStatus(String packedStatus) {
        this.packedStatus = packedStatus;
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

    public NamedSerialNumberListTypeDefinition withFilterValue(String filterValue) {
        this.filterValue = filterValue;
        return this;
    }

    /**
     * Serial Number Format.
     * Serial Number Format.
     * 
     */
    @JsonProperty("serialNumberFormat")
    public SerialNumberFormat getSerialNumberFormat() {
        return serialNumberFormat;
    }

    /**
     * Serial Number Format.
     * Serial Number Format.
     * 
     */
    @JsonProperty("serialNumberFormat")
    public void setSerialNumberFormat(SerialNumberFormat serialNumberFormat) {
        this.serialNumberFormat = serialNumberFormat;
    }

    public NamedSerialNumberListTypeDefinition withSerialNumberFormat(SerialNumberFormat serialNumberFormat) {
        this.serialNumberFormat = serialNumberFormat;
        return this;
    }

    /**
     * Serial Number Value.
     * Serial Number Value.
     * 
     */
    @JsonProperty("serialNumberValue")
    public String getSerialNumberValue() {
        return serialNumberValue;
    }

    /**
     * Serial Number Value.
     * Serial Number Value.
     * 
     */
    @JsonProperty("serialNumberValue")
    public void setSerialNumberValue(String serialNumberValue) {
        this.serialNumberValue = serialNumberValue;
    }

    public NamedSerialNumberListTypeDefinition withSerialNumberValue(String serialNumberValue) {
        this.serialNumberValue = serialNumberValue;
        return this;
    }

    /**
     * Order Item Number.
     * Order Item Number.
     * 
     */
    @JsonProperty("orderItemNumber")
    public String getOrderItemNumber() {
        return orderItemNumber;
    }

    /**
     * Order Item Number.
     * Order Item Number.
     * 
     */
    @JsonProperty("orderItemNumber")
    public void setOrderItemNumber(String orderItemNumber) {
        this.orderItemNumber = orderItemNumber;
    }

    public NamedSerialNumberListTypeDefinition withOrderItemNumber(String orderItemNumber) {
        this.orderItemNumber = orderItemNumber;
        return this;
    }

    /**
     * Barcode Content.
     * Barcode Content.
     * 
     */
    @JsonProperty("barcodeContent")
    public String getBarcodeContent() {
        return barcodeContent;
    }

    /**
     * Barcode Content.
     * Barcode Content.
     * 
     */
    @JsonProperty("barcodeContent")
    public void setBarcodeContent(String barcodeContent) {
        this.barcodeContent = barcodeContent;
    }

    public NamedSerialNumberListTypeDefinition withBarcodeContent(String barcodeContent) {
        this.barcodeContent = barcodeContent;
        return this;
    }

    /**
     * Pack Level.
     * Pack Level.
     * 
     */
    @JsonProperty("packLevel")
    public String getPackLevel() {
        return packLevel;
    }

    /**
     * Pack Level.
     * Pack Level.
     * 
     */
    @JsonProperty("packLevel")
    public void setPackLevel(String packLevel) {
        this.packLevel = packLevel;
    }

    public NamedSerialNumberListTypeDefinition withPackLevel(String packLevel) {
        this.packLevel = packLevel;
        return this;
    }

    /**
     * Purchase Qualifier.
     * Purchase Qualifier.
     * 
     */
    @JsonProperty("purchaseQualifier")
    public PurchaseQualifier getPurchaseQualifier() {
        return purchaseQualifier;
    }

    /**
     * Purchase Qualifier.
     * Purchase Qualifier.
     * 
     */
    @JsonProperty("purchaseQualifier")
    public void setPurchaseQualifier(PurchaseQualifier purchaseQualifier) {
        this.purchaseQualifier = purchaseQualifier;
    }

    public NamedSerialNumberListTypeDefinition withPurchaseQualifier(PurchaseQualifier purchaseQualifier) {
        this.purchaseQualifier = purchaseQualifier;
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

    public NamedSerialNumberListTypeDefinition withAdditionalProperty(String name, Object value) {
        this.additionalProperties.put(name, value);
        return this;
    }

    @Override
    public String toString() {
        StringBuilder sb = new StringBuilder();
        sb.append(NamedSerialNumberListTypeDefinition.class.getName()).append('@').append(Integer.toHexString(System.identityHashCode(this))).append('[');
        sb.append("companyPrefix");
        sb.append('=');
        sb.append(((this.companyPrefix == null)?"<null>":this.companyPrefix));
        sb.append(',');
        sb.append("packedStatus");
        sb.append('=');
        sb.append(((this.packedStatus == null)?"<null>":this.packedStatus));
        sb.append(',');
        sb.append("filterValue");
        sb.append('=');
        sb.append(((this.filterValue == null)?"<null>":this.filterValue));
        sb.append(',');
        sb.append("serialNumberFormat");
        sb.append('=');
        sb.append(((this.serialNumberFormat == null)?"<null>":this.serialNumberFormat));
        sb.append(',');
        sb.append("serialNumberValue");
        sb.append('=');
        sb.append(((this.serialNumberValue == null)?"<null>":this.serialNumberValue));
        sb.append(',');
        sb.append("orderItemNumber");
        sb.append('=');
        sb.append(((this.orderItemNumber == null)?"<null>":this.orderItemNumber));
        sb.append(',');
        sb.append("barcodeContent");
        sb.append('=');
        sb.append(((this.barcodeContent == null)?"<null>":this.barcodeContent));
        sb.append(',');
        sb.append("packLevel");
        sb.append('=');
        sb.append(((this.packLevel == null)?"<null>":this.packLevel));
        sb.append(',');
        sb.append("purchaseQualifier");
        sb.append('=');
        sb.append(((this.purchaseQualifier == null)?"<null>":this.purchaseQualifier));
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
        result = ((result* 31)+((this.companyPrefix == null)? 0 :this.companyPrefix.hashCode()));
        result = ((result* 31)+((this.packedStatus == null)? 0 :this.packedStatus.hashCode()));
        result = ((result* 31)+((this.filterValue == null)? 0 :this.filterValue.hashCode()));
        result = ((result* 31)+((this.serialNumberFormat == null)? 0 :this.serialNumberFormat.hashCode()));
        result = ((result* 31)+((this.serialNumberValue == null)? 0 :this.serialNumberValue.hashCode()));
        result = ((result* 31)+((this.orderItemNumber == null)? 0 :this.orderItemNumber.hashCode()));
        result = ((result* 31)+((this.barcodeContent == null)? 0 :this.barcodeContent.hashCode()));
        result = ((result* 31)+((this.packLevel == null)? 0 :this.packLevel.hashCode()));
        result = ((result* 31)+((this.additionalProperties == null)? 0 :this.additionalProperties.hashCode()));
        result = ((result* 31)+((this.purchaseQualifier == null)? 0 :this.purchaseQualifier.hashCode()));
        return result;
    }

    @Override
    public boolean equals(Object other) {
        if (other == this) {
            return true;
        }
        if ((other instanceof NamedSerialNumberListTypeDefinition) == false) {
            return false;
        }
        NamedSerialNumberListTypeDefinition rhs = ((NamedSerialNumberListTypeDefinition) other);
        return (((((((((((this.companyPrefix == rhs.companyPrefix)||((this.companyPrefix!= null)&&this.companyPrefix.equals(rhs.companyPrefix)))&&((this.packedStatus == rhs.packedStatus)||((this.packedStatus!= null)&&this.packedStatus.equals(rhs.packedStatus))))&&((this.filterValue == rhs.filterValue)||((this.filterValue!= null)&&this.filterValue.equals(rhs.filterValue))))&&((this.serialNumberFormat == rhs.serialNumberFormat)||((this.serialNumberFormat!= null)&&this.serialNumberFormat.equals(rhs.serialNumberFormat))))&&((this.serialNumberValue == rhs.serialNumberValue)||((this.serialNumberValue!= null)&&this.serialNumberValue.equals(rhs.serialNumberValue))))&&((this.orderItemNumber == rhs.orderItemNumber)||((this.orderItemNumber!= null)&&this.orderItemNumber.equals(rhs.orderItemNumber))))&&((this.barcodeContent == rhs.barcodeContent)||((this.barcodeContent!= null)&&this.barcodeContent.equals(rhs.barcodeContent))))&&((this.packLevel == rhs.packLevel)||((this.packLevel!= null)&&this.packLevel.equals(rhs.packLevel))))&&((this.additionalProperties == rhs.additionalProperties)||((this.additionalProperties!= null)&&this.additionalProperties.equals(rhs.additionalProperties))))&&((this.purchaseQualifier == rhs.purchaseQualifier)||((this.purchaseQualifier!= null)&&this.purchaseQualifier.equals(rhs.purchaseQualifier))));
    }


    /**
     * Purchase Qualifier.
     * Purchase Qualifier.
     * 
     */
    @Generated("jsonschema2pojo")
    public enum PurchaseQualifier {

        DPS("DPS"),
        RDPS("RDPS"),
        IDPS("IDPS"),
        NA("NA");
        private final String value;
        private final static Map<String, PurchaseQualifier> CONSTANTS = new HashMap<String, PurchaseQualifier>();

        static {
            for (PurchaseQualifier c: values()) {
                CONSTANTS.put(c.value, c);
            }
        }

        PurchaseQualifier(String value) {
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
        public static PurchaseQualifier fromValue(String value) {
            PurchaseQualifier constant = CONSTANTS.get(value);
            if (constant == null) {
                throw new IllegalArgumentException(value);
            } else {
                return constant;
            }
        }

    }


    /**
     * Serial Number Format.
     * Serial Number Format.
     * 
     */
    @Generated("jsonschema2pojo")
    public enum SerialNumberFormat {

        AI_00("AI_00"),
        AI_01_AI_21("AI_01_AI_21"),
        CN_EDMC("CN_EDMC"),
        AI_8003("AI_8003"),
        GRAI_170("GRAI_170"),
        GRAI_96("GRAI_96"),
        SGTIN_198("SGTIN_198"),
        SGTIN_96("SGTIN_96"),
        SSCC_96("SSCC_96");
        private final String value;
        private final static Map<String, SerialNumberFormat> CONSTANTS = new HashMap<String, SerialNumberFormat>();

        static {
            for (SerialNumberFormat c: values()) {
                CONSTANTS.put(c.value, c);
            }
        }

        SerialNumberFormat(String value) {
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
        public static SerialNumberFormat fromValue(String value) {
            SerialNumberFormat constant = CONSTANTS.get(value);
            if (constant == null) {
                throw new IllegalArgumentException(value);
            } else {
                return constant;
            }
        }

    }

}
