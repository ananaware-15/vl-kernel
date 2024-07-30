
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
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;


/**
 * SOM Item Detail Type Definition.
 * SOM Item Detail Type Definition.
 * 
 */
@JsonInclude(JsonInclude.Include.NON_NULL)
@JsonPropertyOrder({
    "packageSpecification",
    "itemCode",
    "lotNumber",
    "countryDrugCode",
    "marketCountryCode",
    "codeLevel",
    "manufacturingDate",
    "extensionField",
    "packageRatio",
    "internalMaterialCode",
    "productType",
    "expirationDate"
})
public class SomItemDetailTypeDefinition {

    /**
     * Package Specification.
     * Package Specification.
     * 
     */
    @JsonProperty("packageSpecification")
    @JsonPropertyDescription("Package Specification")
    private String packageSpecification;
    /**
     * Packaging Code Information Type Definition.
     * Packaging Code Information Type Definition.
     * 
     */
    @JsonProperty("itemCode")
    @JsonPropertyDescription("Packaging Code Information Type Definition")
    private PackagingCodeInformationTypeDefinition itemCode;
    /**
     * lotNumber.
     * lotNumber.
     * 
     */
    @JsonProperty("lotNumber")
    @JsonPropertyDescription("lotNumber")
    private String lotNumber;
    /**
     * US Item Code Type Definition.
     * US Item Code Type Definition.
     * 
     */
    @JsonProperty("countryDrugCode")
    @JsonPropertyDescription("US Item Code Type Definition")
    private UsItemCodeTypeDefinition countryDrugCode;
    /**
     * Market Country Code.
     * Market Country Code.
     * 
     */
    @JsonProperty("marketCountryCode")
    @JsonPropertyDescription("Market Country Code")
    private String marketCountryCode;
    /**
     * Code Level.
     * Code Level.
     * 
     */
    @JsonProperty("codeLevel")
    @JsonPropertyDescription("Code Level")
    private String codeLevel;
    /**
     * Manufacturing Date.
     * Manufacturing Date.
     * 
     */
    @JsonProperty("manufacturingDate")
    @JsonPropertyDescription("Manufacturing Date")
    private String manufacturingDate;
    @JsonProperty("extensionField")
    private List<NameValueTypeDefinition> extensionField = new ArrayList<NameValueTypeDefinition>();
    /**
     * Package Ratio.
     * Package Ratio.
     * 
     */
    @JsonProperty("packageRatio")
    @JsonPropertyDescription("Package Ratio")
    private String packageRatio;
    /**
     * Internal Material Code.
     * Internal Material Code.
     * 
     */
    @JsonProperty("internalMaterialCode")
    @JsonPropertyDescription("Internal Material Code")
    private String internalMaterialCode;
    /**
     * Product Type.
     * Product Type.
     * 
     */
    @JsonProperty("productType")
    @JsonPropertyDescription("Product Type")
    private ProductType productType;
    /**
     * ExpirationDate.
     * ExpirationDate.
     * 
     */
    @JsonProperty("expirationDate")
    @JsonPropertyDescription("ExpirationDate")
    private String expirationDate;
    @JsonIgnore
    private Map<String, Object> additionalProperties = new HashMap<String, Object>();

    /**
     * Package Specification.
     * Package Specification.
     * 
     */
    @JsonProperty("packageSpecification")
    public String getPackageSpecification() {
        return packageSpecification;
    }

    /**
     * Package Specification.
     * Package Specification.
     * 
     */
    @JsonProperty("packageSpecification")
    public void setPackageSpecification(String packageSpecification) {
        this.packageSpecification = packageSpecification;
    }

    public SomItemDetailTypeDefinition withPackageSpecification(String packageSpecification) {
        this.packageSpecification = packageSpecification;
        return this;
    }

    /**
     * Packaging Code Information Type Definition.
     * Packaging Code Information Type Definition.
     * 
     */
    @JsonProperty("itemCode")
    public PackagingCodeInformationTypeDefinition getItemCode() {
        return itemCode;
    }

    /**
     * Packaging Code Information Type Definition.
     * Packaging Code Information Type Definition.
     * 
     */
    @JsonProperty("itemCode")
    public void setItemCode(PackagingCodeInformationTypeDefinition itemCode) {
        this.itemCode = itemCode;
    }

    public SomItemDetailTypeDefinition withItemCode(PackagingCodeInformationTypeDefinition itemCode) {
        this.itemCode = itemCode;
        return this;
    }

    /**
     * lotNumber.
     * lotNumber.
     * 
     */
    @JsonProperty("lotNumber")
    public String getLotNumber() {
        return lotNumber;
    }

    /**
     * lotNumber.
     * lotNumber.
     * 
     */
    @JsonProperty("lotNumber")
    public void setLotNumber(String lotNumber) {
        this.lotNumber = lotNumber;
    }

    public SomItemDetailTypeDefinition withLotNumber(String lotNumber) {
        this.lotNumber = lotNumber;
        return this;
    }

    /**
     * US Item Code Type Definition.
     * US Item Code Type Definition.
     * 
     */
    @JsonProperty("countryDrugCode")
    public UsItemCodeTypeDefinition getCountryDrugCode() {
        return countryDrugCode;
    }

    /**
     * US Item Code Type Definition.
     * US Item Code Type Definition.
     * 
     */
    @JsonProperty("countryDrugCode")
    public void setCountryDrugCode(UsItemCodeTypeDefinition countryDrugCode) {
        this.countryDrugCode = countryDrugCode;
    }

    public SomItemDetailTypeDefinition withCountryDrugCode(UsItemCodeTypeDefinition countryDrugCode) {
        this.countryDrugCode = countryDrugCode;
        return this;
    }

    /**
     * Market Country Code.
     * Market Country Code.
     * 
     */
    @JsonProperty("marketCountryCode")
    public String getMarketCountryCode() {
        return marketCountryCode;
    }

    /**
     * Market Country Code.
     * Market Country Code.
     * 
     */
    @JsonProperty("marketCountryCode")
    public void setMarketCountryCode(String marketCountryCode) {
        this.marketCountryCode = marketCountryCode;
    }

    public SomItemDetailTypeDefinition withMarketCountryCode(String marketCountryCode) {
        this.marketCountryCode = marketCountryCode;
        return this;
    }

    /**
     * Code Level.
     * Code Level.
     * 
     */
    @JsonProperty("codeLevel")
    public String getCodeLevel() {
        return codeLevel;
    }

    /**
     * Code Level.
     * Code Level.
     * 
     */
    @JsonProperty("codeLevel")
    public void setCodeLevel(String codeLevel) {
        this.codeLevel = codeLevel;
    }

    public SomItemDetailTypeDefinition withCodeLevel(String codeLevel) {
        this.codeLevel = codeLevel;
        return this;
    }

    /**
     * Manufacturing Date.
     * Manufacturing Date.
     * 
     */
    @JsonProperty("manufacturingDate")
    public String getManufacturingDate() {
        return manufacturingDate;
    }

    /**
     * Manufacturing Date.
     * Manufacturing Date.
     * 
     */
    @JsonProperty("manufacturingDate")
    public void setManufacturingDate(String manufacturingDate) {
        this.manufacturingDate = manufacturingDate;
    }

    public SomItemDetailTypeDefinition withManufacturingDate(String manufacturingDate) {
        this.manufacturingDate = manufacturingDate;
        return this;
    }

    @JsonProperty("extensionField")
    public List<NameValueTypeDefinition> getExtensionField() {
        return extensionField;
    }

    @JsonProperty("extensionField")
    public void setExtensionField(List<NameValueTypeDefinition> extensionField) {
        this.extensionField = extensionField;
    }

    public SomItemDetailTypeDefinition withExtensionField(List<NameValueTypeDefinition> extensionField) {
        this.extensionField = extensionField;
        return this;
    }

    /**
     * Package Ratio.
     * Package Ratio.
     * 
     */
    @JsonProperty("packageRatio")
    public String getPackageRatio() {
        return packageRatio;
    }

    /**
     * Package Ratio.
     * Package Ratio.
     * 
     */
    @JsonProperty("packageRatio")
    public void setPackageRatio(String packageRatio) {
        this.packageRatio = packageRatio;
    }

    public SomItemDetailTypeDefinition withPackageRatio(String packageRatio) {
        this.packageRatio = packageRatio;
        return this;
    }

    /**
     * Internal Material Code.
     * Internal Material Code.
     * 
     */
    @JsonProperty("internalMaterialCode")
    public String getInternalMaterialCode() {
        return internalMaterialCode;
    }

    /**
     * Internal Material Code.
     * Internal Material Code.
     * 
     */
    @JsonProperty("internalMaterialCode")
    public void setInternalMaterialCode(String internalMaterialCode) {
        this.internalMaterialCode = internalMaterialCode;
    }

    public SomItemDetailTypeDefinition withInternalMaterialCode(String internalMaterialCode) {
        this.internalMaterialCode = internalMaterialCode;
        return this;
    }

    /**
     * Product Type.
     * Product Type.
     * 
     */
    @JsonProperty("productType")
    public ProductType getProductType() {
        return productType;
    }

    /**
     * Product Type.
     * Product Type.
     * 
     */
    @JsonProperty("productType")
    public void setProductType(ProductType productType) {
        this.productType = productType;
    }

    public SomItemDetailTypeDefinition withProductType(ProductType productType) {
        this.productType = productType;
        return this;
    }

    /**
     * ExpirationDate.
     * ExpirationDate.
     * 
     */
    @JsonProperty("expirationDate")
    public String getExpirationDate() {
        return expirationDate;
    }

    /**
     * ExpirationDate.
     * ExpirationDate.
     * 
     */
    @JsonProperty("expirationDate")
    public void setExpirationDate(String expirationDate) {
        this.expirationDate = expirationDate;
    }

    public SomItemDetailTypeDefinition withExpirationDate(String expirationDate) {
        this.expirationDate = expirationDate;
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

    public SomItemDetailTypeDefinition withAdditionalProperty(String name, Object value) {
        this.additionalProperties.put(name, value);
        return this;
    }

    @Override
    public String toString() {
        StringBuilder sb = new StringBuilder();
        sb.append(SomItemDetailTypeDefinition.class.getName()).append('@').append(Integer.toHexString(System.identityHashCode(this))).append('[');
        sb.append("packageSpecification");
        sb.append('=');
        sb.append(((this.packageSpecification == null)?"<null>":this.packageSpecification));
        sb.append(',');
        sb.append("itemCode");
        sb.append('=');
        sb.append(((this.itemCode == null)?"<null>":this.itemCode));
        sb.append(',');
        sb.append("lotNumber");
        sb.append('=');
        sb.append(((this.lotNumber == null)?"<null>":this.lotNumber));
        sb.append(',');
        sb.append("countryDrugCode");
        sb.append('=');
        sb.append(((this.countryDrugCode == null)?"<null>":this.countryDrugCode));
        sb.append(',');
        sb.append("marketCountryCode");
        sb.append('=');
        sb.append(((this.marketCountryCode == null)?"<null>":this.marketCountryCode));
        sb.append(',');
        sb.append("codeLevel");
        sb.append('=');
        sb.append(((this.codeLevel == null)?"<null>":this.codeLevel));
        sb.append(',');
        sb.append("manufacturingDate");
        sb.append('=');
        sb.append(((this.manufacturingDate == null)?"<null>":this.manufacturingDate));
        sb.append(',');
        sb.append("extensionField");
        sb.append('=');
        sb.append(((this.extensionField == null)?"<null>":this.extensionField));
        sb.append(',');
        sb.append("packageRatio");
        sb.append('=');
        sb.append(((this.packageRatio == null)?"<null>":this.packageRatio));
        sb.append(',');
        sb.append("internalMaterialCode");
        sb.append('=');
        sb.append(((this.internalMaterialCode == null)?"<null>":this.internalMaterialCode));
        sb.append(',');
        sb.append("productType");
        sb.append('=');
        sb.append(((this.productType == null)?"<null>":this.productType));
        sb.append(',');
        sb.append("expirationDate");
        sb.append('=');
        sb.append(((this.expirationDate == null)?"<null>":this.expirationDate));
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
        result = ((result* 31)+((this.packageSpecification == null)? 0 :this.packageSpecification.hashCode()));
        result = ((result* 31)+((this.itemCode == null)? 0 :this.itemCode.hashCode()));
        result = ((result* 31)+((this.lotNumber == null)? 0 :this.lotNumber.hashCode()));
        result = ((result* 31)+((this.countryDrugCode == null)? 0 :this.countryDrugCode.hashCode()));
        result = ((result* 31)+((this.marketCountryCode == null)? 0 :this.marketCountryCode.hashCode()));
        result = ((result* 31)+((this.codeLevel == null)? 0 :this.codeLevel.hashCode()));
        result = ((result* 31)+((this.manufacturingDate == null)? 0 :this.manufacturingDate.hashCode()));
        result = ((result* 31)+((this.extensionField == null)? 0 :this.extensionField.hashCode()));
        result = ((result* 31)+((this.packageRatio == null)? 0 :this.packageRatio.hashCode()));
        result = ((result* 31)+((this.additionalProperties == null)? 0 :this.additionalProperties.hashCode()));
        result = ((result* 31)+((this.internalMaterialCode == null)? 0 :this.internalMaterialCode.hashCode()));
        result = ((result* 31)+((this.productType == null)? 0 :this.productType.hashCode()));
        result = ((result* 31)+((this.expirationDate == null)? 0 :this.expirationDate.hashCode()));
        return result;
    }

    @Override
    public boolean equals(Object other) {
        if (other == this) {
            return true;
        }
        if ((other instanceof SomItemDetailTypeDefinition) == false) {
            return false;
        }
        SomItemDetailTypeDefinition rhs = ((SomItemDetailTypeDefinition) other);
        return ((((((((((((((this.packageSpecification == rhs.packageSpecification)||((this.packageSpecification!= null)&&this.packageSpecification.equals(rhs.packageSpecification)))&&((this.itemCode == rhs.itemCode)||((this.itemCode!= null)&&this.itemCode.equals(rhs.itemCode))))&&((this.lotNumber == rhs.lotNumber)||((this.lotNumber!= null)&&this.lotNumber.equals(rhs.lotNumber))))&&((this.countryDrugCode == rhs.countryDrugCode)||((this.countryDrugCode!= null)&&this.countryDrugCode.equals(rhs.countryDrugCode))))&&((this.marketCountryCode == rhs.marketCountryCode)||((this.marketCountryCode!= null)&&this.marketCountryCode.equals(rhs.marketCountryCode))))&&((this.codeLevel == rhs.codeLevel)||((this.codeLevel!= null)&&this.codeLevel.equals(rhs.codeLevel))))&&((this.manufacturingDate == rhs.manufacturingDate)||((this.manufacturingDate!= null)&&this.manufacturingDate.equals(rhs.manufacturingDate))))&&((this.extensionField == rhs.extensionField)||((this.extensionField!= null)&&this.extensionField.equals(rhs.extensionField))))&&((this.packageRatio == rhs.packageRatio)||((this.packageRatio!= null)&&this.packageRatio.equals(rhs.packageRatio))))&&((this.additionalProperties == rhs.additionalProperties)||((this.additionalProperties!= null)&&this.additionalProperties.equals(rhs.additionalProperties))))&&((this.internalMaterialCode == rhs.internalMaterialCode)||((this.internalMaterialCode!= null)&&this.internalMaterialCode.equals(rhs.internalMaterialCode))))&&((this.productType == rhs.productType)||((this.productType!= null)&&this.productType.equals(rhs.productType))))&&((this.expirationDate == rhs.expirationDate)||((this.expirationDate!= null)&&this.expirationDate.equals(rhs.expirationDate))));
    }


    /**
     * Product Type.
     * Product Type.
     * 
     */
    @Generated("jsonschema2pojo")
    public enum ProductType {

        DERIVATIVE_PRODUCT("DERIVATIVE_PRODUCT"),
        MEDICAL_DEVICE("MEDICAL_DEVICE"),
        NUTRITIONAL_PRODUCT("NUTRITIONAL_PRODUCT"),
        OTC_DRUG("OTC_DRUG"),
        PRESCRIPTION_DRUG("PRESCRIPTION_DRUG"),
        UNKNOWN("UNKNOWN"),
        BULK_PHARMACEUTICAL("BULK_PHARMACEUTICAL"),
        FOOD_SUPPLEMENT("FOOD_SUPPLEMENT");
        private final String value;
        private final static Map<String, ProductType> CONSTANTS = new HashMap<String, ProductType>();

        static {
            for (ProductType c: values()) {
                CONSTANTS.put(c.value, c);
            }
        }

        ProductType(String value) {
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
        public static ProductType fromValue(String value) {
            ProductType constant = CONSTANTS.get(value);
            if (constant == null) {
                throw new IllegalArgumentException(value);
            } else {
                return constant;
            }
        }

    }

}
