package com.tracelink.dnp.sdk.models.rot;

import com.fasterxml.jackson.annotation.JsonProperty;
import com.fasterxml.jackson.core.JsonParser;
import com.fasterxml.jackson.databind.DeserializationContext;
import com.fasterxml.jackson.databind.JsonDeserializer;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.annotation.JsonDeserialize;

import java.io.IOException;
import java.util.ArrayList;
import java.util.List;

public class FtProperties {
    @JsonProperty("displayName")
    private String displayName;

    @JsonProperty("name")
    private String name;

    @JsonProperty("visualization")
    private String visualization;

    @JsonProperty("formattedFieldName")
    private String formattedFieldName;

    @JsonProperty("relatedBusinessObjectType")
    private String relatedBusinessObjectType;

    @JsonProperty("shortDisplayExpression")
    private String shortDisplayExpression;

    @JsonProperty("longDisplayExpression")
    private String longDisplayExpression;

    @JsonProperty("typeaheadSearchByFields")
    private List<String> typeaheadSearchByFields;

    @JsonProperty("dateTimeFormat")
    private String dateTimeFormat;

    @JsonProperty("maxLength")
    private Integer maxLength;

    @JsonProperty("isDecimal")
    private Boolean isDecimal;

    @JsonProperty("minValue")
    private Double minValue;

    @JsonProperty("maxValue")
    private Double maxValue;

    @JsonProperty("standardPickListName")
    private String standardPickListName;

    @JsonProperty("standardPickListScope")
    private String standardPickListScope;

    @JsonProperty("defaultDecimalValue")
    private Double defaultDecimalValue;

    @JsonProperty("defaultValue")
    private String defaultValue;

    @JsonProperty("defaultSelection")
    //@JsonDeserialize(using = DefaultSelectionDeserializer.class)
    private String defaultSelection;

    @JsonProperty("cloneAction")
    private String cloneAction;

    public String getDisplayName() {
        return displayName;
    }

    public void setDisplayName(String displayName) {
        this.displayName = displayName;
    }

    public String getName() {
        return name;
    }

    public void setName(String name) {
        this.name = name;
    }

    public String getVisualization() {
        return visualization;
    }

    public void setVisualization(String visualization) {
        this.visualization = visualization;
    }

    public String getFormattedFieldName() {
        return formattedFieldName;
    }

    public void setFormattedFieldName(String formattedFieldName) {
        this.formattedFieldName = formattedFieldName;
    }

    public String getRelatedBusinessObjectType() {
        return relatedBusinessObjectType;
    }

    public void setRelatedBusinessObjectType(String relatedBusinessObjectType) {
        this.relatedBusinessObjectType = relatedBusinessObjectType;
    }

    public String getShortDisplayExpression() {
        return shortDisplayExpression;
    }

    public void setShortDisplayExpression(String shortDisplayExpression) {
        this.shortDisplayExpression = shortDisplayExpression;
    }

    public String getLongDisplayExpression() {
        return longDisplayExpression;
    }

    public void setLongDisplayExpression(String longDisplayExpression) {
        this.longDisplayExpression = longDisplayExpression;
    }

    public List<String> getTypeaheadSearchByFields() {
        return typeaheadSearchByFields;
    }

    public void setTypeaheadSearchByFields(List<String> typeaheadSearchByFields) {
        this.typeaheadSearchByFields = typeaheadSearchByFields;
    }

    public String getDateTimeFormat() {
        return dateTimeFormat;
    }

    public void setDateTimeFormat(String dateTimeFormat) {
        this.dateTimeFormat = dateTimeFormat;
    }

    public Integer getMaxLength() {
        return maxLength;
    }

    public void setMaxLength(Integer maxLength) {
        this.maxLength = maxLength;
    }

    public Boolean getDecimal() {
        return isDecimal;
    }

    public void setDecimal(Boolean decimal) {
        isDecimal = decimal;
    }

    public Double getMinValue() {
        return minValue;
    }

    public void setMinValue(Double minValue) {
        this.minValue = minValue;
    }

    public Double getMaxValue() {
        return maxValue;
    }

    public void setMaxValue(Double maxValue) {
        this.maxValue = maxValue;
    }

    public String getStandardPickListName() {
        return standardPickListName;
    }

    public void setStandardPickListName(String standardPickListName) {
        this.standardPickListName = standardPickListName;
    }

    public String getStandardPickListScope() {
        return standardPickListScope;
    }

    public void setStandardPickListScope(String standardPickListScope) {
        this.standardPickListScope = standardPickListScope;
    }

    public Double getDefaultDecimalValue() {
        return defaultDecimalValue;
    }

    public void setDefaultDecimalValue(Double defaultDecimalValue) {
        this.defaultDecimalValue = defaultDecimalValue;
    }

    public String getDefaultValue() {
        return defaultValue;
    }

    public void setDefaultValue(String defaultValue) {
        this.defaultValue = defaultValue;
    }

    public String getDefaultSelection() {
        return defaultSelection;
    }

    public void setDefaultSelection(String defaultSelection) {
        this.defaultSelection = defaultSelection;
    }

    public String getCloneAction() {
        return cloneAction;
    }

    public void setCloneAction(String cloneAction) {
        this.cloneAction = cloneAction;
    }

    static class DefaultSelectionDeserializer extends JsonDeserializer<List<String>> {
        @Override
        public List<String> deserialize(JsonParser jp, DeserializationContext ctxt) throws IOException {
            JsonNode node = jp.getCodec().readTree(jp);
            List<String> result = new ArrayList<>();

            if (node.isArray()) {
                for (JsonNode elementNode : node) {
                    result.add(elementNode.asText());
                }
            } else if (node.isTextual()) {
                result.add(node.asText());
            }

            return result;
        }
    }
}