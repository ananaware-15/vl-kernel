package com.tracelink.dnp.sdk.mpf.utils.pojos;

import com.fasterxml.jackson.annotation.JsonInclude;
import com.fasterxml.jackson.annotation.JsonProperty;
import com.fasterxml.jackson.annotation.JsonPropertyOrder;

import java.util.List;

@JsonInclude(JsonInclude.Include.NON_NULL)
@JsonPropertyOrder({"nestedFields", "field2"})
public class NestedArrayField {
    @JsonProperty("nestedFields")
    private List<NestedField> nestedFields;
    @JsonProperty("field2")
    private String field2;

    @JsonProperty("nestedFields")
    public List<NestedField> getNestedFields() {
        return nestedFields;
    }

    @JsonProperty("nestedFields")
    public void setNestedFields(List<NestedField> nestedFields) {
        this.nestedFields = nestedFields;
    }

    public NestedArrayField withNestedFields(List<NestedField> nestedFields) {
        this.nestedFields = nestedFields;
        return this;
    }

    @JsonProperty("field2")
    public String getField2() {
        return field2;
    }

    @JsonProperty("field2")
    public void setField2(String field2) {
        this.field2 = field2;
    }

    public NestedArrayField withField2(String field2) {
        this.field2 = field2;
        return this;
    }

    @Override
    public boolean equals(Object obj) {
        if (obj instanceof NestedArrayField) {
            NestedArrayField other = (NestedArrayField) obj;
            return other.getField2().equals(this.getField2())
                    && other.nestedFields.size() == this.nestedFields.size();
        } else {
            return super.equals(obj);
        }
    }
}