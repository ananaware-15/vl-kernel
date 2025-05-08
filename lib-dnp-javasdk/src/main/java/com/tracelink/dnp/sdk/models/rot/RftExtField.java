package com.tracelink.dnp.sdk.models.rot;

import com.fasterxml.jackson.annotation.JsonProperty;
import com.fasterxml.jackson.databind.annotation.JsonDeserialize;
import com.fasterxml.jackson.databind.DeserializationContext;
import com.fasterxml.jackson.databind.JsonDeserializer;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.apache.commons.lang3.StringUtils;

import java.io.IOException;
import java.util.HashMap;
import java.util.Map;
import java.util.Iterator;

@JsonDeserialize(using = RftExtField.RftExtFieldDeserializer.class)
public class RftExtField extends Field {

    @JsonProperty("data")
    private Map<String, RftExtField> fields;

    // Getters and setters
    public Map<String, RftExtField> getFields() {
        return fields;
    }

    public void setFields(Map<String, RftExtField> fields) {
        this.fields = fields;
    }

    public static class RftExtFieldDeserializer extends JsonDeserializer<RftExtField> {
        @Override
        public RftExtField deserialize(com.fasterxml.jackson.core.JsonParser jp, DeserializationContext ctxt)
                throws IOException {
            ObjectMapper mapper = (ObjectMapper) jp.getCodec();
            JsonNode node = mapper.readTree(jp);
            RftExtField field = new RftExtField();

            if (node.has("tl_fieldType")) {
                field.setTlFieldType(mapper.treeToValue(node.get("tl_fieldType"), TLFieldType.class));
            }

            if (node.has("tl_fieldRules")) {
                field.setTlFieldRules(mapper.treeToValue(node.get("tl_fieldRules"), FieldRule.class));
            }

            Map<String, RftExtField> groupFields = new HashMap<>();
            Iterator<Map.Entry<String, JsonNode>> fields = node.fields();
            while (fields.hasNext()) {
                Map.Entry<String, JsonNode> entry = fields.next();
                String key = entry.getKey();
                if (!StringUtils.equalsAny(key, "tl_fieldType", "tl_fieldRules", "tl_search", "tl_isSystemField")) {
                    groupFields.put(key, mapper.treeToValue(entry.getValue(), RftExtField.class));
                }
            }
            field.setFields(groupFields);

            return field;
        }
    }
}