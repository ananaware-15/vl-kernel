package com.tracelink.dnp.sdk.models.rot;

import com.fasterxml.jackson.annotation.JsonProperty;
import com.tracelink.dnp.utils.parser.Json;
import org.apache.commons.lang3.StringUtils;

public class ROTSchemaWrapper {
    @JsonProperty("schema")
    private String schema;

    @JsonProperty("schema")
    public String getSchema() {
        return schema;
    }

    @JsonProperty("schema")
    public void setSchema(String schema) {
        this.schema = schema;
    }


    /**
     * Retrieves the ROTSchema object from the schema string.
     *
     * This method decodes the stored schema string into an ROTSchema object.
     * It first checks if the schema string is empty, throwing an IllegalStateException if it is.
     * Then it attempts to decode the schema string into an ROTSchema object using Json.decodeValueRelaxed.
     *
     * @return The decoded ROTSchema object.
     * @throws IllegalStateException if the schema string is empty or null.
     * @throws RuntimeException if there's an error decoding the ROT Schema.
     */
    public ROTSchema getROTSchema() {
        if (StringUtils.isEmpty(getSchema())) {
            throw new IllegalStateException("Schema can not be empty");
        }
        return Json.decodeValueRelaxed(getSchema(), ROTSchema.class)
                .orElseThrow(ex -> new RuntimeException("Error decoding ROT Schema", ex));
    }
}
