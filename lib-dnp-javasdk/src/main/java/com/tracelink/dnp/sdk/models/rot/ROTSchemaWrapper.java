package com.tracelink.dnp.sdk.models.rot;

import com.fasterxml.jackson.annotation.JsonProperty;

public class ROTSchemaWrapper {
    @JsonProperty("schema")
    private ROTSchema schema;

    @JsonProperty("schema")
    public ROTSchema getSchema() {
        return schema;
    }

    @JsonProperty("schema")
    public void setSchema(ROTSchema schema) {
        this.schema = schema;
    }
}
