package com.tracelink.dnp.sdk.models.rot;
import com.fasterxml.jackson.annotation.JsonProperty;
import java.util.Map;

public class ROTSchemaWrapper {
    @JsonProperty("schema")
    private ROTSchema schema;

    @JsonProperty("operationsByType")
    private Map<String, Object> operationsByType;

    public ROTSchema getSchema() {
        return schema;
    }

    public void setSchema(ROTSchema schema) {
        this.schema = schema;
    }

    public Map<String, Object> getOperationsByType() {
        return operationsByType;
    }

    public void setOperationsByType(Map<String, Object> operationsByType) {
        this.operationsByType = operationsByType;
    }

        // Getters and setters
    }
