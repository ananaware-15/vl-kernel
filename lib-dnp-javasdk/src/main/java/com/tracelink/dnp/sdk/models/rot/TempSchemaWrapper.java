package com.tracelink.dnp.sdk.models.rot;
import com.fasterxml.jackson.annotation.JsonProperty;
import java.util.Map;

public class TempSchemaWrapper {
    @JsonProperty("schema")
    private RotSchema schema;

    @JsonProperty("operationsByType")
    private Map<String, Object> operationsByType;

    public RotSchema getSchema() {
        return schema;
    }

    public void setSchema(RotSchema schema) {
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
