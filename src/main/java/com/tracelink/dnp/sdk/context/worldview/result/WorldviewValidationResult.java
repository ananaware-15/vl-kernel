package com.tracelink.dnp.sdk.context.worldview.result;

import com.fasterxml.jackson.databind.JsonNode;
import com.tracelink.dnp.utils.functional.Try;

public class WorldviewValidationResult {
    private JsonNode nodeToValidate;
    private Try<JsonNode> result;

    public WorldviewValidationResult (JsonNode nodeToValidate, Try<JsonNode> result) {
        this.nodeToValidate = nodeToValidate;
        this.result = result;
    }

    public JsonNode getNodeToValidate() {
        return nodeToValidate;
    }

    public Try<JsonNode> getResult() {
        return result;
    }

}
