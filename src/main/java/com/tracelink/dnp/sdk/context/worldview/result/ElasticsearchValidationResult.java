package com.tracelink.dnp.sdk.context.worldview.result;

import com.tracelink.dnp.utils.functional.Try;
import com.tracelink.dnp.utils.parser.JsonObject;

public class ElasticsearchValidationResult {
    private String inputToValidate;
    private Try<JsonObject> result;

    public ElasticsearchValidationResult(String toValidate, Try<JsonObject> result) {
        this.inputToValidate = toValidate;
        this.result = result;
    }

    public String getInputToValidate() {
        return inputToValidate;
    }

    public Try<JsonObject> getResult() {
        return result;
    }

}
