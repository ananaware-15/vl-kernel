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

    /**
     * Return the shortened version of the input in one line
     *
     * @param summaryLength the length of the summary
     * @return summary string
     */
    public String getInputToValidateSummary(int summaryLength) {
        if (summaryLength >= inputToValidate.length()) {
            return inputToValidate;
        } else {
            return inputToValidate
                    .substring(0, summaryLength)
                    .replace("\n", "")
                    .replace("\r", "")
                    .replace("\t", "") + "...";
        }
    }

    public Try<JsonObject> getResult() {
        return result;
    }

}
