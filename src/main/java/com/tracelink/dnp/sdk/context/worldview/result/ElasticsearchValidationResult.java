package com.tracelink.dnp.sdk.context.worldview.result;

import com.tracelink.dnp.utils.functional.Try;
import com.tracelink.dnp.utils.parser.JsonObject;

public class ElasticsearchValidationResult {
    private String inputToValidate;
    private Boolean processNetworkIdExists;
    private Try<JsonObject> result;
    private String docId;

    /**
     * Constructor to create schema validation result
     *
     * @param toValidate    Document input/string to validate
     * @param result        Validaton result
     * @param processNetworkIdExists flag to show if processNetworkId field exists or not
     * @param docId         Elasticsearch docId extracted from the input
     */
    public ElasticsearchValidationResult(String toValidate,
                                         Try<JsonObject> result,
                                         Boolean processNetworkIdExists,
                                         String docId) {
        this.inputToValidate = toValidate;
        this.result = result;
        this.processNetworkIdExists = processNetworkIdExists;
        this.docId = docId;
    }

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
        inputToValidate = inputToValidate
                .replace("\n", " ")
                .replace("\t", "");

        if (summaryLength >= inputToValidate.length()) {
            return inputToValidate;
        } else {
            return inputToValidate.substring(0, summaryLength) + "...";
        }
    }

    public Try<JsonObject> getResult() {
        return result;
    }

    public Boolean processNetworkIdExists() {
        return processNetworkIdExists;
    }
    
    public String getDocId() {
        return docId;
    }
}
