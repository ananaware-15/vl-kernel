package com.tracelink.dnp.sdk.context.worldview.result;

import com.tracelink.dnp.utils.functional.Try;
import com.tracelink.dnp.utils.parser.JsonObject;

import java.util.Set;

public class ElasticsearchValidationResult {
    private String inputToValidate;
    private String schemaId;
    private int schemaVersion;
    private String partnerNetworkNodeId;
    private Set<String> partnerNetworkNodeIds;
    private Boolean processNetworkIdExists;
    private Boolean currentStateExists;
    private Try<JsonObject> result;
    private String docId;
    private String subType;

    /**
     * Constructor to create schema validation result
     *
     * @param toValidate    Document input/string to validate
     * @param result        Validation result
     * @param schemaId      Schema Id
     * @param schemaVersion Schema Version
     * @param partnerNetworkNodeId   partnerNetworkNodeId
     * @param partnerNetworkNodeIds   partnerNetworkNodeIds from the fkPartnerNetworkNodeIds field.
     * @param processNetworkIdExists flag to show if processNetworkId field exists or not
     * @param currentStateExists flag to show if currentState field exists or not
     * @param docId         Elasticsearch docId extracted from the input
     * @param subType      subType present in document
     */
    public ElasticsearchValidationResult(String toValidate,
                                         Try<JsonObject> result,
                                         String schemaId,
                                         int schemaVersion,
                                         String partnerNetworkNodeId,
                                         Set<String> partnerNetworkNodeIds,
                                         Boolean processNetworkIdExists,
                                         Boolean currentStateExists,
                                         String docId,
                                         String subType) {
        this.inputToValidate = toValidate;
        this.result = result;
        this.schemaId = schemaId;
        this.schemaVersion = schemaVersion;
        this.partnerNetworkNodeId = partnerNetworkNodeId;
        this.partnerNetworkNodeIds = partnerNetworkNodeIds;
        this.currentStateExists = currentStateExists;
        this.processNetworkIdExists = processNetworkIdExists;
        this.docId = docId;
        this.subType = subType;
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

    public void setResult(Try<JsonObject> result) {
        this.result = result;
    }

    public String getSchemaId() {
        return schemaId;
    }

    public int getSchemaVersion() {
        return schemaVersion;
    }

    public String getPartnerNetworkNodeId() {
        return partnerNetworkNodeId;
    }

    public Boolean processNetworkIdExists() {
        return processNetworkIdExists;
    }

    public Boolean currentStateExists() {
        return currentStateExists;
    }
    
    public String getDocId() {
        return docId;
    }

    public Set<String> getPartnerNetworkNodeIds() {
        return partnerNetworkNodeIds;
    }

    public void setPartnerNetworkNodeIds(Set<String> partnerNetworkNodeIds) {
        this.partnerNetworkNodeIds = partnerNetworkNodeIds;
    }

    public void setSubType(String subType) {
        this.subType = subType;
    }

    public String getSubType() {
        return subType;
    }
}
