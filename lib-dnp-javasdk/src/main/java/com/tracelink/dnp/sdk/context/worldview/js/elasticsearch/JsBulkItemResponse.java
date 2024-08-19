package com.tracelink.dnp.sdk.context.worldview.js.elasticsearch;

import com.fasterxml.jackson.annotation.JsonProperty;
import com.tracelink.dnp.polyglot.docs.annotations.JsClass;
import com.tracelink.dnp.polyglot.docs.annotations.JsProperty;
import org.elasticsearch.action.DocWriteRequest;
import org.elasticsearch.action.DocWriteResponse;
import org.elasticsearch.action.bulk.BulkItemResponse;
import org.elasticsearch.rest.RestStatus;

@JsClass(displayName = "ElasticsearchBulkItemResponse",
        description = "Elasticsearch bulk item response")
public class JsBulkItemResponse {

    private String index;
    private String type;
    private DocWriteRequest.OpType opType;
    private String id;
    private RestStatus failureRestStatus;
    private String failureMessage;
    private DocWriteResponse.Result responseResult;

    /**
     * Build a new JsBulkItemResponse from an Elasticsearch response.
     *
     * @param bulkItemResponse - Elasticsearch response
     * @return new JsBulkItemResponse
     */
    public static JsBulkItemResponse fromElasticsearchResponse(BulkItemResponse bulkItemResponse) {
        return new JsBulkItemResponse()
                .withIndex(bulkItemResponse.getIndex())
                .withType(bulkItemResponse.getType())
                .withId(bulkItemResponse.getId())
                .withOpType(bulkItemResponse.getOpType())
                .withResponseResult(bulkItemResponse.getResponse() == null
                        ? null : bulkItemResponse.getResponse().getResult())
                .withFailureStatus(bulkItemResponse.getFailure() == null
                        ? null : bulkItemResponse.getFailure().getStatus())
                .withFailureMessage(bulkItemResponse.getFailure() == null
                        ? null : bulkItemResponse.getFailure().getMessage());
    }

    @JsonProperty("index")
    @JsProperty(name = "index", type = String.class, description = "Bulk item index")
    public String getIndex() {
        return index;
    }

    public void setIndex(String index) {
        this.index = index;
    }

    public JsBulkItemResponse withIndex(String index) {
        this.index = index;
        return this;
    }

    @JsonProperty("type")
    @JsProperty(name = "type", type = String.class, description = "Bulk item type")
    public String getType() {
        return type;
    }

    public void setType(String type) {
        this.type = type;
    }

    public JsBulkItemResponse withType(String type) {
        this.type = type;
        return this;
    }

    @JsonProperty("opType")
    @JsProperty(name = "opType", type = String.class, description = "Bulk item OP type")
    public DocWriteRequest.OpType getOpType() {
        return opType;
    }

    public void setOpType(DocWriteRequest.OpType opType) {
        this.opType = opType;
    }

    public JsBulkItemResponse withOpType(DocWriteRequest.OpType opType) {
        this.opType = opType;
        return this;
    }

    @JsonProperty("id")
    @JsProperty(name = "id", type = String.class, description = "Bulk item ID")
    public String getId() {
        return id;
    }

    public void setId(String id) {
        this.id = id;
    }

    public JsBulkItemResponse withId(String id) {
        this.id = id;
        return this;
    }

    @JsonProperty("failureRestStatus")
    @JsProperty(name = "failureRestStatus", type = String.class, description = "Bulk item failure rest status")
    public RestStatus getFailureRestStatus() {
        return failureRestStatus;
    }

    public void setFailureRestStatus(RestStatus failureRestStatus) {
        this.failureRestStatus = failureRestStatus;
    }

    public JsBulkItemResponse withFailureStatus(RestStatus failureRestStatus) {
        this.failureRestStatus = failureRestStatus;
        return this;
    }

    @JsonProperty("failureMessage")
    @JsProperty(name = "failureMessage", type = String.class, description = "Bulk item failure message")
    public String getFailureMessage() {
        return failureMessage;
    }

    public void setFailureMessage(String failureMessage) {
        this.failureMessage = failureMessage;
    }

    public JsBulkItemResponse withFailureMessage(String failureMessage) {
        this.failureMessage = failureMessage;
        return this;
    }

    @JsonProperty("responseResult")
    @JsProperty(name = "responseResult", type = String.class, description = "Bulk item response result")
    public DocWriteResponse.Result getResponseResult() {
        return responseResult;
    }

    public void setResponseResult(DocWriteResponse.Result responseResult) {
        this.responseResult = responseResult;
    }

    public JsBulkItemResponse withResponseResult(DocWriteResponse.Result responseResult) {
        this.responseResult = responseResult;
        return this;
    }
}
