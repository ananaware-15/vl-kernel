package com.tracelink.dnp.sdk.context.worldview.js.elasticsearch;

import com.fasterxml.jackson.annotation.JsonProperty;
import com.tracelink.dnp.polyglot.docs.annotations.JsClass;
import com.tracelink.dnp.polyglot.docs.annotations.JsProperty;
import org.elasticsearch.action.bulk.BulkItemResponse;
import org.elasticsearch.action.bulk.BulkResponse;

import java.util.Arrays;

@JsClass(displayName = "ElasticsearchBulkResponse",
        description = "Response from Elasticsearch action")
public class JsBulkResponse {

    private Long tookInMillis;
    private Long ingestTookInMillis;
    private JsBulkItemResponse[] jsBulkItemResponses;
    private boolean hasFailures;

    /**
     * Build a new JsBulkResponse from an Elasticsearch response.
     *
     * @param bulkResponse - Elasticsearch response
     * @return new JsBulkResponse
     */
    public static JsBulkResponse fromElasticsearchResponse(BulkResponse bulkResponse) {
        return new JsBulkResponse()
                .withTookInMillis(bulkResponse.getTook().getMillis())
                .withIngestTookInMillis(bulkResponse.getIngestTookInMillis())
                .withItems(bulkResponse.getItems())
                .withHasFailures(bulkResponse.hasFailures());

    }

    @JsonProperty("tookInMillis")
    @JsProperty(name = "tookInMillis", type = Long.class, description = "Time taken, in milliseconds")
    public Long getTookInMillis() {
        return tookInMillis;
    }

    public void setTookInMillis(Long tookInMillis) {
        this.tookInMillis = tookInMillis;
    }

    public JsBulkResponse withTookInMillis(Long tookInMillis) {
        this.tookInMillis = tookInMillis;
        return this;
    }

    @JsonProperty("ingestTookInMillis")
    @JsProperty(name = "ingestTookInMillis", type = Long.class, description = "Ingest time taken, in milliseconds")
    public Long getIngestTookInMillis() {
        return ingestTookInMillis;
    }

    public void setIngestTookInMillis(Long ingestTookInMillis) {
        this.ingestTookInMillis = ingestTookInMillis;
    }

    public JsBulkResponse withIngestTookInMillis(Long ingestTookInMillis) {
        this.ingestTookInMillis = ingestTookInMillis;
        return this;
    }

    @JsonProperty("jsBulkItemResponses")
    @JsProperty(name = "jsBulkItemResponses", type = JsBulkItemResponse.class, isArray = true,
            description = "Item responses")
    public JsBulkItemResponse[] getItems() {
        return jsBulkItemResponses;
    }

    @JsonProperty("jsBulkItemResponses")
    public void setItems(JsBulkItemResponse[] jsBulkItemResponses) {
        this.jsBulkItemResponses = jsBulkItemResponses;
    }

    /**
     * Set bulk response items
     *
     * @param bulkItemResponses bulkItemResponses
     * @return JsBulkResponse
     */
    public JsBulkResponse withItems(BulkItemResponse[] bulkItemResponses) {
        this.jsBulkItemResponses = Arrays.stream(bulkItemResponses)
                .map(JsBulkItemResponse::fromElasticsearchResponse)
                .toArray(JsBulkItemResponse[]::new);
        return this;
    }

    @JsonProperty("hasFailures")
    @JsProperty(name = "hasFailures", type = Boolean.class, description = "Whether response has failures")
    public boolean getHasFailures() {
        return hasFailures;
    }

    public void setHasFailures(boolean hasFailures) {
        this.hasFailures = hasFailures;
    }

    public JsBulkResponse withHasFailures(boolean hasFailures) {
        this.hasFailures = hasFailures;
        return this;
    }
}
