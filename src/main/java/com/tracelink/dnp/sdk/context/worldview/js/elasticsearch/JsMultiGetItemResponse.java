package com.tracelink.dnp.sdk.context.worldview.js.elasticsearch;

import com.fasterxml.jackson.annotation.JsonProperty;
import org.elasticsearch.action.get.MultiGetItemResponse;

import java.util.Map;

public class JsMultiGetItemResponse {

    private String index;
    private String type;
    private String id;
    private boolean found;
    private Map<String, Object> sourceAsMap;

    /**
     * Build a new JsMultiGetItemResponse from an Elasticsearch response.
     *
     * @param multiGetItemResponse - Elasticsearch response
     * @return new JsMultiGetItemResponse
     */
    public static JsMultiGetItemResponse fromElasticsearchResponse(MultiGetItemResponse multiGetItemResponse) {
        return new JsMultiGetItemResponse()
                .withIndex(multiGetItemResponse.getIndex())
                .withType(multiGetItemResponse.getType())
                .withId(multiGetItemResponse.getId())
                .withFound(multiGetItemResponse.getResponse().isExists())
                .withSourceAsMap(multiGetItemResponse.getResponse().getSourceAsMap());
    }

    @JsonProperty("index")
    public String getIndex() {
        return index;
    }

    public void setIndex(String index) {
        this.index = index;
    }

    public JsMultiGetItemResponse withIndex(String index) {
        this.index = index;
        return this;
    }

    @JsonProperty("type")
    public String getType() {
        return type;
    }

    public void setType(String type) {
        this.type = type;
    }

    public JsMultiGetItemResponse withType(String type) {
        this.type = type;
        return this;
    }

    @JsonProperty("id")
    public String getId() {
        return id;
    }

    public void setId(String id) {
        this.id = id;
    }

    public JsMultiGetItemResponse withId(String id) {
        this.id = id;
        return this;
    }

    @JsonProperty("found")
    public boolean getFound() {
        return found;
    }

    public void setFound(Map<String, Object> sourceAsMap) {
        this.found = found;
    }

    public JsMultiGetItemResponse withFound(boolean found) {
        this.found = found;
        return this;
    }

    @JsonProperty("sourceAsMap")
    public Map<String, Object> getSourceAsMap() {
        return sourceAsMap;
    }

    public void setSourceAsMap(Map<String, Object> sourceAsMap) {
        this.sourceAsMap = sourceAsMap;
    }

    public JsMultiGetItemResponse withSourceAsMap(Map<String, Object> sourceAsMap) {
        this.sourceAsMap = sourceAsMap;
        return this;
    }

}
