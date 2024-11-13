package com.tracelink.dnp.sdk.context.worldview.js.elasticsearch;

import com.fasterxml.jackson.annotation.JsonProperty;
import com.tracelink.dnp.polyglot.docs.annotations.JsClass;
import com.tracelink.dnp.polyglot.docs.annotations.JsProperty;
import com.tracelink.dnp.sdk.context.worldview.utils.ElasticsearchUtils;
import com.tracelink.dnp.sdk.models.GenericTLObject;
import org.elasticsearch.action.get.MultiGetItemResponse;

import java.util.Map;

@JsClass(displayName = "ElasticsearchMultiGetItemResponse",
        description = "Elasticsearch multi-get item response")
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
                .withSourceAsMap((Map<String, Object>) ElasticsearchUtils
                        .stripOffNullFromMap(multiGetItemResponse.getResponse().getSourceAsMap()));
    }

    @JsProperty(type = String.class, name = "index", description = "Item index")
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

    @JsProperty(type = String.class, name = "type", description = "Item type")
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

    @JsProperty(type = String.class, name = "id", description = "Item ID")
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

    @JsProperty(type = Boolean.class, name = "found", description = "Item found or not")
    @JsonProperty("found")
    public boolean getFound() {
        return found;
    }

    public void setFound(boolean found) {
        this.found = found;
    }

    public JsMultiGetItemResponse withFound(boolean found) {
        this.found = found;
        return this;
    }

    @JsProperty(type = GenericTLObject.class, name = "sourceAsMap", description = "Item source as an Object")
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
