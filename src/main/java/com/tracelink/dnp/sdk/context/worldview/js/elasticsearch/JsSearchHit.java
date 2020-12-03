package com.tracelink.dnp.sdk.context.worldview.js.elasticsearch;

import com.fasterxml.jackson.annotation.JsonProperty;
import org.elasticsearch.search.SearchHit;

import java.util.HashMap;
import java.util.Map;

public class JsSearchHit {

    private Map<String, Object> sourceAsMap = new HashMap<>();
    private String sourceAsString;
    private String id;

    /**
     * Build a new JsSearchHit from an Elasticsearch response.
     *
     * @param searchHit - Elasticsearch response
     * @return new JsSearchHit
     */
    public static JsSearchHit fromElasticsearchResponse(SearchHit searchHit) {
        return new JsSearchHit()
                .withSourceAsMap(searchHit.getSourceAsMap())
                .withSourceAsString(searchHit.getSourceAsString())
                .withId(searchHit.getId());
    }

    @JsonProperty("sourceAsMap")
    public Map<String, Object> getSourceAsMap() {
        return sourceAsMap;
    }

    public void setSourceAsMap(Map<String, Object> sourceAsMap) {
        this.sourceAsMap = sourceAsMap;
    }

    public JsSearchHit withSourceAsMap(Map<String, Object> sourceAsMap) {
        this.sourceAsMap = sourceAsMap;
        return this;
    }

    @JsonProperty("sourceAsString")
    public String getSourceAsString() {
        return sourceAsString;
    }

    public void setSourceAsString(String sourceAsString) {
        this.sourceAsString = sourceAsString;
    }

    public JsSearchHit withSourceAsString(String sourceAsString) {
        this.sourceAsString = sourceAsString;
        return this;
    }

    @JsonProperty("id")
    public String getId() {
        return id;
    }

    public void setId(String id) {
        this.id = id;
    }

    public JsSearchHit withId(String id) {
        this.id = id;
        return this;
    }
}
