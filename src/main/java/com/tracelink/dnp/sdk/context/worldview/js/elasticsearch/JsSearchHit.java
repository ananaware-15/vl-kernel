package com.tracelink.dnp.sdk.context.worldview.js.elasticsearch;

import com.fasterxml.jackson.annotation.JsonInclude;
import com.fasterxml.jackson.annotation.JsonProperty;
import org.elasticsearch.search.SearchHit;

import java.util.HashMap;
import java.util.Map;

public class JsSearchHit {

    private Map<String, Object> sourceAsMap = new HashMap<>();
    private String sourceAsString;
    private String id;
    private Object[] sortValues;
    private float score;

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
                .withId(searchHit.getId())
                .withSortValues(searchHit.getSortValues())
                .withScore(searchHit.getScore());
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

    @JsonProperty("sortValues")
    @JsonInclude(JsonInclude.Include.NON_DEFAULT)
    public Object[] getSortValues() {
        return sortValues;
    }

    public void setSortValues(Object[] sortValues) {
        this.sortValues = sortValues;
    }

    public JsSearchHit withSortValues(Object[] sortValues) {
        this.sortValues = sortValues;
        return this;
    }

    @JsonProperty("score")
    public float getScore() {
        return score;
    }

    public void setScore(float score) {
        this.score = score;
    }

    public JsSearchHit withScore(float score) {
        this.score = score;
        return this;
    }
}
