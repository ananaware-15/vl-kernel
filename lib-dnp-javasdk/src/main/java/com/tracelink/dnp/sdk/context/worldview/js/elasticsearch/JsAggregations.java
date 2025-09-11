package com.tracelink.dnp.sdk.context.worldview.js.elasticsearch;

import com.fasterxml.jackson.annotation.JsonProperty;
import com.tracelink.dnp.polyglot.docs.annotations.JsClass;
import com.tracelink.dnp.polyglot.docs.annotations.JsProperty;
import com.tracelink.dnp.sdk.models.GenericTLObject;
import org.elasticsearch.search.aggregations.Aggregation;
import org.elasticsearch.search.aggregations.Aggregations;

import java.util.Map;

@JsClass(displayName = "Aggregations")
public class JsAggregations {

    private Map<String, Aggregation> aggregationMap;

    /**
     * Build a new JsAggregations from an Elasticsearch response.
     *
     * @param aggregations - Elasticsearch response
     * @return new JsAggregations
     */
    public static JsAggregations fromElasticsearchResponse(Aggregations aggregations) {
        return new JsAggregations()
                .withAsMap(aggregations.getAsMap());
    }

    @JsProperty(type = GenericTLObject.class, name = "asMap", description = "Aggregations as an Object")
    @JsonProperty("asMap")
    public Map<String, Aggregation> getAsMap() {
        return aggregationMap;
    }

    public void setAsMap(Map<String, Aggregation> aggregationMap) {
        this.aggregationMap = aggregationMap;
    }

    public JsAggregations withAsMap(Map<String, Aggregation> aggregationMap) {
        this.aggregationMap = aggregationMap;
        return this;
    }
}
