package com.tracelink.dnp.sdk.context.worldview.js.elasticsearch;

import com.fasterxml.jackson.annotation.JsonInclude;
import com.fasterxml.jackson.annotation.JsonProperty;
import com.tracelink.dnp.polyglot.docs.annotations.JsClass;
import com.tracelink.dnp.polyglot.docs.annotations.JsProperty;
import org.elasticsearch.action.search.SearchResponse;
import org.elasticsearch.rest.RestStatus;
import org.elasticsearch.search.SearchHits;
import org.elasticsearch.search.aggregations.Aggregations;

@JsClass(displayName = "ElasticsearchSearchResponse",
        description = "Response from Elasticsearch search action")
public class JsSearchResponse {

    private Long tookInMillis;
    private RestStatus status;
    private JsSearchHits jsSearchHits;
    private JsAggregations jsAggregations;

    /**
     * Build a new JsSearchResponse from an Elasticsearch response.
     *
     * @param searchResponse - Elasticsearch response
     * @return new JsSearchResponse
     */
    public static JsSearchResponse fromElasticsearchResponse(SearchResponse searchResponse) {
        return new JsSearchResponse()
                .withTookInMillis(searchResponse.getTook().getMillis())
                .withStatus(searchResponse.status())
                .withSearchHits(searchResponse.getHits())
                .withAggregations(searchResponse.getAggregations());

    }

    @JsProperty(type = Long.class, name = "tookInMillis", description = "Time taken in milliseconds")
    @JsonProperty("tookInMillis")
    public Long getTookInMillis() {
        return tookInMillis;
    }

    public void setTookInMillis(Long tookInMillis) {
        this.tookInMillis = tookInMillis;
    }

    public JsSearchResponse withTookInMillis(Long tookInMillis) {
        this.tookInMillis = tookInMillis;
        return this;
    }

    @JsProperty(type = String.class, name = "status", description = "Status")
    @JsonProperty("status")
    public String getStatus() {
        return status.name();
    }

    public void setStatus(RestStatus status) {
        this.status = status;
    }

    public JsSearchResponse withStatus(RestStatus status) {
        this.status = status;
        return this;
    }

    @JsProperty(type = JsSearchHits.class, name = "jsSearchHits", description = "Search hits")
    @JsonProperty("jsSearchHits")
    public JsSearchHits getSearchHits() {
        return jsSearchHits;
    }

    @JsonProperty("jsSearchHits")
    public void setSearchHits(JsSearchHits jsSearchHits) {
        this.jsSearchHits = jsSearchHits;
    }

    public JsSearchResponse withSearchHits(SearchHits searchHits) {
        this.jsSearchHits = JsSearchHits.fromElasticsearchResponse(searchHits);
        return this;
    }

    @JsProperty(type = JsAggregations.class, name = "jsAggregations", description = "Aggregations")
    @JsonProperty("jsAggregations")
    @JsonInclude(JsonInclude.Include.NON_DEFAULT)
    public JsAggregations getAggregations() {
        return jsAggregations;
    }

    @JsonProperty("jsAggregations")
    public void setAggregations(JsAggregations jsAggregations) {
        this.jsAggregations = jsAggregations;
    }

    /**
     * Return JsSearchResponse with Aggregations
     *
     * @param aggregations  Elasticsearch aggregations response
     * @return JsSearchResponse
     */
    public JsSearchResponse withAggregations(Aggregations aggregations) {
        if (aggregations != null) {
            this.jsAggregations = JsAggregations.fromElasticsearchResponse(aggregations);
        }
        return this;
    }
}
