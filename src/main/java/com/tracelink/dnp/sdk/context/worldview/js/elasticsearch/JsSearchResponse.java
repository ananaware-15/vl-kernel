package com.tracelink.dnp.sdk.context.worldview.js.elasticsearch;

import com.fasterxml.jackson.annotation.JsonInclude;
import com.fasterxml.jackson.annotation.JsonProperty;
import com.tracelink.dnp.sdk.annotations.js.JsClass;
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
    
    @JsonProperty("status")
    public RestStatus getStatus() {
        return status;
    }

    public void setStatus(RestStatus status) {
        this.status = status;
    }

    public JsSearchResponse withStatus(RestStatus status) {
        this.status = status;
        return this;
    }

    @JsonProperty("jsSearchHits")
    public JsSearchHits getSearchHits() {
        return jsSearchHits;
    }

    public void setSearchHits(JsSearchHits jsSearchHits) {
        this.jsSearchHits = jsSearchHits;
    }

    public JsSearchResponse withSearchHits(SearchHits searchHits) {
        this.jsSearchHits = JsSearchHits.fromElasticsearchResponse(searchHits);
        return this;
    }

    @JsonProperty("jsAggregations")
    @JsonInclude(JsonInclude.Include.NON_DEFAULT)
    public JsAggregations getAggregations() {
        return jsAggregations;
    }

    public void setJsAggregations(JsAggregations jsAggregations) {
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
