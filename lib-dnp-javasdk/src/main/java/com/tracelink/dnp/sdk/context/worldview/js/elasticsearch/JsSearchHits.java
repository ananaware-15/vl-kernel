package com.tracelink.dnp.sdk.context.worldview.js.elasticsearch;

import com.fasterxml.jackson.annotation.JsonProperty;
import com.tracelink.dnp.polyglot.docs.annotations.JsClass;
import com.tracelink.dnp.polyglot.docs.annotations.JsProperty;
import org.apache.lucene.search.TotalHits;
import org.elasticsearch.search.SearchHit;
import org.elasticsearch.search.SearchHits;

import java.util.Arrays;

@JsClass(displayName = "SearchHits")
public class JsSearchHits {

    private JsSearchHit[] jsHits;
    private JsTotalHits jsTotalHits;

    /**
     * Build a new JsSearchHits from an Elasticsearch response.
     *
     * @param searchHits - Elasticsearch response
     * @return new JsSearchHits
     */
    public static JsSearchHits fromElasticsearchResponse(SearchHits searchHits) {
        return new JsSearchHits()
                .withHits(searchHits.getHits())
                .withTotalHits(searchHits.getTotalHits());
    }

    @JsProperty(type = JsTotalHits.class, name = "jsTotalHits", description = "Total hits")
    @JsonProperty("jsTotalHits")
    public JsTotalHits getTotalHits() {
        return jsTotalHits;
    }

    @JsonProperty("jsTotalHits")
    public void setTotalHits(JsTotalHits jsTotalHits) {
        this.jsTotalHits = jsTotalHits;
    }

    public JsSearchHits withTotalHits(TotalHits totalHits) {
        this.jsTotalHits = JsTotalHits.fromElasticsearchResponse(totalHits);
        return this;
    }

    @JsProperty(type = JsSearchHit.class, name = "hits", description = "Hits")
    @JsonProperty("hits")
    public JsSearchHit[] getHits() {
        return jsHits;
    }

    public void setHits(JsSearchHit[] jsHits) {
        this.jsHits = jsHits;
    }

    /**
     * Return JsSearchHits with array of SearchHit
     *
     * @param hits SearchHit[]
     * @return JsSearchHits
     */
    public JsSearchHits withHits(SearchHit[] hits) {
        this.jsHits = Arrays.stream(hits)
                .map(JsSearchHit::fromElasticsearchResponse)
                .toArray(JsSearchHit[]::new);
        return this;
    }
}
