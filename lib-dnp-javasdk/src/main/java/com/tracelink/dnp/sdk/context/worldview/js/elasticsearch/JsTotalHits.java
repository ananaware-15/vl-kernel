package com.tracelink.dnp.sdk.context.worldview.js.elasticsearch;

import com.fasterxml.jackson.annotation.JsonProperty;
import org.apache.lucene.search.TotalHits;

public class JsTotalHits {
    private long value;
    private TotalHits.Relation relation;

    /**
     * Build a new JsTotalHits from an Elasticsearch response.
     *
     * @param  totalHits - Elasticsearch response
     * @return new JsTotalHits
     */
    public static JsTotalHits fromElasticsearchResponse(TotalHits totalHits) {
        return new JsTotalHits()
                .withValue(totalHits.value)
                .withRelation(totalHits.relation);
    }

    @JsonProperty("value")
    public long getValue() {
        return value;
    }

    public void setValue(long value) {
        this.value = value;
    }

    public JsTotalHits withValue(long value) {
        this.value = value;
        return this;
    }

    @JsonProperty("relation")
    public TotalHits.Relation getRelation() {
        return relation;
    }

    public void setRelation(TotalHits.Relation relation) {
        this.relation = relation;
    }

    public JsTotalHits withRelation(TotalHits.Relation relation) {
        this.relation = relation;
        return this;
    }
}
