package com.tracelink.dnp.sdk.context.worldview.js.tldb;

import com.fasterxml.jackson.annotation.JsonProperty;
import com.google.common.collect.Lists;
import com.tracelink.dnp.api.context.worldview.tldb.query.Query;
import com.tracelink.dnp.polyglot.docs.annotations.JsClass;
import com.tracelink.dnp.polyglot.docs.annotations.JsProperty;
import org.apache.commons.lang3.StringUtils;

import java.util.List;

/**
 * TLDB Query
 */
@JsClass(displayName = "Query", description = "TLDB query request")
@SuppressWarnings("unused")
public class TLDBQuery {
    private int maximumResults = 100;
    private Query.KeyFormat keyFormat = Query.KeyFormat.PRIMARY_KEY;
    private String pagingInfo;
    private List<TLDBPredicate> predicates = Lists.newArrayList();

    @JsonProperty("maximumResults")
    public int getMaximumResults() {
        return this.maximumResults;
    }

    public void setMaximumResults(int maximumResults) {
        this.maximumResults = maximumResults;
    }

    @JsonProperty("keyFormat")
    public String getKeyFormat() {
        return this.keyFormat.name();
    }

    public void setKeyFormat(String keyFormat) {
        this.keyFormat = Query.KeyFormat.valueOf(keyFormat);
    }

    @JsonProperty("pagingInfo")
    public String getPagingInfo() {
        return this.pagingInfo;
    }

    public void setPagingInfo(String pagingInfo) {
        this.pagingInfo = StringUtils.defaultString(pagingInfo);
    }

    @JsonProperty("predicates")
    @JsProperty(type = TLDBPredicate.class,
            isArray = true,
            name = "predicates",
            description = "Query predicates")
    public List<TLDBPredicate> getPredicates() {
        return this.predicates;
    }

    public void setPredicates(List<TLDBPredicate> predicates) {
        this.predicates = predicates;
    }
}
