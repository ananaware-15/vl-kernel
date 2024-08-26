package com.tracelink.dnp.sdk.context.worldview.js.tldb;

import com.fasterxml.jackson.annotation.JsonProperty;
import com.google.common.collect.Lists;
import com.tracelink.dnp.api.context.worldview.tldb.query.Clause;
import com.tracelink.dnp.api.context.worldview.tldb.query.LogicalOperator;
import com.tracelink.dnp.polyglot.docs.annotations.JsClass;
import com.tracelink.dnp.polyglot.docs.annotations.JsProperty;

import java.util.List;

/**
 * The TLDB Predicate
 */
@JsClass(displayName = "Predicate", description = "TLDB query predicate")
@SuppressWarnings("unused")
public class TLDBPredicate {
    private static final String TYPE = "PREDICATE";
    private LogicalOperator logicalOperator;
    private List<Clause> clauses = Lists.newArrayList();

    @JsonProperty("type")
    @JsProperty(type = String.class,
            name = "type",
            description = "Must be \"PREDICATE\"")
    public String getType() {
        return TYPE;
    }

    @JsonProperty("logicalOperator")
    public String getLogicalOperator() {
        return this.logicalOperator.name();
    }

    public void setLogicalOperator(String logicalOperator) {
        this.logicalOperator = LogicalOperator.valueOf(logicalOperator);
    }

    @JsonProperty("clauses")
    @JsProperty(type = TLDBTerm.class,
            isArray = true,
            name = "clauses",
            description = "List of clauses for the predicate, can be a mix of TERMs and/or PREDICATES")
    public List<Clause> getClauses() {
        return this.clauses;
    }

    public void setClauses(List<Clause> clauses) {
        this.clauses = clauses;
    }
}
