package com.tracelink.dnp.sdk.context.worldview.js.tldb;

import com.tracelink.dnp.api.context.worldview.tldb.query.Clause;
import com.tracelink.dnp.api.context.worldview.tldb.query.LogicalOperator;
import com.tracelink.dnp.api.context.worldview.tldb.query.Predicate;
import com.tracelink.dnp.sdk.annotations.js.JsFunction;
import com.tracelink.dnp.sdk.annotations.js.JsParameter;
import com.tracelink.dnp.sdk.annotations.js.JsReturnType;
import org.graalvm.polyglot.HostAccess;

import java.util.ArrayList;
import java.util.List;
import java.util.stream.Collectors;

/**
 * The TLDB Predicate
 */
public class TLDBPredicate implements Clause {
    private LogicalOperator logicalOperator;
    private List<Clause> clauses = new ArrayList();

    /**
     * Gets the logical operator.
     * @return LogicalOperator
     */
    @JsFunction(description = "Gets the logical operator.",
            parameters = {},
            returnType = @JsReturnType(
                    type = String.class,
                    description = "The logical operator."))
    @HostAccess.Export
    public String getLogicalOperator() {
        return this.logicalOperator.name();
    }

    /**
     * Sets the logical operator.
     * @param logicalOperator - The value to set.
     */
    @JsFunction(description = "Sets the logical operator.", parameters = {
            @JsParameter(
                    type = String.class,
                    name = "logicalOperator",
                    description = "The value to set."
            )
            }, returnType =
                @JsReturnType(
                    type = void.class
                )
            )
    @HostAccess.Export
    public void setLogicalOperator(String logicalOperator) {
        this.logicalOperator = LogicalOperator.valueOf(logicalOperator);
    }

    /**
     * Builds TLDBPredicate with the logical operator.
     * @param logicalOperator - The value to set.
     * @return TLDBPredicate
     */
    @JsFunction(description = "Builds TLDBPredicate with the logical operator.",
            parameters = {
                    @JsParameter(
                            type = String.class,
                            name = "logicalOperator",
                            description = "The value to set."
                    )
            },
            returnType = @JsReturnType(
                    type = TLDBPredicate.class,
                    description = "Returns this instance of TraceLink DB predicate."))
    @HostAccess.Export
    public TLDBPredicate withLogicalOperator(String logicalOperator) {
        this.setLogicalOperator(logicalOperator);
        return this;
    }

    /**
     * Gets the TLDB Clauses
     * @return collection of TLDBPredicate
     */
    @JsFunction(description = "Gets the TraceLink database clauses.",
            parameters = {},
            returnType = @JsReturnType(
                    type = List.class,
                    description = "The collection of TraceLink database clauses."))
    @HostAccess.Export
    public List<Clause> getClauses() {
        return this.clauses;
    }

    /**
     * Sets the TLDB clauses
     * @param clauses - The clauses to set.
     */
    @JsFunction(description = "Sets the clauses.", parameters = {
            @JsParameter(
                    type = List.class,
                    name = "clauses",
                    description = "The clauses to set."
            )
            }, returnType =
            @JsReturnType(
                type = void.class
            ))
    @HostAccess.Export
    public void setClauses(List<Clause> clauses) {
        this.clauses = clauses;
    }

    /**
     * Builds TLDBPredicate with TLDB clauses.
     * @param clauses - The clauses.
     * @return TLDBPredicate
     */
    @JsFunction(description = "Builds TLDBPredicate with the clauses.",
            parameters = {
                    @JsParameter(
                            type = List.class,
                            name = "clauses",
                            description = "The clauses to set."
                    )
            },
            returnType = @JsReturnType(
                    type = TLDBPredicate.class,
                    description = "Returns this instance of TraceLink DB predicate."))
    @HostAccess.Export
    public TLDBPredicate withClauses(List<Clause> clauses) {
        this.setClauses(clauses);
        return this;
    }

    /**
     * Adds the TLDB clause.
     * @param clause - The clause.
     */
    @JsFunction(description = "Adds the clause.", parameters = {
            @JsParameter(
                    type = Clause.class,
                    name = "clause",
                    description = "The clause to add."
            )
            }, returnType =
            @JsReturnType(type = void.class))
    @HostAccess.Export
    public void addClause(Clause clause) {
        this.clauses.add(clause);
    }

    /**
     * Builds TLDBPredicate with the TLDB clause.
     * @param clause - The clause.
     * @return TLDBPredicate
     */
    @JsFunction(description = "Builds TLDBPredicate with the clause.",
            parameters = {
                    @JsParameter(
                            type = Clause.class,
                            name = "clause",
                            description = "The clause to add."
                    )
            },
            returnType = @JsReturnType(
                    type = TLDBPredicate.class,
                    description = "Returns this instance of TraceLink DB predicate."))
    @HostAccess.Export
    public TLDBPredicate withClause(Clause clause) {
        this.addClause(clause);
        return this;
    }

    /**
     * Converts TLDBPredicate to internal.
     * @return Predicate
     */
    public Predicate toInternal() {
        List<Clause> tldbClauses = this.clauses.stream()
                .map(c -> {
                    if (c instanceof TLDBPredicate) {
                        return ((TLDBPredicate) c).toInternal();
                    }

                    if (c instanceof TLDBTerm) {
                        return ((TLDBTerm) c).toInternal();
                    }

                    throw new IllegalArgumentException("Invalid clause. Must be instance of TLDBPredicate or TLDBTerm");
                })
                .collect(Collectors.toList());

        return Predicate.builder()
                .setLogicalOperator(this.logicalOperator)
                .setClauses(tldbClauses)
                .build();
    }
}
