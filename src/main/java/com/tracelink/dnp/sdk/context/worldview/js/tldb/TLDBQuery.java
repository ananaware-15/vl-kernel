package com.tracelink.dnp.sdk.context.worldview.js.tldb;

import com.tracelink.dnp.api.context.worldview.tldb.query.Predicate;
import com.tracelink.dnp.api.context.worldview.tldb.query.Query;
import com.tracelink.dnp.sdk.annotations.js.JsFunction;
import com.tracelink.dnp.sdk.annotations.js.JsParameter;
import com.tracelink.dnp.sdk.annotations.js.JsReturnType;
import org.graalvm.polyglot.HostAccess;

import java.util.ArrayList;
import java.util.List;
import java.util.stream.Collectors;

/**
 * TLDB Query
 */
public class TLDBQuery {
    private List<TLDBPredicate> predicates = new ArrayList();
    private int maximumResults = 100;
    private Query.KeyFormat keyFormat = Query.KeyFormat.PRIMARY_KEY;
    private String pagingInfo;

    /**
     * Gets the maximum results.
     * @return maximum results.
     */
    @JsFunction(description = "Gets the maximum results.",
            parameters = {},
            returnType = @JsReturnType(
                    type = int.class,
                    description = "The maximum results."))
    @HostAccess.Export
    public int getMaximumResults() {
        return this.maximumResults;
    }

    /**
     * Sets the maximum results.
     * @param maximumResults - The value to set.
     */
    @JsFunction(description = "Sets the maximum results.", parameters = {
            @JsParameter(
                    type = int.class,
                    name = "maximumResults",
                    description = "The maximum results."
            )
            }, returnType =
            @JsReturnType(type = void.class))
    @HostAccess.Export
    public void setMaximumResults(int maximumResults) {
        this.maximumResults = maximumResults;
    }

    /**
     * Builds TLDBQuery with maximum results.
     * @param maximumResults - The value to set.
     * @return TLDBQuery
     */
    @JsFunction(description = "Builds TraceLink database query with the maximum results.",
            parameters = {
                    @JsParameter(
                            type = int.class,
                            name = "maximumResults",
                            description = "The maximum results to set."
                    )
            },
            returnType = @JsReturnType(
                    type = TLDBQuery.class,
                    description = "Returns this instance of TraceLink DB query."))
    @HostAccess.Export
    public TLDBQuery withMaximumResults(int maximumResults) {
        this.setMaximumResults(maximumResults);
        return this;
    }

    /**
     * Gets the TLDB key format.
     * @return the TLDB key format.
     */
    @JsFunction(description = "Gets the key format.",
            parameters = {},
            returnType = @JsReturnType(
                    type = int.class,
                    description = "The key format."))
    @HostAccess.Export
    public String getKeyFormat() {
        return this.keyFormat.name();
    }

    /**
     * Sets the TLDB key format.
     * @param keyFormat the key format.
     */
    @JsFunction(description = "Sets the key format.", parameters = {
            @JsParameter(
                    type = String.class,
                    name = "keyFormat",
                    description = "The key format to set."
            )
            }, returnType =
                @JsReturnType(type = void.class))
    @HostAccess.Export
    public void setKeyFormat(String keyFormat) {
        this.keyFormat = Query.KeyFormat.valueOf(keyFormat);
    }

    /**
     * Builds TLDBQuery with keyFormat.
     * @param keyFormat - The key format.
     * @return TLDBQuery
     */
    @JsFunction(description = "Builds TraceLink database query with the key format.",
            parameters = {
                    @JsParameter(
                            type = String.class,
                            name = "keyFormat",
                            description = "The key format to set."
                    )
            },
            returnType = @JsReturnType(
                    type = TLDBQuery.class,
                    description = "Returns this instance of TraceLink DB query."))
    @HostAccess.Export
    public TLDBQuery withKeyFormat(String keyFormat) {
        this.setKeyFormat(keyFormat);
        return this;
    }

    /**
     * Gets the paging information.
     * @return pagingInfo
     */
    @JsFunction(description = "Gets the paging information.",
            parameters = {},
            returnType = @JsReturnType(
                    type = String.class,
                    description = "The paging information."))
    @HostAccess.Export
    public String getPagingInfo() {
        return this.pagingInfo;
    }

    /**
     * Sets the paging information.
     * @param pagingInfo - The value to set.
     */
    @JsFunction(description = "Sets the paging information.", parameters = {
            @JsParameter(
                    type = String.class,
                    name = "pagingInfo",
                    description = "The paging information to set."
            )
            }, returnType =
            @JsReturnType(type = void.class))
    @HostAccess.Export
    public void setPagingInfo(String pagingInfo) {
        this.pagingInfo = pagingInfo != null ? pagingInfo : "";
    }

    /**
     * Builds TLDBQuery with pagingInfo.
     * @param pagingInfo - The paging information value.
     * @return TLDBQuery
     */
    @JsFunction(description = "Builds TraceLink database query with the paging information.",
            parameters = {
                    @JsParameter(
                            type = String.class,
                            name = "pagingInfo",
                            description = "The paging information to set."
                    )
            },
            returnType = @JsReturnType(
                    type = TLDBQuery.class,
                    description = "Returns this instance of TraceLink DB query."))
    @HostAccess.Export
    public TLDBQuery withPagingInfo(String pagingInfo) {
        this.setPagingInfo(pagingInfo);
        return this;
    }

    /**
     * Gets the TLDB predicates.
     * @return collection of TLDBPredicate.
     */
    @JsFunction(description = "Gets the TraceLink database predicates.",
            parameters = {},
            returnType = @JsReturnType(
                    type = List.class,
                    description = "The predicates."))
    @HostAccess.Export
    public List<TLDBPredicate> getPredicates() {
        return this.predicates;
    }

    /**
     * Sets the TLDB predicates.
     * @param predicates - collection of TLDBPredicate.
     */
    @JsFunction(description = "Sets the predicates.", parameters = {
            @JsParameter(
                    type = List.class,
                    name = "predicates",
                    description = "The predicates to set."
            )
            }, returnType =
                @JsReturnType(type = void.class))
    @HostAccess.Export
    public void setPredicates(List<TLDBPredicate> predicates) {
        this.predicates = predicates;
    }

    /**
     * Builds TLDBQuery with predicates
     * @param predicates - collection of TLDBPredicate.
     * @return TLDBQuery
     */
    @JsFunction(description = "Builds TraceLink database query with the predicates.",
            parameters = {
                    @JsParameter(
                            type = List.class,
                            name = "predicates",
                            description = "The predicates to set."
                    )
            },
            returnType = @JsReturnType(
                    type = TLDBQuery.class,
                    description = "Returns this instance of TraceLink DB query."))
    @HostAccess.Export
    public TLDBQuery withPredicates(List<TLDBPredicate> predicates) {
        this.setPredicates(predicates);
        return this;
    }

    /**
     * Adds TLDB predicate.
     * @param predicate - The predicate.
     */
    @JsFunction(description = "Adds the predicate to the predicates.", parameters = {
            @JsParameter(
                    type = TLDBPredicate.class,
                    name = "predicate",
                    description = "The predicate to add."
            )
            }, returnType =
            @JsReturnType(type = void.class))
    @HostAccess.Export
    public void addPredicate(TLDBPredicate predicate) {
        this.predicates.add(predicate);
    }

    /**
     * Builds TLDBQuery with predicate.
     * @param predicate - The predicate.
     * @return TLDBQuery
     */
    @JsFunction(description = "Builds TraceLink database query with the predicate.",
            parameters = {
                    @JsParameter(
                            type = TLDBPredicate.class,
                            name = "predicate",
                            description = "The predicate to add."
                    )
            },
            returnType = @JsReturnType(
                    type = TLDBQuery.class,
                    description = "Returns this instance of TraceLink DB query."))
    @HostAccess.Export
    public TLDBQuery withPredicate(TLDBPredicate predicate) {
        this.addPredicate(predicate);
        return this;
    }

    /**
     * Converts external TLDB Query to internal.
     * @return Query
     */
    public Query toInternal() {
        List<Predicate> tldbPredicates = this.predicates.stream()
                .map(p -> p.toInternal())
                .collect(Collectors.toList());

        return Query.builder()
                .setKeyFormat(this.keyFormat)
                .setMaximumResults(this.maximumResults)
                .setPagingInfo(this.pagingInfo)
                .setPredicates(tldbPredicates)
                .build();
    }
}
