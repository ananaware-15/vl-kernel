package com.tracelink.dnp.sdk.context.worldview.js.tldb;

import com.tracelink.dnp.api.context.worldview.tldb.query.Predicate;
import com.tracelink.dnp.api.context.worldview.tldb.query.Query;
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
    @HostAccess.Export
    public int getMaximumResults() {
        return this.maximumResults;
    }

    /**
     * Sets the maximum results.
     * @param maximumResults - The value to set.
     */
    @HostAccess.Export
    public void setMaximumResults(int maximumResults) {
        this.maximumResults = maximumResults;
    }

    /**
     * Builds TLDBQuery with maximum results.
     * @param maximumResults - The value to set.
     * @return TLDBQuery
     */
    @HostAccess.Export
    public TLDBQuery withMaximumResults(int maximumResults) {
        this.setMaximumResults(maximumResults);
        return this;
    }

    /**
     * Gets the TLDB key format.
     * @return the TLDB key format.
     */
    @HostAccess.Export
    public String getKeyFormat() {
        return this.keyFormat.name();
    }

    /**
     * Sets the TLDB key format.
     * @param keyFormat the key format.
     */
    @HostAccess.Export
    public void setKeyFormat(String keyFormat) {
        this.keyFormat = Query.KeyFormat.valueOf(keyFormat);
    }

    /**
     * Builds TLDBQuery with keyFormat.
     * @param keyFormat - The key format.
     * @return TLDBQuery
     */
    @HostAccess.Export
    public TLDBQuery withKeyFormat(String keyFormat) {
        this.setKeyFormat(keyFormat);
        return this;
    }

    /**
     * Gets the paging information.
     * @return pagingInfo
     */
    @HostAccess.Export
    public String getPagingInfo() {
        return this.pagingInfo;
    }

    /**
     * Sets the paging information.
     * @param pagingInfo - The value to set.
     */
    @HostAccess.Export
    public void setPagingInfo(String pagingInfo) {
        this.pagingInfo = pagingInfo != null ? pagingInfo : "";
    }

    /**
     * Builds TLDBQuery with pagingInfo.
     * @param pagingInfo - The paging information value.
     * @return TLDBQuery
     */
    @HostAccess.Export
    public TLDBQuery withPagingInfo(String pagingInfo) {
        this.setPagingInfo(pagingInfo);
        return this;
    }

    /**
     * Gets the TLDB predicates.
     * @return collection of TLDBPredicate.
     */
    @HostAccess.Export
    public List<TLDBPredicate> getPredicates() {
        return this.predicates;
    }

    /**
     * Sets the TLDB predicates.
     * @param predicates - collection of TLDBPredicate.
     */
    @HostAccess.Export
    public void setPredicates(List<TLDBPredicate> predicates) {
        this.predicates = predicates;
    }

    /**
     * Builds TLDBQuery with predicates
     * @param predicates - collection of TLDBPredicate.
     * @return TLDBQuery
     */
    @HostAccess.Export
    public TLDBQuery withPredicates(List<TLDBPredicate> predicates) {
        this.setPredicates(predicates);
        return this;
    }

    /**
     * Adds TLDB predicate.
     * @param predicate - The predicate.
     */
    @HostAccess.Export
    public void addPredicate(TLDBPredicate predicate) {
        this.predicates.add(predicate);
    }

    /**
     * Builds TLDBQuery with predicate.
     * @param predicate - The predicate.
     * @return TLDBQuery
     */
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
