package com.tracelink.dnp.sdk.context.worldview.result;

import com.fasterxml.jackson.databind.annotation.JsonDeserialize;
import com.tracelink.dnp.api.context.worldview.tldb.result.Facet;
import com.tracelink.dnp.sdk.annotations.js.JsClass;
import com.tracelink.wv.client.result.FacetedResult;
import org.graalvm.polyglot.HostAccess;

import java.util.ArrayList;
import java.util.List;
import java.util.stream.Collectors;

@JsClass(displayName = "Facet")
public class WorldviewFacetImpl implements Facet {

    private String indexName;

    private List<String> path;

    private long matchedDocsCount;

    private long childFacetsCount;

    @JsonDeserialize(contentAs = FacetedCounterImpl.class)
    private List<FacetedCounter> childFacets;

    @JsClass(displayName = "FacetedCounter")
    public static class FacetedCounterImpl implements FacetedCounter {

        private String facetedName;
        private long matchedDocsCount;

        /**
         * Constructor for Worldview Facet counter
         * @param facetedName name of the facet
         * @param matchedDocsCount count of all matched documents
         */
        public FacetedCounterImpl(String facetedName, long matchedDocsCount) {
            this.facetedName = facetedName;
            this.matchedDocsCount = matchedDocsCount;
        }

        public FacetedCounterImpl() {}

        @HostAccess.Export
        public String getFacetedName() {
            return facetedName;
        }

        @HostAccess.Export
        public long getMatchedDocsCount() {
            return matchedDocsCount;
        }
    }

    public WorldviewFacetImpl() {}

    /**
     * Constructor for Worldview Facet
     * @param worldviewFacetedResult faceted result from worldview client
     */
    public WorldviewFacetImpl(FacetedResult worldviewFacetedResult) {
        this.indexName = worldviewFacetedResult.getIndexName();
        this.path = worldviewFacetedResult.getPath();
        this.matchedDocsCount = worldviewFacetedResult.getMatchedDocsCount();

        if (worldviewFacetedResult.getChildFacets() != null) {
            this.childFacets = worldviewFacetedResult.getChildFacets().stream()
                    .map(facet -> new FacetedCounterImpl(facet.getFacetedName(), facet.getMatchedDocsCount()))
                    .collect(Collectors.toList());
        } else {
            this.childFacets = new ArrayList<>();
        }
        this.childFacetsCount = worldviewFacetedResult.getChildFacetsCount();
    }

    @HostAccess.Export
    @Override
    public String getIndexName() {
        return indexName;
    }

    @HostAccess.Export
    @Override
    public List<String> getPath() {
        return path;
    }

    @HostAccess.Export
    @Override
    public long getMatchedDocsCount() {
        return matchedDocsCount;
    }

    @HostAccess.Export
    @Override
    public long getChildFacetsCount() {
        return childFacetsCount;
    }

    @HostAccess.Export
    @Override
    public List<FacetedCounter> getChildFacets() {
        return childFacets;
    }
}
