package com.tracelink.dnp.sdk.database.result;

import com.tracelink.dnp.api.database.result.Facet;
import com.tracelink.wv.client.result.FacetedResult;

import java.util.ArrayList;
import java.util.List;
import java.util.stream.Collectors;

@Deprecated
public class WorldviewFacetImpl implements Facet {

    private String indexName;

    private List<String> path;

    private long matchedDocsCount;

    private long childFacetsCount;

    private List<Facet.FacetedCounter> childFacets;

    public static class FacetedCounterImpl implements Facet.FacetedCounter {

        private final String facetedName;
        private final long matchedDocsCount;

        /**
         * Constructor for Worldview Facet counter
         * @param facetedName name of the facet
         * @param matchedDocsCount count of all matched documents
         */
        public FacetedCounterImpl(String facetedName, long matchedDocsCount) {
            this.facetedName = facetedName;
            this.matchedDocsCount = matchedDocsCount;
        }

        public String getFacetedName() {
            return facetedName;
        }

        public long getMatchedDocsCount() {
            return matchedDocsCount;
        }
    }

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

    @Override
    public String getIndexName() {
        return indexName;
    }

    @Override
    public List<String> getPath() {
        return path;
    }

    @Override
    public long getMatchedDocsCount() {
        return matchedDocsCount;
    }

    @Override
    public long getChildFacetsCount() {
        return childFacetsCount;
    }

    @Override
    public List<FacetedCounter> getChildFacets() {
        return childFacets;
    }
}
