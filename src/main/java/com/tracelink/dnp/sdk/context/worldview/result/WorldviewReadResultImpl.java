package com.tracelink.dnp.sdk.context.worldview.result;



import com.fasterxml.jackson.annotation.JsonGetter;
import com.fasterxml.jackson.databind.annotation.JsonDeserialize;
import com.tracelink.dnp.api.context.worldview.tldb.result.Facet;
import com.tracelink.dnp.api.context.worldview.tldb.result.ReadResult;
import com.tracelink.dnp.api.context.worldview.tldb.result.ReadResultEntry;
import org.graalvm.polyglot.HostAccess;

import java.util.ArrayList;
import java.util.List;
import java.util.stream.Collectors;

public class WorldviewReadResultImpl implements ReadResult {
    @JsonDeserialize(contentAs = WorldviewReadResultEntryImpl.class)
    private List<ReadResultEntry> documents;
    @JsonDeserialize(contentAs = WorldviewFacetImpl.class)
    private List<Facet> facets;
    private String pagingInfo;
    private long dbTxId;

    public WorldviewReadResultImpl() {
        documents = new ArrayList<>();
        facets = new ArrayList<>();
    }

    /**
     * Constructor.
     * Create a ReadResultImpl instance from com.tracelink.wv.client.result.ReadResult.
     *
     * @param readResult a ReadResult to be translated into ReadResultImpl
     */
    public WorldviewReadResultImpl(com.tracelink.wv.client.result.ReadResult readResult) {
        this.documents = readResult.getDocuments() != null
                ? readResult.getDocuments().stream()
                        .map(WorldviewReadResultEntryImpl::new)
                        .collect(Collectors.toList())
                : new ArrayList<>();
        this.facets = readResult.getFacets() != null
                ? readResult.getFacets().stream()
                        .map(WorldviewFacetImpl::new)
                        .collect(Collectors.toList())
                : new ArrayList<>();
        this.pagingInfo = readResult.getPagingInfo();
        this.dbTxId = readResult.getDbTxId();
    }

    public WorldviewReadResultImpl setDocuments(List<ReadResultEntry> documents) {
        this.documents = documents;
        return this;
    }

    @JsonGetter("documents")
    @HostAccess.Export
    @Override
    public List<ReadResultEntry> documents() {
        return documents;
    }

    @JsonGetter("facets")
    @HostAccess.Export
    @Override
    public List<Facet> facets() {
        return facets;
    }

    @JsonGetter("pagingInfo")
    @HostAccess.Export
    @Override
    public String pagingInfo() {
        return pagingInfo;
    }

    @HostAccess.Export
    @Override
    public long getDbTxId() {
        return dbTxId;
    }
}
