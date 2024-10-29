package com.tracelink.dnp.sdk.context.worldview.result;

import com.fasterxml.jackson.annotation.JsonGetter;
import com.fasterxml.jackson.databind.annotation.JsonDeserialize;
import com.tracelink.dnp.api.context.worldview.tldb.result.Facet;
import com.tracelink.dnp.api.context.worldview.tldb.result.ReadResult;
import com.tracelink.dnp.api.context.worldview.tldb.result.ReadResultEntry;
import com.tracelink.dnp.polyglot.docs.annotations.JsClass;
import com.tracelink.dnp.polyglot.docs.annotations.JsProperty;
import org.graalvm.polyglot.HostAccess;

import java.util.ArrayList;
import java.util.List;
import java.util.stream.Collectors;

@JsClass(displayName = "TLDBReadResult")
public class WorldviewReadResultImpl implements ReadResult {
    @JsonDeserialize(contentAs = WorldviewReadResultEntryImpl.class)
    private List<ReadResultEntry> documents;
    @JsonDeserialize(contentAs = WorldviewFacetImpl.class)
    private final List<Facet> facets;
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

    /**
     * Constructs a new WorldviewReadResultImpl instance from a given ReadResult.
     *
     * @param readResult The ReadResult to be translated into a WorldviewReadResultImpl.
     *                   This parameter cannot be null.
     */
    public WorldviewReadResultImpl(com.tracelink.dnp.api.context.worldview.tldb.result.ReadResult readResult) {
        this.documents = readResult.documents() != null
                ? readResult.documents().stream()
                .map(WorldviewReadResultEntryImpl::new)
                .collect(Collectors.toList())
                : new ArrayList<>();
        this.facets = readResult.facets() != null
                ? readResult.facets().stream()
                .map(WorldviewFacetImpl::new)
                .collect(Collectors.toList())
                : new ArrayList<>();
        this.pagingInfo = readResult.pagingInfo();
        this.dbTxId = readResult.getDbTxId();
    }

    public WorldviewReadResultImpl setDocuments(List<ReadResultEntry> documents) {
        this.documents = documents;
        return this;
    }

    public WorldviewReadResultImpl setPagingInfo(String pagingInfo) {
        this.pagingInfo = pagingInfo;
        return this;
    }

    public WorldviewReadResultImpl setDbTxId(long dbTxId) {
        this.dbTxId = dbTxId;
        return this;
    }

    @JsProperty(type = WorldviewReadResultEntryImpl.class,
            isArray = true,
            name = "documents",
            description = "Documents")
    @JsonGetter("documents")
    @HostAccess.Export
    @Override
    public List<ReadResultEntry> documents() {
        return documents;
    }

    @JsProperty(type = WorldviewFacetImpl.class,
            isArray = true,
            name = "facets",
            description = "Facets")
    @JsonGetter("facets")
    @HostAccess.Export
    @Override
    public List<Facet> facets() {
        return facets;
    }

    @JsProperty(type = String.class,
            name = "pagingInfo",
            description = "Paging info")
    @JsonGetter("pagingInfo")
    @HostAccess.Export
    @Override
    public String pagingInfo() {
        return pagingInfo;
    }

    @JsProperty(type = Long.class,
            name = "dbTxId",
            description = "DB TX ID")
    @JsonGetter("dbTxId")
    @HostAccess.Export
    @Override
    public long getDbTxId() {
        return dbTxId;
    }
}
