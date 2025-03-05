package com.tracelink.dnp.sdk.context.worldview.result;

import com.fasterxml.jackson.annotation.JsonGetter;
import com.tracelink.dnp.api.context.worldview.tldb.result.WriteResult;
import com.tracelink.dnp.api.context.worldview.tldb.result.WriteResultEntry;
import com.tracelink.dnp.polyglot.docs.annotations.JsClass;
import com.tracelink.dnp.polyglot.docs.annotations.JsProperty;
import com.tracelink.dnp.sdk.context.worldview.utils.WvUtils;
import org.graalvm.polyglot.HostAccess;

import java.util.List;
import java.util.Objects;
import java.util.stream.Collectors;

@JsClass(displayName = "TLDBWriteResult")
public class WorldviewWriteResultImpl implements WriteResult {
    private final List<WriteResultEntry> documents;
    private final long dbTxId;

    /**
     * Constructor.
     * Create an instance of WriteResultEntryImpl from com.tracelink.wv.client.result.WriteResult writeResult.
     *
     * @param writeResult a WriteResult to be translated into WriteResultImpl
     */
    public WorldviewWriteResultImpl(com.tracelink.wv.client.result.WriteResult writeResult) {
        this.documents = writeResult
                    .getDocuments()
                    .stream()
                    .map(WorldviewWriteResultEntryImpl::new)
                    .collect(Collectors.toList());
        this.dbTxId = writeResult.getDbTxId();
    }

    /**
     * Constructor.
     * Create an instance of WriteResultEntryImpl from
     * com.tracelink.wv.client.result.WorldviewBatchWriteResult batchWriteResult.
     *
     * @param batchWriteResult a batchWriteResult to be translated into WriteResultImpl
     */
    public WorldviewWriteResultImpl(com.tracelink.wv.client.result.WorldviewBatchWriteResult batchWriteResult) {
        this.documents = batchWriteResult
                .getDocuments()
                .stream()
                .map(WorldviewWriteResultEntryImpl::new)
                .collect(Collectors.toList());
        this.dbTxId = batchWriteResult.getDbTxId();
    }

    /**
     * Constructor.
     * Create an instance of WriteResultEntryImpl from
     * com.tracelink.wv.client.result.WorldviewBatchWriteResult batchWriteResult and allows the caller to
     * optionally ignores/exclude the WriteResultEntry's that created from updating QueryScope documents.
     *
     * @param batchWriteResult the batchWriteResult from which to populate this instance
     * @param excludeScopeUpdates true to exclude WriteResultEntry records from queryScope updates
     */
    public WorldviewWriteResultImpl(com.tracelink.wv.client.result.WorldviewBatchWriteResult batchWriteResult,
                                    boolean excludeScopeUpdates) {
        this.documents = batchWriteResult
                .getDocuments()
                .stream()
                .filter(wre -> excludeScopeUpdates
                        ? (! wre.getMetadata().getSchemaId().equalsIgnoreCase(WvUtils.QUERY_SCOPE_SCHEMA_ID))
                        : true)
                .map(WorldviewWriteResultEntryImpl::new)
                .collect(Collectors.toList());
        this.dbTxId = batchWriteResult.getDbTxId();
    }

    @JsProperty(type = WorldviewWriteResultEntryImpl.class,
            isArray = true,
            name = "documents",
            description = "Documents")
    @JsonGetter("documents")
    @HostAccess.Export
    @Override
    public List<WriteResultEntry> documents() {
        return documents;
    }

    @JsProperty(type = String.class,
            name = "dbTxId",
            description = "DB TX ID")
    @JsonGetter("dbTxId")
    @HostAccess.Export
    @Override
    public long getDbTxId() {
        return dbTxId;
    }

    @Override
    public boolean equals(Object obj) {
        if (this == obj) {
            return true;
        }
        if (!(obj instanceof WorldviewWriteResultImpl)) {
            return false;
        }
        WorldviewWriteResultImpl that = (WorldviewWriteResultImpl) obj;
        return dbTxId == that.dbTxId
                && documents.equals(that.documents);
    }

    @Override
    public int hashCode() {
        return Objects.hash(documents, dbTxId);
    }
}
