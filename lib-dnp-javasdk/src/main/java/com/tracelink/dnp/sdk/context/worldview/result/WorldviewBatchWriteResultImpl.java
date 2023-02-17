package com.tracelink.dnp.sdk.context.worldview.result;

import com.tracelink.dnp.api.context.worldview.tldb.result.BatchWriteResult;
import com.tracelink.dnp.api.context.worldview.tldb.result.WriteResultEntry;
import com.tracelink.dnp.sdk.context.worldview.utils.WvUtils;
import com.tracelink.wv.client.result.WorldviewBatchWriteResult;
import org.apache.commons.collections4.ListUtils;
import org.graalvm.polyglot.HostAccess;

import java.util.List;
import java.util.stream.Collectors;

public class WorldviewBatchWriteResultImpl implements BatchWriteResult {
    private final List<WriteResultEntry> documents;
    private final List<String> deletedKeys;
    private final long dbTxId;

    /**
     * Constructor.
     * Create an instance of WriteResultEntryImpl from
     * com.tracelink.wv.client.result.WorldviewBatchWriteResult batchWriteResult.
     *
     * @param batchWriteResult a WorldviewBatchWriteResultImpl to be translated into BatchWriteResult
     */
    public WorldviewBatchWriteResultImpl(WorldviewBatchWriteResult batchWriteResult) {
        this.documents = batchWriteResult
                .getDocuments()
                .stream()
                .map(WorldviewWriteResultEntryImpl::new)
                .collect(Collectors.toList());
        this.deletedKeys = ListUtils.emptyIfNull(batchWriteResult.getDeletedKeys());
        this.dbTxId = batchWriteResult.getDbTxId();
    }

    /**
     * Constructor.
     * Create an instance of WriteResultEntryImpl from
     * com.tracelink.wv.client.result.WorldviewBatchWriteResult batchWriteResult.
     *
     * @param batchWriteResult a WorldviewBatchWriteResultImpl to be translated into BatchWriteResult
     * @param excludeScopeUpdates filter any updates that were done to invalidate query scopes
     */
    public WorldviewBatchWriteResultImpl(WorldviewBatchWriteResult batchWriteResult, boolean excludeScopeUpdates) {
        this.documents = batchWriteResult
                .getDocuments()
                .stream()
                .filter(wre -> excludeScopeUpdates ? (! wre.getMetadata().getSchemaId()
                        .equalsIgnoreCase(WvUtils.QUERY_SCOPE_SCHEMA_ID)) : true)
                .map(WorldviewWriteResultEntryImpl::new)
                .collect(Collectors.toList());
        this.deletedKeys = ListUtils.emptyIfNull(batchWriteResult.getDeletedKeys());
        this.dbTxId = batchWriteResult.getDbTxId();
    }

    @HostAccess.Export
    @Override
    public List<WriteResultEntry> getDocuments() {
        return documents;
    }

    @HostAccess.Export
    @Override
    public List<String> getDeletedPrimaryKeys() {
        return deletedKeys;
    }

    @HostAccess.Export
    @Override
    public long getDbTxId() {
        return dbTxId;
    }
}
