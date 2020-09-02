package com.tracelink.dnp.sdk.context.worldview.result;



import com.fasterxml.jackson.annotation.JsonGetter;
import com.tracelink.dnp.api.context.worldview.tldb.result.WriteResult;
import com.tracelink.dnp.api.context.worldview.tldb.result.WriteResultEntry;
import org.graalvm.polyglot.HostAccess;

import java.util.List;
import java.util.stream.Collectors;

public class WorldviewWriteResultImpl implements WriteResult {

    private List<WriteResultEntry> documents;
    private long dbTxId;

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

    @JsonGetter("documents")
    @HostAccess.Export
    @Override
    public List<WriteResultEntry> documents() {
        return documents;
    }

    @HostAccess.Export
    @Override
    public long getDbTxId() {
        return dbTxId;
    }
}
