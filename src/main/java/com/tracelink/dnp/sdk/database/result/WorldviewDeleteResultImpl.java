package com.tracelink.dnp.sdk.database.result;

import com.tracelink.dnp.api.database.result.DeleteResult;

import java.util.List;

@Deprecated
public class WorldviewDeleteResultImpl implements DeleteResult {

    private List<String> ids;
    private long dbTxId;

    /**
     * Constructor.
     * Create an instance of WriteResultEntryImpl from com.tracelink.wv.client.result.DeleteResult DeleteResult.
     *
     * @param deleteResult a DeleteResult to be translated into DeleteResultImpl
     */
    public WorldviewDeleteResultImpl(com.tracelink.wv.client.result.DeleteResult deleteResult) {
        this.ids = deleteResult.getIds();
        this.dbTxId = deleteResult.getDbTxId();
    }

    /**
     * Constructor.
     * Create an instance of WriteResultEntryImpl from
     * com.tracelink.wv.client.result.WorldviewBatchWriteResult batchWriteResult
     *
     * @param batchWriteResult a batchWriteResult to be translated into DeleteResultImpl
     */
    public WorldviewDeleteResultImpl(com.tracelink.wv.client.result.WorldviewBatchWriteResult batchWriteResult) {
        this.ids = batchWriteResult.getDeletedKeys();
        this.dbTxId = batchWriteResult.getDbTxId();
    }

    @Override
    public List<String> ids() {
        return ids;
    }

    @Override
    public long getDbTxId() {
        return dbTxId;
    }
}
