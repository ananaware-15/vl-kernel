package com.tracelink.dnp.sdk.context.worldview.result;



import com.tracelink.dnp.api.context.worldview.tldb.result.DeleteResult;

import java.util.List;

public class WorldviewDeleteResultImpl implements DeleteResult {

    private List<String> keys;
    private long dbTxId;

    /**
     * Constructor.
     * Create an instance of WriteResultEntryImpl from com.tracelink.wv.client.result.DeleteResult DeleteResult.
     *
     * @param deleteResult a DeleteResult to be translated into DeleteResultImpl
     */
    public WorldviewDeleteResultImpl(com.tracelink.wv.client.result.DeleteResult deleteResult) {
        // TODO lib-wv-client uses getIds.
        this.keys = deleteResult.getKeys();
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
        this.keys = batchWriteResult.getDeletedKeys();
        this.dbTxId = batchWriteResult.getDbTxId();
    }

    @Override
    public long getDbTxId() {
        return dbTxId;
    }

    @Override
    public List<String> keys() {
        return keys;
    }
}
