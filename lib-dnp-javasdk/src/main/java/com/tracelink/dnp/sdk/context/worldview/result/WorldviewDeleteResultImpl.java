package com.tracelink.dnp.sdk.context.worldview.result;

import com.fasterxml.jackson.annotation.JsonGetter;
import com.tracelink.dnp.api.context.worldview.tldb.result.DeleteResult;
import com.tracelink.dnp.polyglot.docs.annotations.JsClass;
import com.tracelink.dnp.polyglot.docs.annotations.JsProperty;
import org.apache.commons.collections4.ListUtils;
import org.graalvm.polyglot.HostAccess;

import java.util.List;
import java.util.Objects;

@JsClass(displayName = "WorldviewDeleteResult")
public class WorldviewDeleteResultImpl implements DeleteResult {

    private final List<String> keys;
    private final long dbTxId;

    /**
     * Constructor.
     * Create an instance of WriteResultEntryImpl from com.tracelink.wv.client.result.DeleteResult DeleteResult.
     *
     * @param deleteResult a DeleteResult to be translated into DeleteResultImpl
     */
    public WorldviewDeleteResultImpl(com.tracelink.wv.client.result.DeleteResult deleteResult) {
        // TODO lib-wv-client uses getIds.
        this.keys = ListUtils.emptyIfNull(deleteResult.getKeys());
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
        this.keys = ListUtils.emptyIfNull(batchWriteResult.getDeletedKeys());
        this.dbTxId = batchWriteResult.getDbTxId();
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

    @JsProperty(type = String.class,
            isArray = true,
            name = "keys",
            description = "Keys which have been deleted")
    @JsonGetter("keys")
    @HostAccess.Export
    @Override
    public List<String> keys() {
        return keys;
    }

    @Override
    public boolean equals(Object obj) {
        if (this == obj) {
            return true;
        }
        if (!(obj instanceof WorldviewDeleteResultImpl)) {
            return false;
        }
        WorldviewDeleteResultImpl that = (WorldviewDeleteResultImpl) obj;
        return dbTxId == that.dbTxId
                && Objects.equals(keys, that.keys);
    }

    @Override
    public int hashCode() {
        return Objects.hash(keys, dbTxId);
    }
}
