package com.tracelink.dnp.sdk.context.worldview.rx;

import com.tracelink.dnp.api.context.rx.DnpContextRx;
import com.tracelink.dnp.api.context.worldview.rx.TLDBClientRx;
import com.tracelink.dnp.api.context.worldview.tldb.context.ReadContext;
import com.tracelink.dnp.api.context.worldview.tldb.context.WriteContext;
import com.tracelink.dnp.api.context.worldview.tldb.query.Query;
import com.tracelink.dnp.api.context.worldview.tldb.request.WriteBatch;
import com.tracelink.dnp.api.context.worldview.tldb.result.BatchWriteResult;
import com.tracelink.dnp.api.context.worldview.tldb.result.DeleteResult;
import com.tracelink.dnp.api.context.worldview.tldb.result.ReadResult;
import com.tracelink.dnp.api.context.worldview.tldb.result.WriteResult;
import com.tracelink.dnp.api.exceptions.DnpException;
import com.tracelink.dnp.sdk.context.worldview.TLDBClientBase;
import io.reactivex.Single;

import java.util.List;

public class TLDBClientRxImpl extends TLDBClientBase implements TLDBClientRx {

    private final TLDBClientRx dbRx;
    private DnpContextRx dnpContext;

    public TLDBClientRxImpl(TLDBClientRx dbRx) {
        this.dbRx = dbRx;
    }

    public TLDBClientRxImpl setContext(DnpContextRx dnpContext) {
        this.dnpContext = dnpContext;
        return this;
    }

    @Override
    public Single<WriteResult> insertOne(String json, WriteContext writeContext) {
        return dbRx.insertOne(json, writeContext);
    }

    @Override
    public Single<ReadResult> getOne(String key, ReadContext readContext) {
        return dbRx.getOne(key, readContext);
    }

    @Override
    public Single<ReadResult> getOneAfterTransaction(String key, long dbTxId, ReadContext readContext) {
        return dbRx.getOneAfterTransaction(key, dbTxId, readContext);
    }

    @Override
    public Single<ReadResult> getOneLatest(String key, ReadContext readContext) {
        return dbRx.getOneLatest(key, readContext);
    }

    @Override
    public Single<WriteResult> saveOne(String json, WriteContext writeContext) {
        return dbRx.saveOne(json, writeContext);
    }

    @Override
    public Single<DeleteResult> deleteOne(String key, WriteContext writeContext) {
        return dbRx.deleteOne(key, writeContext);
    }

    @Override
    public Single<WriteResult> insertMany(List<String> jsons, WriteContext writeContext) {
        return dbRx.insertMany(jsons, writeContext);
    }

    @Override
    public Single<WriteResult> saveMany(List<String> jsons, WriteContext writeContext) {
        return dbRx.saveMany(jsons, writeContext);
    }

    @Override
    public Single<DeleteResult> deleteMany(List<String> keys, WriteContext writeContext) {
        return dbRx.deleteMany(keys, writeContext);
    }

    @Override
    public Single<BatchWriteResult> batchWrite(WriteBatch batch, WriteContext writeContext) {
        return dbRx.batchWrite(batch, writeContext);
    }

    @Override
    public Single<ReadResult> getMany(List<String> keys, ReadContext readContext) {
        return dbRx.getMany(keys, readContext);
    }

    @Override
    public Single<ReadResult> getManyAfterTransaction(List<String> keys, long dbTxId, ReadContext readContext) {
        return dbRx.getManyAfterTransaction(keys, dbTxId, readContext);
    }

    @Override
    public Single<ReadResult> getManyLatest(List<String> keys, ReadContext readContext) {
        return dbRx.getManyLatest(keys, readContext);
    }

    @Override
    public Single<ReadResult> scan(String lastScanKey, int pageSize, ReadContext readContext) {
        return dbRx.scan(lastScanKey, pageSize, readContext);
    }

    @Override
    public Single<ReadResult> scanAfterTransaction(String lastScanKey, int pageSize,
                                                   int dbTxId, ReadContext readContext) {
        return dbRx.scanAfterTransaction(lastScanKey, pageSize, dbTxId, readContext);
    }

    @Override
    public Single<ReadResult> scanLatest(String lastScanKey, int pageSize, ReadContext readContext) {
        return dbRx.scanLatest(lastScanKey, pageSize, readContext);
    }

    @Override
    public Single<ReadResult> query(Query query, ReadContext readContext) {
        return dbRx.query(query, readContext);
    }

    @Override
    public Single<ReadResult> queryAfterTransaction(Query query, long dbTxId, ReadContext readContext) {
        return dbRx.queryAfterTransaction(query, dbTxId, readContext);
    }

    @Override
    public Single<ReadResult> queryLatest(Query query, ReadContext readContext) {
        return dbRx.queryLatest(query, readContext);
    }

    @Override
    public WriteBatch createWriteBatch() throws DnpException {
        return dbRx.createWriteBatch();
    }
}
