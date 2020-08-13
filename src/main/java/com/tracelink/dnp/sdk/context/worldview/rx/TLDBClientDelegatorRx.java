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
import com.tracelink.dnp.sdk.context.worldview.TLDBClientDelegatorBase;
import io.reactivex.Single;

import java.util.List;

public class TLDBClientDelegatorRx extends TLDBClientDelegatorBase implements TLDBClientRx {

    private final TLDBClientRx dbRx;
    private DnpContextRx context;

    public TLDBClientDelegatorRx(TLDBClientRx dbRx) {
        this.dbRx = dbRx;
    }

    public TLDBClientDelegatorRx setContext(DnpContextRx context) {
        this.context = context;
        return this;
    }

    @Override
    public Single<WriteResult> insertOne(String json, WriteContext context) {
        return dbRx.insertOne(json, context);
    }

    @Override
    public Single<ReadResult> getOne(String key, ReadContext context) {
        return dbRx.getOne(key, context);
    }

    @Override
    public Single<ReadResult> getOneAfterTransaction(String key, long dbTxId, ReadContext readContext) {
        return dbRx.getOneAfterTransaction(key, dbTxId, readContext);
    }

    @Override
    public Single<ReadResult> getOneLatest(String key, ReadContext context) {
        return dbRx.getOneLatest(key, context);
    }

    @Override
    public Single<WriteResult> saveOne(String json, WriteContext context) {
        return dbRx.saveOne(json, context);
    }

    @Override
    public Single<DeleteResult> deleteOne(String key, WriteContext context) {
        return dbRx.deleteOne(key, context);
    }

    @Override
    public Single<WriteResult> insertMany(List<String> jsons, WriteContext context) {
        return dbRx.insertMany(jsons, context);
    }

    @Override
    public Single<WriteResult> saveMany(List<String> jsons, WriteContext context) {
        return dbRx.saveMany(jsons, context);
    }

    @Override
    public Single<DeleteResult> deleteMany(List<String> keys, WriteContext context) {
        return dbRx.deleteMany(keys, context);
    }

    @Override
    public Single<BatchWriteResult> batchWrite(WriteBatch batch, WriteContext context) {
        return dbRx.batchWrite(batch, context);
    }

    @Override
    public Single<ReadResult> getMany(List<String> keys, ReadContext context) {
        return dbRx.getMany(keys, context);
    }

    @Override
    public Single<ReadResult> getManyAfterTransaction(List<String> keys, long dbTxId, ReadContext readContext) {
        return dbRx.getManyAfterTransaction(keys, dbTxId, readContext);
    }

    @Override
    public Single<ReadResult> getManyLatest(List<String> keys, ReadContext context) {
        return dbRx.getManyLatest(keys, context);
    }

    @Override
    public Single<ReadResult> scan(String lastScanKey, int pageSize, ReadContext context) {
        return dbRx.scan(lastScanKey, pageSize, context);
    }

    @Override
    public Single<ReadResult> scanAfterTransaction(String lastScanKey, int pageSize,
                                                   int dbTxId, ReadContext readContext) {
        return dbRx.scanAfterTransaction(lastScanKey, pageSize, dbTxId, readContext);
    }

    @Override
    public Single<ReadResult> scanLatest(String lastScanKey, int pageSize, ReadContext context) {
        return dbRx.scanLatest(lastScanKey, pageSize, context);
    }

    @Override
    public Single<ReadResult> query(Query query, ReadContext context) {
        return dbRx.query(query, context);
    }

    @Override
    public Single<ReadResult> queryAfterTransaction(Query query, long dbTxId, ReadContext readContext) {
        return dbRx.queryAfterTransaction(query, dbTxId, readContext);
    }

    @Override
    public Single<ReadResult> queryLatest(Query query, ReadContext context) {
        return dbRx.queryLatest(query, context);
    }

    @Override
    public WriteBatch createWriteBatch() throws DnpException {
        return dbRx.createWriteBatch();
    }
}
