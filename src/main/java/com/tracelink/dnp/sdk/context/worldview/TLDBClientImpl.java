package com.tracelink.dnp.sdk.context.worldview;

import com.tracelink.dnp.api.context.DnpContext;
import com.tracelink.dnp.api.context.worldview.TLDBClient;
import com.tracelink.dnp.api.context.worldview.rx.TLDBClientRx;
import com.tracelink.dnp.api.context.worldview.tldb.context.ReadContext;
import com.tracelink.dnp.api.context.worldview.tldb.context.WriteContext;
import com.tracelink.dnp.api.context.worldview.tldb.query.Query;
import com.tracelink.dnp.api.context.worldview.tldb.request.WriteBatch;
import com.tracelink.dnp.api.context.worldview.tldb.result.BatchWriteResult;
import com.tracelink.dnp.api.context.worldview.tldb.result.DeleteResult;
import com.tracelink.dnp.api.context.worldview.tldb.result.ReadResult;
import com.tracelink.dnp.api.context.worldview.tldb.result.WriteResult;
import com.tracelink.dnp.api.exceptions.BadRequestException;
import com.tracelink.dnp.api.exceptions.DnpException;
import com.tracelink.dnp.api.exceptions.InternalServerErrorException;
import com.tracelink.dnp.sdk.context.worldview.request.WriteBatchImpl;
import com.tracelink.dnp.utils.functional.Try;
import io.reactivex.Single;

import java.util.List;

public class TLDBClientImpl extends TLDBClientBase implements TLDBClient {

    private final TLDBClientRx dbRx;
    private DnpContext dnpContext;

    public TLDBClientImpl(TLDBClientRx dbRx) {
        this.dbRx = dbRx;
    }

    public TLDBClientImpl setContext(DnpContext dnpContext) {
        this.dnpContext = dnpContext;
        return this;
    }

    /**
     * Blocking get for the single and convert the result to Try.
     *
     * @param single Single
     * @param <T> result type
     * @return Try for the blocking get result
     */
    private <T> Try<T> blockingTry(Single<T> single) {
        return Try.ofNullable(single)
                .map(Single::blockingGet)
                .mapException(this::handleException);
    }

    /**
     * This method will non-dnp exception to InternalServerErrorException.
     * TLDBClientRxImpl already handle tldb client exception to dnp exception.
     *
     * @param th exception
     * @return DnpException
     */
    private DnpException handleException(Throwable th) {
        Throwable cause = th.getCause();
        if (cause instanceof DnpException) {
            return (DnpException) cause;
        } else {
            return new InternalServerErrorException("unexpected error.", cause);
        }
    }

    @Override
    public Try<WriteResult> insertOne(String json, WriteContext writeContext) {
        return blockingTry(dbRx.insertOne(json, writeContext));
    }

    @Override
    public Try<ReadResult> getOne(String key, ReadContext readContext) {
        return blockingTry(dbRx.getOne(key, readContext));
    }

    @Override
    public Try<ReadResult> getOneAfterTransaction(String key, long dbTxId, ReadContext readContext) {
        return Try.failure(new BadRequestException("getOneAfterTransaction is unsupported."));
    }

    @Override
    public Try<ReadResult> getOneLatest(String key, ReadContext readContext) {
        return blockingTry(dbRx.getOneLatest(key, readContext));
    }

    @Override
    public Try<WriteResult> saveOne(String json, WriteContext writeContext) {
        return blockingTry(dbRx.saveOne(json, writeContext));
    }

    @Override
    public Try<DeleteResult> deleteOne(String key, WriteContext writeContext) {
        return blockingTry(dbRx.deleteOne(key, writeContext));
    }

    @Override
    public Try<WriteResult> insertMany(List<String> jsons, WriteContext writeContext) {
        return blockingTry(dbRx.insertMany(jsons, writeContext));
    }

    @Override
    public Try<WriteResult> saveMany(List<String> jsons, WriteContext writeContext) {
        return blockingTry(dbRx.saveMany(jsons, writeContext));
    }

    @Override
    public Try<DeleteResult> deleteMany(List<String> keys, WriteContext writeContext) {
        return blockingTry(dbRx.deleteMany(keys, writeContext));
    }

    @Override
    public Try<BatchWriteResult> batchWrite(WriteBatch batch, WriteContext writeContext) {
        return blockingTry(dbRx.batchWrite(batch, writeContext));
    }

    @Override
    public Try<ReadResult> getMany(List<String> keys, ReadContext readContext) {
        return blockingTry(dbRx.getMany(keys, readContext));
    }

    @Override
    public Try<ReadResult> getManyAfterTransaction(List<String> keys, long dbTxId, ReadContext readContext) {
        return Try.failure(new BadRequestException("getManyAfterTransaction is unsupported."));
    }

    @Override
    public Try<ReadResult> getManyLatest(List<String> keys, ReadContext readContext) {
        return blockingTry(dbRx.getManyLatest(keys, readContext));
    }

    @Override
    public Try<ReadResult> scan(String lastScanKey, int pageSize, ReadContext readContext) {
        return blockingTry(dbRx.scan(lastScanKey, pageSize, readContext));
    }

    @Override
    public Try<ReadResult> scanAfterTransaction(String lastScanKey, int pageSize, int dbTxId, ReadContext readContext) {
        return Try.failure(new BadRequestException("scanAfterTransaction is unsupported."));
    }

    @Override
    public Try<ReadResult> scanLatest(String lastScanKey, int pageSize, ReadContext readContext) {
        return blockingTry(dbRx.scanLatest(lastScanKey, pageSize, readContext));
    }

    @Override
    public Try<ReadResult> query(Query query, ReadContext readContext) {
        return blockingTry(dbRx.query(query, readContext));
    }

    @Override
    public Try<ReadResult> queryAfterTransaction(Query query, long dbTxId, ReadContext readContext) {
        return Try.failure(new BadRequestException("queryAfterTransaction is unsupported."));
    }

    @Override
    public Try<ReadResult> queryLatest(Query query, ReadContext readContext) {
        return blockingTry(dbRx.queryLatest(query, readContext));
    }

    @Override
    public WriteBatch createWriteBatch() {
        return new WriteBatchImpl();
    }
}
