package com.tracelink.dnp.sdk.context.worldview;

import com.google.common.collect.Maps;
import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.api.context.worldview.TLDBClient;
import com.tracelink.dnp.api.context.worldview.tldb.context.ReadContext;
import com.tracelink.dnp.api.context.worldview.tldb.context.WriteContext;
import com.tracelink.dnp.api.context.worldview.tldb.query.Query;
import com.tracelink.dnp.api.context.worldview.tldb.request.WriteBatch;
import com.tracelink.dnp.api.context.worldview.tldb.result.BatchWriteResult;
import com.tracelink.dnp.api.context.worldview.tldb.result.DeleteResult;
import com.tracelink.dnp.api.context.worldview.tldb.result.ReadResult;
import com.tracelink.dnp.api.context.worldview.tldb.result.WriteResult;
import com.tracelink.dnp.api.exceptions.BadRequestException;
import com.tracelink.dnp.sdk.context.worldview.request.WriteBatchImpl;
import com.tracelink.dnp.sdk.context.worldview.rx.TLDBClientRxImpl;
import com.tracelink.dnp.utils.functional.Try;
import io.reactivex.Single;
import io.vertx.reactivex.core.Vertx;

import java.util.List;
import java.util.Map;

public class TLDBClientImpl implements TLDBClient {

    private TLDBClientRxImpl dbRx;

    private Map<String, String> topicToSchemaMap = Maps.newHashMap();

    /**
     * Constructor for DefaultDatabase
     *
     * @param vertx pass the vertx context
     */
    public TLDBClientImpl(Vertx vertx) {
        dbRx = new TLDBClientRxImpl(vertx);
    }

    /**
     * Initialize the database.
     *
     * @param dbName of the database
     * @return a Worldview database
     */
    public TLDBClientImpl withDB(String dbName) {
        dbRx.withDB(dbName);
        return this;
    }

    /**
     * provided app name for schema loading
     *
     * @param appName application name
     * @return a Worldview database
     */
    public TLDBClientImpl withAppName(String appName) {
        dbRx.withAppName(appName);
        return this;
    }

    /**
     * provide data space name
     *
     * @param dataspace data space name
     * @return a Worldview database
     */
    public TLDBClientImpl withDSName(String dataspace) {
        dbRx.withDSName(dataspace);
        return this;
    }

    /**
     * Insert Schemas with worldview api.
     *
     * "Admin" method, not used by users.
     *
     * @param schemas to be inserted
     * @param logger logger received
     * @return WriteResult from insertSchema
     */
    public Single<WriteResult> insertSchema(List<String> schemas, ContextLogger logger) {
        return dbRx.insertSchema(schemas, logger);
    }

    @Override
    public Try<WriteResult> insertOne(String json, WriteContext context) {
        return dbRx.insertOne(json, context)
                .map(Try::ofNullable)
                .onErrorReturn(Try::failure)
                .blockingGet();
    }

    @Override
    public Try<ReadResult> getOne(String key, ReadContext context) {
        return dbRx.getOne(key, context)
                .map(Try::ofNullable)
                .onErrorReturn(Try::failure)
                .blockingGet();
    }

    @Override
    public Try<ReadResult> getOneAfterTransaction(String key, long dbTxId, ReadContext readContext) {
        return Try.failure(new BadRequestException("getOneAfterTransaction is unsupported."));
    }

    @Override
    public Try<ReadResult> getOneLatest(String key, ReadContext context) {
        return dbRx.getOneLatest(key, context)
                .map(Try::ofNullable)
                .onErrorReturn(Try::failure)
                .blockingGet();
    }

    @Override
    public Try<WriteResult> saveOne(String json, WriteContext context) {
        return dbRx.saveOne(json, context)
                .map(Try::ofNullable)
                .onErrorReturn(Try::failure)
                .blockingGet();
    }

    @Override
    public Try<DeleteResult> deleteOne(String key, WriteContext context) {
        return dbRx.deleteOne(key, context)
                .map(Try::ofNullable)
                .onErrorReturn(Try::failure)
                .blockingGet();
    }

    @Override
    public Try<WriteResult> insertMany(List<String> jsons, WriteContext context) {
        return dbRx.insertMany(jsons, context)
                .map(Try::ofNullable)
                .onErrorReturn(Try::failure)
                .blockingGet();
    }

    @Override
    public Try<WriteResult> saveMany(List<String> jsons, WriteContext context) {
        return dbRx.saveMany(jsons, context)
                .map(Try::ofNullable)
                .onErrorReturn(Try::failure)
                .blockingGet();
    }

    @Override
    public Try<DeleteResult> deleteMany(List<String> keys, WriteContext context) {
        return dbRx.deleteMany(keys, context)
                .map(Try::ofNullable)
                .onErrorReturn(Try::failure)
                .blockingGet();
    }

    @Override
    public Try<BatchWriteResult> batchWrite(WriteBatch batch, WriteContext context) {
        return dbRx.batchWrite(batch, context)
                .map(Try::ofNullable)
                .onErrorReturn(Try::failure)
                .blockingGet();
    }

    @Override
    public Try<ReadResult> getMany(List<String> keys, ReadContext context) {
        return dbRx.getMany(keys, context)
                .map(Try::ofNullable)
                .onErrorReturn(Try::failure)
                .blockingGet();
    }

    @Override
    public Try<ReadResult> getManyAfterTransaction(List<String> keys, long dbTxId, ReadContext readContext) {
        return Try.failure(new BadRequestException("getManyAfterTransaction is unsupported."));
    }

    @Override
    public Try<ReadResult> getManyLatest(List<String> keys, ReadContext context) {
        return dbRx.getManyLatest(keys, context)
                .map(Try::ofNullable)
                .onErrorReturn(Try::failure)
                .blockingGet();
    }

    @Override
    public Try<ReadResult> scan(String lastScanKey, int pageSize, ReadContext context) {
        return dbRx.scan(lastScanKey, pageSize, context)
                .map(Try::ofNullable)
                .onErrorReturn(Try::failure)
                .blockingGet();
    }

    @Override
    public Try<ReadResult> scanAfterTransaction(String lastScanKey, int pageSize, int dbTxId, ReadContext readContext) {
        return Try.failure(new BadRequestException("scanAfterTransaction is unsupported."));
    }

    @Override
    public Try<ReadResult> scanLatest(String lastScanKey, int pageSize, ReadContext context) {
        return dbRx.scanLatest(lastScanKey, pageSize, context)
                .map(Try::ofNullable)
                .onErrorReturn(Try::failure)
                .blockingGet();
    }

    @Override
    public Try<ReadResult> query(Query query, ReadContext context) {
        return dbRx.query(query, context)
                .map(Try::ofNullable)
                .onErrorReturn(Try::failure)
                .blockingGet();
    }

    @Override
    public Try<ReadResult> queryAfterTransaction(Query query, long dbTxId, ReadContext readContext) {
        return Try.failure(new BadRequestException("queryAfterTransaction is unsupported."));
    }

    @Override
    public Try<ReadResult> queryLatest(Query query, ReadContext context) {
        return dbRx.queryLatest(query, context)
                .map(Try::ofNullable)
                .onErrorReturn(Try::failure)
                .blockingGet();
    }

    @Override
    public WriteBatch createWriteBatch() {
        return new WriteBatchImpl();
    }
}
