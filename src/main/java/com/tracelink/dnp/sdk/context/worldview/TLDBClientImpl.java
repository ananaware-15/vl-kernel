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
import com.tracelink.dnp.api.exceptions.DnpException;
import com.tracelink.dnp.api.exceptions.InternalServerErrorException;
import com.tracelink.dnp.sdk.context.SchemaRepoObserver;
import com.tracelink.dnp.sdk.context.SchemasRepo;
import com.tracelink.dnp.sdk.context.worldview.request.WriteBatchImpl;
import com.tracelink.dnp.sdk.context.worldview.rx.TLDBClientRxImpl;
import com.tracelink.dnp.utils.functional.Try;
import io.reactivex.Single;
import io.vertx.reactivex.core.Vertx;

import java.util.List;
import java.util.Map;

public class TLDBClientImpl implements TLDBClient, SchemaRepoObserver {

    private TLDBClientRxImpl dbRx;

    private Map<String, String> topicToSchemaMap = Maps.newHashMap();

    /**
     * Constructor for TLDBClientImpl.
     *
     * keep it public for testing purpose
     *
     * @param dbRx TLDBClientRxImpl will be used by TLDBClientImpl
     */
    public TLDBClientImpl(TLDBClientRxImpl dbRx) {
        this.dbRx = dbRx;
    }

    public static Builder builder() {
        return new Builder();
    }

    /**
     * Initialize the db instance. It will create db if not exist and insert schemas.
     *
     * @param logger logger
     * @return initiated db instance
     */
    public TLDBClientImpl initDbInstance(ContextLogger logger) {
        dbRx.initDbInstance(logger);
        return this;
    }

    /**
     * Blocking get for the single and convert the result to Try.
     *
     * @param single Single
     * @param <T> result type
     * @return Try for the blocking get result
     */
    private static <T> Try<T> blockingTry(Single<T> single) {
        return Try.ofNullable(single)
                .map(Single::blockingGet)
                .mapException(TLDBClientImpl::handleException);
    }

    /**
     * This method will non-dnp exception to InternalServerErrorException.
     * TLDBClientRxImpl already handle tldb client exception to dnp exception.
     *
     * @param th exception
     * @return DnpException
     */
    private static DnpException handleException(Throwable th) {
        Throwable cause = th.getCause();
        if (cause instanceof DnpException) {
            return (DnpException) cause;
        } else {
            return new InternalServerErrorException("unexpected error.", cause);
        }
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
    public Try<WriteResult> insertSchema(List<String> schemas, ContextLogger logger) {
        return blockingTry(dbRx.insertSchema(schemas, logger));
    }

    @Override
    public Try<WriteResult> insertOne(String json, WriteContext context) {
        return blockingTry(dbRx.insertOne(json, context));
    }

    @Override
    public Try<ReadResult> getOne(String key, ReadContext context) {
        return blockingTry(dbRx.getOne(key, context));
    }

    @Override
    public Try<ReadResult> getOneAfterTransaction(String key, long dbTxId, ReadContext readContext) {
        return Try.failure(new BadRequestException("getOneAfterTransaction is unsupported."));
    }

    @Override
    public Try<ReadResult> getOneLatest(String key, ReadContext context) {
        return blockingTry(dbRx.getOneLatest(key, context));
    }

    @Override
    public Try<WriteResult> saveOne(String json, WriteContext context) {
        return blockingTry(dbRx.saveOne(json, context));
    }

    @Override
    public Try<DeleteResult> deleteOne(String key, WriteContext context) {
        return blockingTry(dbRx.deleteOne(key, context));
    }

    @Override
    public Try<WriteResult> insertMany(List<String> jsons, WriteContext context) {
        return blockingTry(dbRx.insertMany(jsons, context));
    }

    @Override
    public Try<WriteResult> saveMany(List<String> jsons, WriteContext context) {
        return blockingTry(dbRx.saveMany(jsons, context));
    }

    @Override
    public Try<DeleteResult> deleteMany(List<String> keys, WriteContext context) {
        return blockingTry(dbRx.deleteMany(keys, context));
    }

    @Override
    public Try<BatchWriteResult> batchWrite(WriteBatch batch, WriteContext context) {
        return blockingTry(dbRx.batchWrite(batch, context));
    }

    @Override
    public Try<ReadResult> getMany(List<String> keys, ReadContext context) {
        return blockingTry(dbRx.getMany(keys, context));
    }

    @Override
    public Try<ReadResult> getManyAfterTransaction(List<String> keys, long dbTxId, ReadContext readContext) {
        return Try.failure(new BadRequestException("getManyAfterTransaction is unsupported."));
    }

    @Override
    public Try<ReadResult> getManyLatest(List<String> keys, ReadContext context) {
        return blockingTry(dbRx.getManyLatest(keys, context));
    }

    @Override
    public Try<ReadResult> scan(String lastScanKey, int pageSize, ReadContext context) {
        return blockingTry(dbRx.scan(lastScanKey, pageSize, context));
    }

    @Override
    public Try<ReadResult> scanAfterTransaction(String lastScanKey, int pageSize, int dbTxId, ReadContext readContext) {
        return Try.failure(new BadRequestException("scanAfterTransaction is unsupported."));
    }

    @Override
    public Try<ReadResult> scanLatest(String lastScanKey, int pageSize, ReadContext context) {
        return blockingTry(dbRx.scanLatest(lastScanKey, pageSize, context));
    }

    @Override
    public Try<ReadResult> query(Query query, ReadContext context) {
        return blockingTry(dbRx.query(query, context));
    }

    @Override
    public Try<ReadResult> queryAfterTransaction(Query query, long dbTxId, ReadContext readContext) {
        return Try.failure(new BadRequestException("queryAfterTransaction is unsupported."));
    }

    @Override
    public Try<ReadResult> queryLatest(Query query, ReadContext context) {
        return blockingTry(dbRx.queryLatest(query, context));
    }

    @Override
    public WriteBatch createWriteBatch() {
        return new WriteBatchImpl();
    }

    @Override
    public void update(SchemasRepo repo, String appName, Map<String, String> newItems) {
        dbRx.update(repo, appName, newItems);
    }

    @Override
    public void remove(SchemasRepo repo, String appName) {
        dbRx.remove(repo, appName);
    }

    public static class Builder {

        private TLDBClientRxImpl.Builder builder = TLDBClientRxImpl.builder();

        public Builder() {}

        public Builder withAppName(String val) {
            builder.withAppName(val);
            return this;
        }

        public Builder withDbName(String val) {
            builder.withDbName(val);
            return this;
        }

        public Builder withDataspace(String val) {
            builder.withDataspace(val);
            return this;
        }

        public Builder withVertx(Vertx val) {
            builder.withVertx(val);
            return this;
        }

        public Builder withContextLogger(ContextLogger val) {
            builder.withContextLogger(val);
            return this;
        }

        /**
         * Build the tldb client
         *
         * @return tldb client
         */
        public TLDBClientImpl build() {
            TLDBClientRxImpl dbRx = builder.build();
            return new TLDBClientImpl(dbRx);
        }
    }
}
