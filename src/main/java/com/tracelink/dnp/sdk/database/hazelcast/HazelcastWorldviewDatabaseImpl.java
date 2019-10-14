package com.tracelink.dnp.sdk.database.hazelcast;

import com.tracelink.dnp.utils.functional.Try;
import com.tracelink.dnp.api.database.Database;
import com.tracelink.dnp.api.database.context.ReadContext;
import com.tracelink.dnp.api.database.context.WriteContext;
import com.tracelink.dnp.api.database.query.Query;
import com.tracelink.dnp.api.database.request.WriteBatch;
import com.tracelink.dnp.api.database.result.BatchWriteResult;
import com.tracelink.dnp.api.database.result.DeleteResult;
import com.tracelink.dnp.api.database.result.ReadResult;
import com.tracelink.dnp.api.database.result.WriteResult;
import com.tracelink.dnp.sdk.database.result.WorldviewReadResultImpl;
import com.tracelink.dnp.sdk.database.result.WorldviewWriteResultImpl;
import com.tracelink.wv.client.impl.hazelcast.WorldviewClientHazelcast;
import io.reactivex.Single;
import io.vertx.reactivex.core.Vertx;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.List;

public class HazelcastWorldviewDatabaseImpl implements Database {

    private com.tracelink.wv.client.api.WorldviewDatabase internalDatabase;

    private Logger logger = LoggerFactory.getLogger(HazelcastWorldviewDatabaseImpl.class);

    private Vertx vertx;

    /**
     * Constructor for DefaultDatabase
     *
     * @param vertx pass the vertx context
     */
    public HazelcastWorldviewDatabaseImpl(Vertx vertx) {
        this.vertx = vertx;
    }

    /**
     * Initialize the database.
     *
     * @param dbName of the database
     * @return a Worldview database
     */
    public HazelcastWorldviewDatabaseImpl withDB(String dbName) {
        if (internalDatabase == null) {
            logger.info("Worldview initialization. DB name is {}.", dbName);
            WorldviewClientHazelcast worldviewClientHazelcast = new WorldviewClientHazelcast(vertx);

            worldviewClientHazelcast.getDb(dbName)
                    .filter(Try::isSuccess)
                    .onErrorResumeNext(worldviewClientHazelcast.createDb(dbName).toMaybe())
                    .filter(Try::isSuccess)
                    .doOnError(throwable -> {
                        logger.error("Error in getting DB, error message: {}", throwable.getMessage());
                    })
                    .map(Try::get)
                    .doOnSuccess(this::setInternalDatabase);
        }
        return this;
    }

    /**
     * Set internalDatabase.
     *
     * @param worldviewDatabase to be set as internalDatabase
     */
    public void setInternalDatabase(com.tracelink.wv.client.api.WorldviewDatabase worldviewDatabase) {
        this.internalDatabase = worldviewDatabase;
    }

    @Override
    public Single<Try<WriteResult>> insertOne(String json, WriteContext context) {
        com.tracelink.wv.common.model.context.WriteContext writeContext =
                new com.tracelink.wv.common.model.context.WriteContext();
        return internalDatabase.insertOne(json, writeContext)
                .map(resultSingle -> resultSingle.map(WorldviewWriteResultImpl::new));
    }

    @Override
    public Single<Try<ReadResult>> getOne(String id, ReadContext context) {
        com.tracelink.wv.common.model.context.ReadContext readContext =
                new com.tracelink.wv.common.model.context.ReadContext();
        return internalDatabase.getOne(id, readContext)
                .map(resultSingle -> resultSingle.map(WorldviewReadResultImpl::new));
    }

    @Override
    public Single<Try<WriteResult>> saveOne(String json, WriteContext context) {
        return Single.error(new NullPointerException());
    }

    @Override
    public Single<Try<DeleteResult>> deleteOne(String json, WriteContext context) {
        return Single.error(new NullPointerException());
    }

    @Override
    public Single<Try<WriteResult>> insertMany(List<String> list, WriteContext context) {
        return Single.error(new NullPointerException());
    }

    @Override
    public Single<Try<WriteResult>> saveMany(List<String> list, WriteContext context) {
        return Single.error(new NullPointerException());
    }

    @Override
    public Single<Try<DeleteResult>> deleteMany(List<String> list, WriteContext context) {
        return Single.error(new NullPointerException());
    }

    @Override
    public Single<Try<BatchWriteResult>> batchWrite(WriteBatch batch, WriteContext context) {
        return Single.error(new NullPointerException());
    }

    @Override
    public Single<Try<ReadResult>> getMany(List<String> list, ReadContext context) {
        return Single.error(new NullPointerException());
    }

    @Override
    public Single<Try<ReadResult>> scan(String lastScanKey, int pageSize, ReadContext context) {
        return Single.error(new NullPointerException());
    }

    @Override
    public Single<Try<ReadResult>> query(Query query, ReadContext context) {
        return Single.error(new NullPointerException());
    }

    @Override
    public WriteBatch createWriteBatch() {
        return null;
    }

}

