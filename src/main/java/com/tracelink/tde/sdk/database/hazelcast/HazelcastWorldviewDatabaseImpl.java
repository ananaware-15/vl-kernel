package com.tracelink.tde.sdk.database.hazelcast;

import com.tracelink.dnp.utils.functional.Try;
import com.tracelink.tde.api.database.Database;
import com.tracelink.tde.api.database.query.Query;
import com.tracelink.tde.api.database.result.DeleteResult;
import com.tracelink.tde.api.database.result.ReadResult;
import com.tracelink.tde.api.database.result.WriteResult;
import com.tracelink.tde.sdk.database.result.WorldviewReadResultImpl;
import com.tracelink.tde.sdk.database.result.WorldviewWriteResultImpl;
import com.tracelink.wv.client.impl.hazelcast.WorldviewClientHazelcast;
import com.tracelink.wv.common.model.context.ReadContext;
import com.tracelink.wv.common.model.context.WriteContext;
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
    public Single<Try<WriteResult>> insertOne(String json) {
        WriteContext writeContext = new WriteContext();
        return internalDatabase.insertOne(json, writeContext)
                .map(resultSingle -> resultSingle.map(WorldviewWriteResultImpl::new));
    }

    @Override
    public Single<Try<ReadResult>> getOne(String id) {
        ReadContext readContext = new ReadContext();
        return internalDatabase.getOne(id, readContext)
                .map(resultSingle -> resultSingle.map(WorldviewReadResultImpl::new));
    }

    @Override
    public Single<Try<WriteResult>> saveOne(String json) {
        return Single.error(new NullPointerException());
    }

    @Override
    public Single<Try<DeleteResult>> deleteOne(String json) {
        return Single.error(new NullPointerException());
    }

    @Override
    public Single<Try<WriteResult>> insertMany(List<String> list) {
        return Single.error(new NullPointerException());
    }

    @Override
    public Single<Try<WriteResult>> saveMany(List<String> list) {
        return Single.error(new NullPointerException());
    }

    @Override
    public Single<Try<DeleteResult>> deleteMany(List<String> list) {
        return Single.error(new NullPointerException());
    }

    @Override
    public Single<Try<ReadResult>> getMany(List<String> list) {
        return Single.error(new NullPointerException());
    }

    @Override
    public Single<Try<ReadResult>> scan(String lastScanKey, int pageSize) {
        return Single.error(new NullPointerException());
    }

    @Override
    public Single<Try<ReadResult>> query(Query query) {
        return Single.error(new NullPointerException());
    }

}

