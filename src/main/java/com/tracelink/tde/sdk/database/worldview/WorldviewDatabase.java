package com.tracelink.tde.sdk.database.worldview;

import com.tracelink.dnp.utils.functional.Try;
import com.tracelink.tde.api.database.Database;
import com.tracelink.tde.api.database.query.Query;
import com.tracelink.tde.api.database.result.DeleteResult;
import com.tracelink.tde.api.database.result.ReadResult;
import com.tracelink.tde.api.database.result.WriteResult;
import com.tracelink.tde.sdk.database.result.WorldviewReadResultImpl;
import com.tracelink.tde.sdk.database.result.WorldviewWriteResultImpl;
import com.tracelink.wv.client.api.WorldviewClientRx;
import com.tracelink.wv.client.impl.logical.WorldviewClientLogicalRxImpl;
import com.tracelink.wv.client.internal.CommunicationChannelFactory;
import com.tracelink.wv.common.model.context.ReadContext;
import com.tracelink.wv.common.model.context.WriteContext;
import io.reactivex.Single;
import io.vertx.reactivex.core.Vertx;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.List;

/**
 * TODO : Use logicalDB later.
 */
public class WorldviewDatabase implements Database {

    private com.tracelink.wv.client.api.WorldviewDatabase internalDatabase;

    private String dbName;

    private Logger logger = LoggerFactory.getLogger(WorldviewDatabase.class);

    private Vertx vertx;

    /**
     * Constructor for DefaultDatabase
     *
     * @param vertx pass the vertx context
     */
    public WorldviewDatabase(Vertx vertx) {
        this.vertx = vertx;
    }

    /**
     * Initialize the database.
     *
     * @param dbName of the database
     * @return a Worldview database
     */
    public WorldviewDatabase withDB(String dbName) {
        this.dbName = dbName;
        return this;
    }

    private Try<Single<com.tracelink.wv.client.api.WorldviewDatabase>> getDbInstance() {
        if (internalDatabase == null) {
            logger.info("Worldview initialization. DB name is {}.", dbName);
            WorldviewClientRx worldviewClientRx =
                    new WorldviewClientLogicalRxImpl(new CommunicationChannelFactory(vertx));
            // Blocking get???
            return Try.of(() -> worldviewClientRx.getDb(dbName)
                    .doOnSuccess(database -> this.internalDatabase = database));
        } else {
            return Try.of(() -> Single.just(internalDatabase));
        }
    }


    @Override
    public Single<Try<WriteResult>> insertOne(String json) {
        WriteContext writeContext = new WriteContext();
        return getDbInstance()
                .map(single -> {
                    return single.flatMap(worldviewDatabase ->
                            worldviewDatabase.insertOne(json, writeContext)
                                    .getOrElseGet(Single::error)
                                    .map(WorldviewWriteResultImpl::new));
                });

    }

    @Override
    public Try<Single<WriteResult>> saveOne(String json) {
        return Try.failure(new NullPointerException());
    }

    @Override
    public Try<Single<DeleteResult>> deleteOne(String json) {
        return Try.failure(new NullPointerException());
    }

    @Override
    public Try<Single<ReadResult>> getOne(String id) {
        ReadContext readContext = new ReadContext();
        return internalDatabase.getOne(id, readContext)
                .map(resultSingle -> resultSingle.map(WorldviewReadResultImpl::new));
    }

    @Override
    public Try<Single<WriteResult>> insertMany(List<String> list) {
        return Try.failure(new NullPointerException());
    }

    @Override
    public Try<Single<WriteResult>> saveMany(List<String> list) {
        return Try.failure(new NullPointerException());
    }

    @Override
    public Try<Single<DeleteResult>> deleteMany(List<String> list) {
        return Try.failure(new NullPointerException());
    }

    @Override
    public Try<Single<ReadResult>> getMany(List<String> list) {
        return Try.failure(new NullPointerException());
    }

    @Override
    public Try<Single<ReadResult>> scan(String lastScanKey, int pageSize) {
        return Try.failure(new NullPointerException());
    }

    @Override
    public Try<Single<ReadResult>> query(Query query) {
        return Try.failure(new NullPointerException());
    }

}