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
import com.tracelink.wv.client.api.WorldviewDatabase;
import com.tracelink.wv.client.impl.logical.WorldviewClientLogicalRxImpl;
import com.tracelink.wv.client.internal.CommunicationChannelFactory;
import com.tracelink.wv.common.model.context.ReadContext;
import com.tracelink.wv.common.model.context.WriteContext;
import io.reactivex.Single;
import io.vertx.reactivex.core.Vertx;
import org.apache.commons.lang3.tuple.Pair;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.List;

/**
 * TODO : Use logicalDB later.
 */
public class WorldviewDatabaseImpl implements Database {

    private WorldviewDatabase internalDatabase;

    private String dbName;

    private Logger logger = LoggerFactory.getLogger(WorldviewDatabaseImpl.class);

    private Vertx vertx;

    /**
     * Constructor for DefaultDatabase
     *
     * @param vertx pass the vertx context
     */
    public WorldviewDatabaseImpl(Vertx vertx) {
        this.vertx = vertx;
    }

    /**
     * Initialize the database.
     *
     * @param dbName of the database
     * @return a Worldview database
     */
    public WorldviewDatabaseImpl withDB(String dbName) {
        this.dbName = dbName;
        return this;
    }

    private Single<Try<WorldviewDatabase>> getDbInstance() {
        if (internalDatabase == null) {
            logger.info("Worldview initialization. DB name is {}.", dbName);
            WorldviewClientRx worldviewClientRx =
                    new WorldviewClientLogicalRxImpl(new CommunicationChannelFactory(vertx));
            // Blocking get???
            return worldviewClientRx.getDb(dbName)
                    .doOnSuccess(database -> database.onSuccess(d -> this.internalDatabase = d));
        } else {
            return Single.just(Try.success(internalDatabase));
        }
    }

    private Single<Try<WriteResult>> insertOneWithDb(WorldviewDatabase db, Pair<String, WriteContext> params) {
        return db.insertOne(params.getLeft(), params.getRight())
                .map(res -> res.map(WorldviewWriteResultImpl::new));
    }

//    private Single<Try<WriteResult>> insertOneWithGetDbResult(Try<WorldviewDatabase> tryDb, String json, WriteContext writeContext) {
//        return tryDb
//                .map(db -> insertOneWithDb(db, json, writeContext))
//                .getOrElseGet(e -> Single.just(Try.failure(e)));
//    }

    @FunctionalInterface
    public interface CheckedAsyncFunction<T, U, V> {
        Single<Try<V>> accept(T subject, U params);
    }

    private <T, V, U> Single<Try<V>> chainAsync(Try<T> tryObj, U params, CheckedAsyncFunction<T, U, V> fx) {
        return tryObj
                .map(obj -> fx.accept(obj, params))
                .getOrElseGet(e -> Single.just(Try.failure(e)));
    }

    @Override
    public Single<Try<WriteResult>> insertOne(String json) {
        WriteContext writeContext = new WriteContext();
        Pair<String, WriteContext> params = Pair.of(json, writeContext);
        return getDbInstance()
                .flatMap(worldviewDatabase -> chainAsync(worldviewDatabase, params, this::insertOneWithDb));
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