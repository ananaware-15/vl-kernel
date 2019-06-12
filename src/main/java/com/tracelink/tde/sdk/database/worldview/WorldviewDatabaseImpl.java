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
import org.apache.commons.lang3.NotImplementedException;
import org.apache.commons.lang3.tuple.Pair;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.List;
import java.util.Optional;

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

    private Single<Try<WorldviewDatabase>> createInternalDb() {
        logger.info("Worldview initialization. DB name is {}.", dbName);
        WorldviewClientRx worldviewClientRx =
                new WorldviewClientLogicalRxImpl(new CommunicationChannelFactory(vertx));
        return worldviewClientRx.getDb(dbName)
                .doOnSuccess(database -> this.internalDatabase = database)
                .map(Try::ofNullable);
    }

    private Single<Try<WorldviewDatabase>> getDbInstance() {
        return Optional.ofNullable(internalDatabase)
                .map(Try::success)
                .map(Single::just)
                .orElseGet(this::createInternalDb);
    }

    private Single<Try<WriteResult>> insertOneWithDb(WorldviewDatabase db, Pair<String, WriteContext> params) {
        return db.insertOne(params.getLeft(), params.getRight())
                .map(res -> res.map(WorldviewWriteResultImpl::new));
    }

    private Single<Try<ReadResult>> getOneWithDb(WorldviewDatabase db, Pair<String, ReadContext> params) {
        return internalDatabase.getOne(params.getLeft(), params.getRight())
                .map(resultSingle -> resultSingle.map(WorldviewReadResultImpl::new));
    }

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
    public Single<Try<ReadResult>> getOne(String id) {
        ReadContext readContext = new ReadContext();
        Pair<String, ReadContext> params = Pair.of(id, readContext);
        return getDbInstance()
                .flatMap(worldviewDatabase -> chainAsync(worldviewDatabase, params, this::getOneWithDb));
    }

    @Override
    public Single<Try<WriteResult>> saveOne(String json) {
        return Single.error(new NotImplementedException("Method is currently not supported"));
    }

    @Override
    public Single<Try<DeleteResult>> deleteOne(String json) {
        return Single.error(new NotImplementedException("Method is currently not supported"));
    }

    @Override
    public Single<Try<WriteResult>> insertMany(List<String> list) {
        return Single.error(new NotImplementedException("Method is currently not supported"));
    }

    @Override
    public Single<Try<WriteResult>> saveMany(List<String> list) {
        return Single.error(new NotImplementedException("Method is currently not supported"));
    }

    @Override
    public Single<Try<DeleteResult>> deleteMany(List<String> list) {
        return Single.error(new NotImplementedException("Method is currently not supported"));
    }

    @Override
    public Single<Try<ReadResult>> getMany(List<String> list) {
        return Single.error(new NotImplementedException("Method is currently not supported"));
    }

    @Override
    public Single<Try<ReadResult>> scan(String lastScanKey, int pageSize) {
        return Single.error(new NotImplementedException("Method is currently not supported"));
    }

    @Override
    public Single<Try<ReadResult>> query(Query query) {
        return Single.error(new NotImplementedException("Method is currently not supported"));
    }

}