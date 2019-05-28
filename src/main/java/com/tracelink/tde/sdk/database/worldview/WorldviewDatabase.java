//package com.tracelink.tde.sdk.database.worldview;
//
//import com.tracelink.dnp.utils.functional.Try;
//import com.tracelink.tde.api.database.Database;
//import com.tracelink.tde.api.database.query.Query;
//import com.tracelink.tde.api.database.result.DeleteResult;
//import com.tracelink.tde.api.database.result.ReadResult;
//import com.tracelink.tde.api.database.result.WriteResult;
//import com.tracelink.tde.sdk.database.result.WorldviewReadResultImpl;
//import com.tracelink.tde.sdk.database.result.WorldviewWriteResultImpl;
//import com.tracelink.wv.client.api.WorldviewClientRx;
//import com.tracelink.wv.client.impl.logical.WorldviewClientLogicalRxImpl;
//import com.tracelink.wv.client.internal.CommunicationChannelFactory;
//import com.tracelink.wv.common.model.context.ReadContext;
//import com.tracelink.wv.common.model.context.WriteContext;
//import io.reactivex.Single;
//import io.vertx.reactivex.core.Vertx;
//import org.slf4j.Logger;
//import org.slf4j.LoggerFactory;
//
//import java.util.List;
//
//public class WorldviewDatabase implements Database {
//
//    private String dbName;
//
//    private com.tracelink.wv.client.api.WorldviewDatabase internalDatabase;
//
//    private Logger logger = LoggerFactory.getLogger(WorldviewDatabase.class);
//
//    private Vertx vertx;
//
//    /**
//     * Constructor for DefaultDatabase
//     *
//     * @param vertx pass the vertx context
//     */
//    public WorldviewDatabase(Vertx vertx) {
//        this.vertx = vertx;
//    }
//
//    /**
//     * Initialize the database.
//     *
//     * @param dbName of the database
//     * @return a Worldview database
//     */
//    public WorldviewDatabase withDB(String dbName) {
//        this.dbName = dbName;
//        if (internalDatabase == null) {
//            logger.info("Worldview initialization. DB name is {}.", dbName);
//            WorldviewClientRx worldviewClientRx =
//            new WorldviewClientLogicalRxImpl(new CommunicationChannelFactory(vertx));
//            // Implement the getDb() first
//            com.tracelink.wv.client.api.WorldviewDatabase logicalDb = worldviewClientRx.createDb(dbName).get();
//
//            setInternalDatabase(logicalDb);
//        }
//        return this;
//    }
//
//    /**
//     * Set internalDatabase.
//     *
//     * @param worldviewDatabase to be set as internalDatabase
//     */
//    public void setInternalDatabase(com.tracelink.wv.client.api.WorldviewDatabase worldviewDatabase) {
//        this.internalDatabase = worldviewDatabase;
//    }
//
//    @Override
//    public Try<Single<WriteResult>> insertOne(String json) {
//        WriteContext writeContext = new WriteContext();
//        return internalDatabase.insertOne(json, writeContext)
//                .map(x ->
//                        x.map(
//                                y -> new WorldviewWriteResultImpl(y)
//                        ));
//    }
//
//    @Override
//    public Try<Single<WriteResult>> saveOne(String json) {
//        return null;
//    }
//
//    @Override
//    public Try<Single<DeleteResult>> deleteOne(String json) {
//        return null;
//    }
//
//    @Override
//    public Try<Single<ReadResult>> getOne(String id) {
//        ReadContext readContext = new ReadContext();
//        return internalDatabase.getOne(id, readContext)
//                .map(x ->
//                        x.map(
//                                y -> new WorldviewReadResultImpl(y)
//                        ));
//    }
//
//    @Override
//    public Try<Single<WriteResult>> insertMany(List<String> list) {
//        return null;
//    }
//
//    @Override
//    public Try<Single<WriteResult>> saveMany(List<String> list) {
//        return null;
//    }
//
//    @Override
//    public Try<Single<DeleteResult>> deleteMany(List<String> list) {
//        return null;
//    }
//
//    @Override
//    public Try<Single<ReadResult>> getMany(List<String> list) {
//        return null;
//    }
//
//    @Override
//    public Try<Single<ReadResult>> query(Query query) {
//        return null;
//    }
//
//}







// =============================== zwang test ===============================







package com.tracelink.tde.sdk.database.worldview;

import com.tracelink.tde.api.database.Database;
import com.tracelink.tde.api.database.query.Query;
import com.tracelink.tde.api.database.result.DeleteResult;
import com.tracelink.tde.api.database.result.ReadResult;
import com.tracelink.tde.api.database.result.WriteResult;
import com.tracelink.dnp.utils.functional.Try;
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

public class WorldviewDatabase implements Database {

    private com.tracelink.wv.client.api.WorldviewDatabase internalDatabase;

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
        if (internalDatabase == null) {
            logger.info("Worldview initialization. DB name is {}.", dbName);
            WorldviewClientHazelcast worldviewClientHazelcast = new WorldviewClientHazelcast(vertx);
            com.tracelink.wv.client.api.WorldviewDatabase worldviewDatabaseHazelcast = worldviewClientHazelcast
                    .getDb(dbName)
                    .orElse(worldviewClientHazelcast
                            .createDb(dbName)
                            .getOrElseGet(throwable -> null));

            setInternalDatabase(worldviewDatabaseHazelcast);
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
    public Try<Single<WriteResult>> insertOne(String json) {
        WriteContext writeContext = new WriteContext();
        return internalDatabase.insertOne(json, writeContext)
                .map(x ->
                        x.map(
                                y -> new WorldviewWriteResultImpl(y)
                        ));
    }

    @Override
    public Try<Single<WriteResult>> saveOne(String json) {
        return null;
    }

    @Override
    public Try<Single<DeleteResult>> deleteOne(String json) {
        return null;
    }

    @Override
    public Try<Single<ReadResult>> getOne(String id) {
        ReadContext readContext = new ReadContext();
        return internalDatabase.getOne(id, readContext)
                .map(x ->
                        x.map(
                                y -> new WorldviewReadResultImpl(y)
                        ));
    }

    @Override
    public Try<Single<WriteResult>> insertMany(List<String> list) {
        return null;
    }

    @Override
    public Try<Single<WriteResult>> saveMany(List<String> list) {
        return null;
    }

    @Override
    public Try<Single<DeleteResult>> deleteMany(List<String> list) {
        return null;
    }

    @Override
    public Try<Single<ReadResult>> getMany(List<String> list) {
        return null;
    }

    @Override
    public Try<Single<ReadResult>> query(Query query) {
        return null;
    }

}
