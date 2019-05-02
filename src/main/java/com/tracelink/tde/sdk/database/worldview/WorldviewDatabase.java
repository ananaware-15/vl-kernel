package com.tracelink.tde.sdk.database.worldview;

import com.tracelink.tde.api.database.Database;
import com.tracelink.tde.api.database.query.Query;
import com.tracelink.tde.api.database.result.DeleteResult;
import com.tracelink.tde.api.database.result.ReadResult;
import com.tracelink.tde.api.database.result.WriteResult;
import com.tracelink.tde.api.functional.Try;
import com.tracelink.tde.sdk.database.worldview.result.WorldviewReadResultImpl;
import com.tracelink.tde.sdk.database.worldview.result.WorldviewWriteResultImpl;
import com.tracelink.wv.client.context.ReadContext;
import com.tracelink.wv.client.context.WriteContext;
import com.tracelink.wv.client.impl.WorldviewDatabaseHazelcast;
import io.reactivex.Single;

import java.util.List;

public class WorldviewDatabase implements Database {

    // for test only
    public WorldviewDatabaseHazelcast internalDatabase;
//    private WorldviewDatabaseHazelcast internalDatabase;

    private WriteContext writeContext = new WriteContext();

    private ReadContext readContext = new ReadContext();

    public void setInternalDatabase(WorldviewDatabaseHazelcast worldviewDatabaseHazelcast) {
        System.out.println("=======zwang: setInternalDatabase start");
        internalDatabase = worldviewDatabaseHazelcast;
    }

    @Override
    public Try<Single<WriteResult>> insertOne(String json) {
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
    public Try<Single<ReadResult>> getOne(String json) {
        return internalDatabase.getOne(json, readContext)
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
