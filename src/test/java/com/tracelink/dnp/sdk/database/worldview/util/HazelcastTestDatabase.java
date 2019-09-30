package com.tracelink.dnp.sdk.database.worldview.util;

import com.tracelink.dnp.utils.functional.Try;
import com.tracelink.dnp.api.database.request.WriteBatch;
import com.tracelink.dnp.api.database.result.BatchWriteResult;
import com.tracelink.wv.client.api.WorldviewDatabase;
import com.tracelink.wv.client.api.WorldviewWriteBatch;
import com.tracelink.wv.client.exception.WvReadException;
import com.tracelink.wv.client.exception.WvWriteException;
import com.tracelink.wv.client.impl.hazelcast.HazelcastUtils;
import com.tracelink.wv.client.result.DeleteResult;
import com.tracelink.wv.client.result.ReadResult;
import com.tracelink.wv.client.result.WorldviewBatchWriteResult;
import com.tracelink.wv.client.result.WriteResult;
import com.tracelink.wv.client.result.WriteResultEntry;
import com.tracelink.wv.common.model.context.ReadContext;
import com.tracelink.wv.common.model.context.WriteContext;
import com.tracelink.wv.common.model.query.Query;
import io.reactivex.Single;
import io.vertx.core.json.Json;
import io.vertx.core.json.JsonObject;
import io.vertx.reactivex.core.AbstractVerticle;
import org.apache.commons.lang3.tuple.Pair;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import javax.annotation.Nullable;
import java.util.List;
import java.util.Map;
import java.util.UUID;

import static com.tracelink.wv.client.exception.WvReadException.Code.RECORD_NOT_FOUND;
import static com.tracelink.wv.client.exception.WvWriteException.Code.FIELD_NON_EXIST;
import static com.tracelink.wv.client.exception.WvWriteException.Code.OPTIMISTIC_LOCK;

public class HazelcastTestDatabase extends AbstractVerticle implements WorldviewDatabase {

    protected final Logger logger = LoggerFactory.getLogger(HazelcastTestDatabase.class);

    private String dbName;
    private HazelcastUtils hazelcastUtils;

    public HazelcastTestDatabase(String dbName, HazelcastUtils hazelcastUtils) {
        this.dbName = dbName;
        this.hazelcastUtils = hazelcastUtils;
    }

    @Override
    public Single<Try<WriteResult>> insertOne(String json, WriteContext context){
        return generatePKIfNotPresent(unmarshal(json))
                .flatMap(pair -> hazelcastUtils.keyAlreadyExistInDB(dbName, pair))
                .flatMap(this::checkKeyExists)
                .map(pair -> insertIntoDb(dbName, pair.getLeft(), pair.getRight()))
                .getOrElseGet(e -> Single.just(Try.failure(e)));
    }

    @Override
    public Single<Try<ReadResult>> getOne(String id, ReadContext context){
        return hazelcastUtils.keyAlreadyExistInDB(dbName, Pair.of(id, null))
                .flatMap(x -> checkKeyNonExists(Pair.of(x.getLeft().getLeft(), x.getRight())))
                .map(x -> retrieveFromDb(dbName, id))
                .getOrElseGet(e -> Single.just(Try.failure(e)));
    }

    @Override
    public Single<Try<WriteResult>> saveOne(String json, WriteContext context) {
        return Single.error(new UnsupportedOperationException("Api not support yet."));
    }

    @Override
    public Single<Try<DeleteResult>> deleteOne(String id, WriteContext context) {
        return Single.error(new UnsupportedOperationException("Api not support yet."));
    }

    @Override
    public Single<Try<WriteResult>> insertMany(List<String> jsons, WriteContext context) {
        return Single.error(new UnsupportedOperationException("Api not support yet"));
    }

    @Override
    public Single<Try<WorldviewBatchWriteResult>> saveMany(WorldviewWriteBatch worldviewWriteBatch, WriteContext writeContext) {
        return Single.error(new UnsupportedOperationException("Api not support yet"));
    }

    @Override
    public Single<Try<ReadResult>> getMany(List<String> ids, ReadContext context) {
        return Single.error(new UnsupportedOperationException("API not support yet."));
    }

    @Override
    public Single<Try<ReadResult>> query(Query query, ReadContext context) {
        return Single.error(new UnsupportedOperationException("API not support yet."));
    }

    @Override
    public Single<Try<ReadResult>> scan(@Nullable String s, int i, ReadContext context) {
        return Single.error(new UnsupportedOperationException("API not support yet."));
    }

    @Override
    public Single<Try<WriteResult>> insertSchema(List<String> schemas, WriteContext context) {
        return Single.error(new UnsupportedOperationException("API not support yet."));
    }

    @Override
    public Single<Try<List<String>>> listSchema() {
        return Single.error(new UnsupportedOperationException("API not support yet."));
    }

    @Override
    public Single<Try<String>> getSchema(String schemaId, int version) {
        return Single.error(new UnsupportedOperationException("API not support yet."));
    }

    private JsonObject unmarshal(String json) {
        return JsonObject.mapFrom(Json.decodeValue(json, Map.class));
    }

    private String marshal(JsonObject jsonObject) {
        return Json.encode(jsonObject);
    }

    private Try<String> getSchemaId(JsonObject jsonObject) {
        return Try.ofNullable(jsonObject.getString("schemaId"))
                .mapException(e -> new WvWriteException(FIELD_NON_EXIST, "Schema ID not found in payload."));
    }

    private Try<Integer> getSchemaVersion(JsonObject jsonObject) {
        return Try.ofNullable(jsonObject.getInteger("schemaVersion"))
                .mapException(e -> new WvWriteException(FIELD_NON_EXIST, "Schema Version not found in payload."));
    }

    private Try<Pair<String, Integer>> getSchemaIdAndVersion(JsonObject jsonObject) {
        var schemaIdTry = getSchemaId(jsonObject);
        var verTry = getSchemaVersion(jsonObject);

        if (schemaIdTry.isFailure() && verTry.isFailure()) {
            schemaIdTry = Try.failure(new WvWriteException(FIELD_NON_EXIST,
                    "Schema ID and Schema Version not found in payload."));
        }

        return schemaIdTry
                .flatMap(schemaId -> verTry.map(ver -> Pair.of(schemaId, ver)));
    }

    private Pair<String, String> composeSchemaIdWithId(JsonObject jsonObject, String schemaID) {
        var output = Try.ofNullable(jsonObject.getString("id"))
                .getOrElseGet(e -> {
                    jsonObject.put("id", UUID.randomUUID().toString());
                    return jsonObject.getString("id");
                });
        return Pair.of(schemaID.concat("#" + output), marshal(jsonObject));
    }

    private Try<Pair<String, String>> generatePKIfNotPresent(JsonObject jsonObject){
        return getSchemaIdAndVersion(jsonObject)
                .map(schema -> composeSchemaIdWithId(jsonObject, schema.getLeft()));
    }

    private Try<Pair<String, String>> checkKeyExists(Pair<Pair<String, String>, Boolean> pair) {
        if (pair.getRight()) {
            logger.error("PK already exist in DB.");
            return Try.failure(new WvWriteException(OPTIMISTIC_LOCK, "PK already exist in DB."));
        }
        return Try.success(pair.getLeft());
    }

    private Try<Void> checkKeyNonExists(Pair<String, Boolean> pair) {
        if (!pair.getRight()) {
            logger.error("PK does not exist in DB.");
            return Try.failure(new WvReadException(RECORD_NOT_FOUND, "PK does not exist in DB."));
        }
        return Try.success(null);
    }

    private Try<WriteResult> convertHzResultToWriteResult(final Object obj, final String id) {
        return Try.ofNullable(obj)
                .map(String.class::cast)
                .map(result -> WriteResultEntry.builder()
                        .withPrimaryKey(id)
                        .withPayload(result)
                        .build()
                )
                .map(writeResultEntry -> WriteResult.builder()
                        .withEntry(writeResultEntry).build()
                );
    }

    private Single<Try<WriteResult>> insertIntoDb(String dbName, String id, String json) {
        return hazelcastUtils.insertInDB(dbName, id, json)
                .map(HazelcastUtils::fromFuture)
                .getOrElseGet(Single::error)
                .map(res -> convertHzResultToWriteResult(res, id));
    }

    private Try<ReadResult> convertHzResultToReadResult(Object obj) {
        return Try.ofNullable(obj)
                .map(String.class::cast)
                .map(result -> new ReadResult.Builder().addDocument(result).build());
    }

    private Single<Try<ReadResult>> retrieveFromDb(String dbName, String id) {
        return hazelcastUtils.retrieveFromDB(dbName, id)
                .map(HazelcastUtils::fromFuture)
                .getOrElseGet(Single::error)
                .map(this::convertHzResultToReadResult);
    }

}
