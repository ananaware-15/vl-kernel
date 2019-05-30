package com.tracelink.tde.sdk.database.worldview.util;

import com.tracelink.dnp.utils.functional.Try;
import com.tracelink.wv.client.api.WorldviewDatabase;
import com.tracelink.wv.client.exception.WvReadException;
import com.tracelink.wv.client.exception.WvWriteException;
import com.tracelink.wv.client.impl.hazelcast.HazelcastUtils;
import com.tracelink.wv.client.misc.WriteBatch;
import com.tracelink.wv.client.result.ReadResult;
import com.tracelink.wv.client.result.WriteResult;
import com.tracelink.wv.client.result.WriteResultEntry;
import com.tracelink.wv.common.model.context.ReadContext;
import com.tracelink.wv.common.model.context.WriteContext;
import com.tracelink.wv.common.query.Query;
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
    public Try<Single<WriteResult>> insertOne(String json, WriteContext context){
        return generatePKIfNotPresent(unmarshal(json))
                .flatMap(pair -> hazelcastUtils.keyAlreadyExistInDB(dbName, pair))
                .flatMap(this::checkKeyExists)
                .flatMap(pair -> hazelcastUtils.insertInDB(dbName, pair.getLeft(), pair.getRight())
                        .map( asyncGet -> Single.fromFuture(asyncGet)
                                .map(x -> WriteResult
                                        .builder()
                                        .withEntry(WriteResultEntry
                                                .builder()
                                                .withPk(pair.getLeft())
                                                .withPayload((String) x)
                                                .build())
                                        .build())));
    }

    @Override
    public Try<Single<WriteResult>> saveOne(String json, WriteContext context) {
        return Try.failure(new UnsupportedOperationException("Api not support yet."));
    }

    @Override
    public Try<Single<WriteResult>> deleteOne(String id, WriteContext context) {
        return Try.failure(new UnsupportedOperationException("Api not support yet."));
    }

    @Override
    public Try<Single<WriteResult>> saveMany(WriteBatch writeBatch, WriteContext context) {
        return Try.failure(new UnsupportedOperationException("Api not support yet."));
    }

    @Override
    public Try<Single<ReadResult>> getOne(String id, ReadContext context){
        return hazelcastUtils.keyAlreadyExistInDB(dbName, Pair.of(id, null))
                .flatMap(x -> checkKeyNonExists(Pair.of(x.getLeft().getLeft(), x.getRight())))
                .flatMap( x -> hazelcastUtils.retrieveFromDB(dbName, id)
                        .map(asyncGet -> Single.fromFuture(asyncGet)
                                .map(get -> new ReadResult().withDocument((String) get))));
    }

    @Override
    public Try<Single<ReadResult>> getMany(List<String> ids, ReadContext context) {
        return Try.failure(new UnsupportedOperationException("API not support yet."));
    }

    @Override
    public Try<Single<ReadResult>> query(Query query, ReadContext context) {
        return Try.failure(new UnsupportedOperationException("API not support yet."));
    }

    @Override
    public Try<Single<ReadResult>> scan(@Nullable String s, int i) {
        return Try.failure(new UnsupportedOperationException("API not support yet."));
    }

    @Override
    public Try<Single<ReadResult>> insertSchema(List<String> schemas) {
        return Try.failure(new UnsupportedOperationException("API not support yet."));
    }

    @Override
    public Try<Single<List<String>>> listSchema() {
        return Try.failure(new UnsupportedOperationException("API not support yet."));
    }

    @Override
    public Try<Single<String>> getSchema(String schemaId, int version) {
        return Try.failure(new UnsupportedOperationException("API not support yet."));
    }

    private JsonObject unmarshal(String json) {
        return JsonObject.mapFrom(Json.decodeValue(json, Map.class));
    }

    private String marshal(JsonObject jsonObject) {
        return Json.encode(jsonObject);
    }

    private Try<String> getSchemaId(JsonObject jsonObject) {
        var output = Try.ofNullable(jsonObject.getString("schemaId"));

        if (output.isFailure()) {
            output = Try.failure(new WvWriteException(FIELD_NON_EXIST, "Schema ID not found in payload."));
        }

        return output;
    }

    private Try<Integer> getSchemaVersion(JsonObject jsonObject) {
        var output = Try.ofNullable(jsonObject.getInteger("schemaVersion"));

        if (output.isFailure()) {
            output = Try.failure(new WvWriteException(FIELD_NON_EXIST,
                    "Schema Version not found in payload."));
        }

        return output;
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
}
