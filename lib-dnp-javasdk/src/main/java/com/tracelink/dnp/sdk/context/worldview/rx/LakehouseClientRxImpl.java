package com.tracelink.dnp.sdk.context.worldview.rx;

import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.api.context.rx.DnpContextRx;
import com.tracelink.dnp.api.context.worldview.rx.LakehouseClientRx;
import com.tracelink.dnp.api.context.worldview.lakehouse.BulkItemResponse;
import com.tracelink.dnp.api.context.worldview.lakehouse.BulkResponse;
import com.tracelink.dnp.api.context.worldview.tldb.context.ReadContext;
import com.tracelink.dnp.api.context.worldview.tldb.context.WriteContext;
import com.tracelink.dnp.api.context.worldview.tldb.query.Query;
import com.tracelink.dnp.api.context.worldview.tldb.query.Term;
import com.tracelink.dnp.api.exceptions.BadRequestException;
import com.tracelink.dnp.sdk.context.worldview.utils.LuceneFilterConversion;
import com.tracelink.wv.utils.common.lakehouse.util.LakehouseSchemaUtils;
import com.tracelink.wv.utils.common.schema.Schema;
import com.tracelink.wv.utils.model.lakehouse.LakehouseDefinition;
import com.tracelink.wv.utils.model.lakehouse.LakehouseField;
import com.tracelink.wv.utils.model.lakehouse.LakehouseModelMeta;
import com.tracelink.wv.utils.model.lakehouse.LakehouseModelMetaHelper;
import io.reactivex.Completable;
import io.reactivex.Single;
import io.vertx.core.json.JsonArray;
import io.vertx.core.json.JsonObject;
import io.vertx.mysqlclient.MySQLPool;
import io.vertx.sqlclient.Row;
import io.vertx.sqlclient.RowSet;

import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.stream.Collectors;

import static com.tracelink.dnp.sdk.context.worldview.utils.LakehouseQueryUtils.buildFieldTypeMapFromLuceneFilter;
import static com.tracelink.wv.utils.common.lakehouse.LakehouseUtils.executeDirect;
import static com.tracelink.wv.utils.common.lakehouse.util.LakehouseSchemaUtils.getDDLForDb;
import static com.tracelink.wv.utils.common.lakehouse.util.LakehouseSchemaUtils.getObjectTypeMetadata;

// TODO - Create and Use Write and Read contexts
public class LakehouseClientRxImpl implements LakehouseClientRx {

    private static final String OP_CREATE = "create";
    private static final String OP_UPDATE = "update";
    private static final String OP_DELETE = "delete";
    private static final String OP_GET = "get";

    /* ===== Lakehouse safe limits ===== */
    private static final int MAX_BATCH_ROWS = 10_000;
    private static final int MAX_RECORD_BYTES = 1 * 1024 * 1024;
    private static final int MAX_BATCH_BYTES = 50 * 1024 * 1024;

    private final MySQLPool mysqlPool;
    private final ContextLogger logger;
    private final DnpContextRx dnpContextRx;

    public LakehouseClientRxImpl(MySQLPool pool, DnpContextRx dnpContextRx) {
        this.mysqlPool = pool;
        this.dnpContextRx = dnpContextRx;
        this.logger = dnpContextRx.log();
    }

    /* =======================
       Helpers
       ======================= */

    private JsonObject parse(String payload) {
        if (payload == null || payload.isBlank()) {
            throw new IllegalArgumentException("Payload cannot be empty");
        }
        return new JsonObject(payload);
    }

    private String table(JsonObject json) {
        String table = json.getString("table");
        if (table == null || table.isBlank()) {
            throw new IllegalArgumentException("Missing table name");
        }
        return table;
    }

    private String database(JsonObject json) {
        String database = json.getString("database");
        if (database == null || database.isBlank()) {
            throw new IllegalArgumentException("Missing database name");
        }
        return database;
    }

    private String id(JsonObject json) {
        Object id = json.getValue("id");
        if (id == null) {
            throw new IllegalArgumentException("Missing id");
        }
        return id.toString();
    }

    private int recordSize(JsonObject json) {
        return json.encode()
                .getBytes(StandardCharsets.UTF_8)
                .length;
    }

    private void validateRecord(JsonObject json) {
        int size = recordSize(json);
        if (size > MAX_RECORD_BYTES) {
            throw new IllegalArgumentException(
                    "Record size exceeds limit: " + size + " bytes");
        }
    }

    private <T> List<List<T>> chunk(List<T> input) {
        List<List<T>> chunks = new ArrayList<>();
        for (int i = 0; i < input.size(); i += MAX_BATCH_ROWS) {
            chunks.add(
                    input.subList(
                            i,
                            Math.min(input.size(), i + MAX_BATCH_ROWS)));
        }
        return chunks;
    }

    /* =======================
       CREATE
       ======================= */

    @Override
    public Single<BulkResponse> createRecords(
            List<String> payload,
            WriteContext ctx) {

        long start = System.currentTimeMillis();
        List<BulkItemResponse> items = new ArrayList<>();

        if (payload == null || payload.isEmpty()) {
            return Single.just(new BulkResponse(items, 0));
        }

        try {
            List<JsonObject> jsons =
                    payload.stream()
                            .map(this::parse)
                            //.peek(this::validateRecord)
                            .collect(Collectors.toList());

            List<List<JsonObject>> batches = chunk(jsons);
            List<Completable> executions = new ArrayList<>();

            for (List<JsonObject> batch : batches) {

                String table = table(batch.get(0));
                String database = database(batch.get(0));
                List<String> ids = new ArrayList<>();
                List<Map<String, Object>> records = new ArrayList<>();

                int batchBytes = 0;
                for (JsonObject json : batch) {
                    ids.add(id(json));

                    JsonArray recordArray = json.getJsonArray("record");
                    if (recordArray == null || recordArray.isEmpty()) {
                        throw new IllegalArgumentException("record must be a non-empty array");
                    }

                    for (Object o : recordArray) {
                        if (!(o instanceof JsonObject)) {
                            throw new IllegalArgumentException("Each record must be a JsonObject");
                        }
                        records.add(((JsonObject) o).getMap());
                    }
                    batchBytes += recordSize(json);
                }

//                if (batchBytes > MAX_BATCH_BYTES) {
//                    throw new IllegalArgumentException(
//                            "Batch exceeds max size: " + batchBytes + " bytes");
//                }

                logger.info("Batch Bytes -> {}", batchBytes);

                List<String> columns =
                        new ArrayList<>(records.get(0).keySet());

                String valuesClause =
                        records.stream()
                                .map(r ->
                                        "(" + columns.stream()
                                                .map(c ->
                                                        formatValue(r.get(c)))
                                                .collect(Collectors.joining(","))
                                                + ")")
                                .collect(Collectors.joining(","));

                logger.info("Logging tableName - {}, columns - {}, values - {}", table, columns, valuesClause);

                String sql =
                        "INSERT INTO " + database + "." + table
                                + " (" + String.join(",", columns) + ") VALUES "
                                + valuesClause;

                executions.add(
                        executeDirect(sql, false)
                                .doOnSuccess(v ->
                                        ids.forEach(rid ->
                                                items.add(
                                                        BulkItemResponse.builder()
                                                                .id(rid)
                                                                .operation(OP_CREATE)
                                                                .affectedRows(v.rowCount())
                                                                .build())))
                                .ignoreElement());
            }

            return Completable.merge(executions)
                    .andThen(Single.fromCallable(() ->
                            new BulkResponse(
                                    items,
                                    System.currentTimeMillis() - start
                            )));

        } catch (Exception ex) {
            logger.error("Exception while creating records in LakehouseDB - {}", ex);
            payload.forEach(p -> {
                JsonObject json = parse(p);
                items.add(
                        BulkItemResponse.builder()
                                .id(id(json))
                                .operation(OP_CREATE)
                                .failureMessage(ex.getMessage())
                                .build());
            });
            return Single.just(
                    new BulkResponse(
                            items,
                            System.currentTimeMillis() - start));
        }
    }

    @Override
    public Completable publishCreateRecords(
            List<String> payload,
            WriteContext writeContext) {

        return Completable.error(new UnsupportedOperationException("publishCreateRecords is not implemented yet."));
    }

    /* =======================
       UPDATE / DELETE
       ======================= */

    @Override
    public Single<BulkResponse> updateRecords(
            List<String> payload,
            WriteContext ctx) {

        return modify(payload, OP_UPDATE);
    }

    @Override
    public Completable publishUpdateRecords(
            List<String> payload,
            WriteContext writeContext) {

        return Completable.error(new UnsupportedOperationException("publishUpdateRecords is not implemented yet."));
    }

    @Override
    public Single<BulkResponse> deleteRecords(
            List<String> payload,
            WriteContext ctx) {

        return modify(payload, OP_DELETE);
    }

    @Override
    public Completable publishDeleteRecords(
            List<String> payload,
            WriteContext writeContext) {

        return Completable.error(new UnsupportedOperationException("publishDeleteRecords is not implemented yet."));
    }

    @Override
    public Single<BulkResponse> getRecords(List<String> payload, ReadContext readContext) {
        long start = System.currentTimeMillis();
        List<BulkItemResponse> items = new ArrayList<>();

        if (payload == null || payload.isEmpty()) {
            return Single.just(new BulkResponse(items, 0));
        }

        try {
            if (payload.size() > MAX_BATCH_ROWS) {
                throw new IllegalArgumentException(
                        "Batch size exceeds limit: " + payload.size());
            }

            int batchBytes = 0;
            for (String p : payload) {
                JsonObject json = parse(p);
                validateRecord(json);
                batchBytes += recordSize(json);
            }

            if (batchBytes > MAX_BATCH_BYTES) {
                throw new IllegalArgumentException(
                        "Batch byte size exceeds limit: " + batchBytes);
            }

            List<Completable> executions = new ArrayList<>();

            for (String p : payload) {
                JsonObject json = parse(p);

                String table = table(json);
                String database = database(json);

                String whereClause =
                        json.getJsonObject("where")
                                .getMap()
                                .entrySet()
                                .stream()
                                .map(e -> {
                                    String column = e.getKey();
                                    Object value = e.getValue();

                                    if (value == null) {
                                        return column + " IS NULL";
                                    }

                                    if (value instanceof List<?>) {
                                        List<?> list = (List<?>) value;

                                        if (list.isEmpty()) {
                                            throw new IllegalArgumentException(
                                                    "IN clause list cannot be empty for column: " + column
                                            );
                                        }

                                        String inValues = list.stream()
                                                .map(this::formatValue)
                                                .collect(Collectors.joining(","));

                                        return column + " IN (" + inValues + ")";
                                    }

                                    return column + " = " + formatValue(value);
                                })
                                .collect(Collectors.joining(" AND "));

                String sql = "SELECT * FROM " + database + "." + table + " WHERE " + whereClause;
                logger.info("Get query -> {}", sql);


                executions.add(
                        executeDirect(sql, false)
                                .doOnSuccess(rowSet -> {
                                    List<Map<String, Object>> results = rowSetToList(rowSet);
                                    items.add(
                                            BulkItemResponse.builder()
                                                    .id(id(json))
                                                    .operation(OP_GET)
                                                    .affectedRows(rowSet.rowCount())
                                                    .returnedResults(results)
                                                    .build()
                                    );
                                })
                                .ignoreElement()
                );
            }

            return Completable.merge(executions)
                    .andThen(Single.fromCallable(() ->
                            new BulkResponse(
                                    items,
                                    System.currentTimeMillis() - start
                            )));

        } catch (Exception ex) {
            payload.forEach(p -> {
                JsonObject json = parse(p);
                items.add(
                        BulkItemResponse.builder()
                                .id(id(json))
                                .operation(OP_GET)
                                .failureMessage(ex.getMessage())
                                .build());
            });
            return Single.just(
                    new BulkResponse(
                            items,
                            System.currentTimeMillis() - start));
        }
    }

    @Override
    public Completable publishGetRecords(List<String> payload, ReadContext readContext) {
        return Completable.error(new UnsupportedOperationException("publishGetRecords is not implemented yet."));
    }

    @Override
    public Single<BulkResponse> queryRecords(Query query, ReadContext context) {
        long start = System.currentTimeMillis();
        Term luceneTerm;
        try {
            luceneTerm = extractTerm(query);
        } catch (BadRequestException e) {
            throw new RuntimeException(e);
        }

        String luceneFilter = luceneTerm.getFtsInfo().getValue();

        List<BulkItemResponse> items = new ArrayList<>();
        String schemaId = "demo-motd:tlqeObservabilityCounter";

        //Single<LakehouseModelMeta> lakehouseModelMetaSingle = getObjectTypeMetadata(schemaId);
        Map<String, String> fieldTypesTemp = Map.of(
                "company", "string",
                "event_time", "string",
                "agent_id", "string"
        );

//        Single<String> sqlQuerySingle = lakehouseModelMetaSingle
//                .map(metadata -> {
//                    Map<String, String> fieldTypes = buildFieldTypeMapFromLuceneFilter(
//                            luceneFilter,
//                            metadata.getLakehouseDefinition().getFields()
//                    );
//                    String sqlClause = new LuceneFilterConversion(luceneFilter, fieldTypesTemp).getSqlClause();
//
//                    return "SELECT * FROM " +  "sample_db_name.raw_token_usage"
//                            + " WHERE " + sqlClause;
//                }); // will update this later once start using lakehouse metadata.

        Single<String> sqlQuerySingle = Single.fromCallable(() -> {
            String sqlClause = new LuceneFilterConversion(luceneFilter, fieldTypesTemp).getSqlClause();

            return "SELECT * FROM sample_db_name.raw_token_usage WHERE " + sqlClause;
        });

        return sqlQuerySingle.flatMap(sql -> executeDirect(sql, false)
                .map(rowSet -> {
                    List<Map<String, Object>> results = rowSetToList(rowSet);

                    items.add(
                            BulkItemResponse.builder()
                                    .id("query")
                                    .operation("query")
                                    .affectedRows(results.size())
                                    .returnedResults(results)
                                    .build()
                    );

                    return new BulkResponse(items, System.currentTimeMillis() - start);
                })
                .onErrorReturn(ex -> {
                    items.add(
                            BulkItemResponse.builder()
                                    .id("query")
                                    .operation("query")
                                    .failureMessage(ex.getMessage())
                                    .build()
                    );

                    return new BulkResponse(items, System.currentTimeMillis() - start);
                }));
    }

    private static Term extractTerm(Query query) throws BadRequestException {
        try {
            return (Term) query.getPredicates().get(0).getClauses().get(0);
        } catch (Exception e) {
            throw new BadRequestException("Invalid query structure. Failed to extract term from query.", e);
        }
    }

    private Single<BulkResponse> modify(
            List<String> payload,
            String op) {

        long start = System.currentTimeMillis();
        List<BulkItemResponse> items = new ArrayList<>();

        if (payload == null || payload.isEmpty()) {
            return Single.just(new BulkResponse(items, 0));
        }

        try {
            if (payload.size() > MAX_BATCH_ROWS) {
                throw new IllegalArgumentException(
                        "Batch size exceeds limit: " + payload.size());
            }

            int batchBytes = 0;
            for (String p : payload) {
                JsonObject json = parse(p);
                validateRecord(json);
                batchBytes += recordSize(json);
            }

            if (batchBytes > MAX_BATCH_BYTES) {
                throw new IllegalArgumentException(
                        "Batch byte size exceeds limit: " + batchBytes);
            }

            List<Completable> executions = new ArrayList<>();

            for (String p : payload) {
                JsonObject json = parse(p);

                String table = table(json);
                String database = database(json);

                String whereClause =
                        json.getJsonObject("where")
                                .getMap()
                                .entrySet()
                                .stream()
                                .map(e -> e.getKey() + "=" + formatValue(e.getValue()))
                                .collect(Collectors.joining(" AND "));

                String sql;

                if (OP_UPDATE.equals(op)) {
                    String setClause =
                            json.getJsonObject("updates")
                                    .getMap()
                                    .entrySet()
                                    .stream()
                                    .map(e -> e.getKey() + "=" + formatValue(e.getValue()))
                                    .collect(Collectors.joining(","));

                    sql = "UPDATE " + database + "." + table + " SET " + setClause + " WHERE " + whereClause;
                } else {
                    sql = "DELETE FROM " + database + "." + table + " WHERE " + whereClause;
                }

                executions.add(
                        executeDirect(sql, false)
                                .doOnSuccess(v ->
                                        items.add(
                                                BulkItemResponse.builder()
                                                        .id(id(json))
                                                        .operation(op)
                                                        .affectedRows(v.rowCount())
                                                        .build()))
                                .ignoreElement()
                );
            }

            return Completable.merge(executions)
                    .andThen(Single.fromCallable(() ->
                            new BulkResponse(
                                    items,
                                    System.currentTimeMillis() - start
                            )));

        } catch (Exception ex) {
            payload.forEach(p -> {
                JsonObject json = parse(p);
                items.add(
                        BulkItemResponse.builder()
                                .id(id(json))
                                .operation(op)
                                .failureMessage(ex.getMessage())
                                .build());
            });
            return Single.just(
                    new BulkResponse(
                            items,
                            System.currentTimeMillis() - start));
        }
    }

    private List<Map<String, Object>> rowSetToList(RowSet<Row> rowSet) {
        List<Map<String, Object>> results = new ArrayList<>();

        for (Row row : rowSet) {
            Map<String, Object> map = new HashMap<>();
            for (int i = 0; i < row.size(); i++) {
                Object value = row.getValue(i);
                if (value instanceof java.time.LocalDate || value instanceof java.time.LocalDateTime) {
                    value = value.toString();
                }
                map.put(row.getColumnName(i), value);
            }
            results.add(map);
        }
        return results;
    }

    private String formatValue(Object value) {
        if (value == null) {
            return "NULL";
        }
        if (value instanceof Number || value instanceof Boolean) {
            return value.toString();
        }
        if (value instanceof java.time.temporal.TemporalAccessor) {
            return "'" + value.toString() + "'";
        }
        return "'" + value.toString().replace("'", "''") + "'";
    }

    public Object clone(DnpContextRx context) {
        return new LakehouseClientRxImpl(this.mysqlPool, this.dnpContextRx);
    }

    public Single<Boolean> createDatabaseIfNotExist(Schema schema, String dbName, WriteContext context) {
        String ddlSqlForDbCreate = getDDLForDb(dbName);
        return executeDirect(ddlSqlForDbCreate, true)
                .doOnError(th -> logger.error("Failed to create db " + dbName + " for schema:"
                        + schema.getSchemaId(), th))
                .doOnSuccess(v -> logger.debug("Database {} created for schema:{}", dbName, schema.getSchemaId()))
                .map(rowsImpacted -> rowsImpacted.rowCount() > 0);
    }

    public Single<Boolean> createTableIfNotExists(Schema schema, String dbName, String tableName,
                                                  WriteContext context) {
        LakehouseModelMeta lakehouseModelMeta = new LakehouseModelMeta(schema);

        return LakehouseModelMetaHelper.applyDdl(lakehouseModelMeta, null, Collections.emptyList(), logger)
                .doOnError(th -> logger.error("Failed to create table " + tableName + " for schema:"
                        + schema.getSchemaId(), th))
                .doOnSuccess(v -> logger.debug("Table created for schema:{}, dbName:{}, tableName:{}",
                        schema.getSchemaId(), dbName, tableName))
                .map(rowsImpacted -> rowsImpacted.rowCount() > 0);
    }

}
