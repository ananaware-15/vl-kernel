package com.tracelink.dnp.sdk.context.worldview.rx;

import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.api.context.rx.DnpContextRx;
import com.tracelink.dnp.api.context.worldview.rx.LakehouseClientRx;
import com.tracelink.dnp.api.context.worldview.lakehouse.BulkItemResponse;
import com.tracelink.dnp.api.context.worldview.lakehouse.BulkResponse;
import com.tracelink.dnp.api.context.worldview.tldb.context.ReadContext;
import com.tracelink.dnp.api.context.worldview.tldb.context.WriteContext;
import com.tracelink.dnp.api.context.worldview.tldb.query.Query;
import com.tracelink.dnp.api.exceptions.NotFoundException;
import com.tracelink.wv.client.lakehouse.LakehouseQueryUtils;
import com.tracelink.wv.client.lakehouse.LakehouseViewRewrite;
import com.tracelink.wv.utils.common.schema.Schema;
import com.tracelink.wv.utils.model.lakehouse.LakehouseModelMeta;
import com.tracelink.wv.utils.model.lakehouse.LakehouseModelMetaHelper;
import io.reactivex.Completable;
import io.reactivex.Maybe;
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
import java.util.Objects;
import java.util.stream.Collectors;

import static com.tracelink.wv.client.lakehouse.LakehouseQueryUtils.buildInnerQueryFromBaseModel;
import static com.tracelink.wv.utils.common.lakehouse.LakehouseUtils.executeDirect;
import static com.tracelink.wv.utils.common.lakehouse.util.LakehouseSchemaUtils.getDDLForDb;
import static com.tracelink.wv.utils.common.lakehouse.util.LakehouseSchemaUtils.getObjectTypeMetadata;
import static java.util.concurrent.TimeUnit.MILLISECONDS;

// TODO - Create and Use Write and Read contexts
public class LakehouseClientRxImpl implements LakehouseClientRx {

    private static final String DISTRIBUTED_LOCK_NAME = "LAKEHOUSE_DDL_LOCK";
    private static final long DEFAULT_WAIT_TIME = 5000L;
    private static final long LOCK_LEASE_TIME_IN_MS = 30000L;
    private static final String OP_CREATE = "create";
    private static final String OP_UPDATE = "update";
    private static final String OP_DELETE = "delete";
    private static final String OP_GET = "get";
    private static final String OP_DROP_TABLE = "drop-table";
    private static final String META_DB = "lakehouse_meta";
    private static final String META_TABLE = "model_meta";
    private static final String MODEL_NAME_COLUMN = "model_name";
    private static final String OP_QUERY = "query";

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

    private String escapeSqlLiteral(String value) {
        if (value == null) {
            return "";
        }
        return value
                .replace("\\", "\\\\")
                .replace("'", "''");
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
    public Single<BulkResponse> dropTable(String payload, WriteContext writeContext) {
        long start = System.currentTimeMillis();
        List<BulkItemResponse> items = new ArrayList<>();

        try {
            JsonObject json = parse(payload);
            final String database = json.getString("database");
            final String table = json.getString("tableName");

            if (table == null || !table.toLowerCase().startsWith("test")) {
                throw new IllegalArgumentException("Drop table is allowed only for table names starting with 'test'");
            }

            String itemId = json.containsKey("id")
                    ? id(json)
                    : database + "." + table;
            logger.debug(() -> "Validated dropTable request. database=" + database
                    + ", table=" + table + ", itemId=" + itemId);
            String selectModelNamesSql = "SELECT " + MODEL_NAME_COLUMN
                    + " FROM " + META_DB + "." + META_TABLE
                    + " WHERE db_name = '" + escapeSqlLiteral(database) + "'"
                    + " AND table_name = '" + escapeSqlLiteral(table) + "';";

            String deleteMetadataSql = "DELETE FROM " + META_DB + "." + META_TABLE
                    + " WHERE db_name = '" + escapeSqlLiteral(database) + "'"
                    + " AND table_name = '" + escapeSqlLiteral(table) + "';";

            String dropTableSql = "DROP TABLE `" + database + "`.`" + table + "`;";

            logger.debug(() -> "Starting dropTable flow. database=" + database
                    + ", table=" + table + ", itemId=" + itemId);
            return executeDirect(dropTableSql, true)
                    .doOnSuccess(dropResponse -> logger.debug(() ->
                            "Dropped physical table successfully. database=" + database
                                    + ", table=" + table
                                    + ", affectedRows=" + dropResponse.rowCount()))
                    .flatMap(dropResponse -> executeDirect(selectModelNamesSql, true)
                            .doOnSuccess(selectResponse -> logger.debug(() ->
                                    "Queried model_meta entries post-drop. matchedRows="
                                            + selectResponse.rowCount()
                                            + ", database=" + database
                                            + ", table=" + table))
                            .map(this::extractModelNames)
                            .doOnSuccess(modelNames -> logger.debug(() ->
                                    "Resolved model names for cache invalidation. count="
                                            + modelNames.size()))
                            .flatMap(modelNames -> executeDirect(deleteMetadataSql, true)
                                    .doOnSuccess(deleteResponse -> logger.debug(() ->
                                            "Deleted model_meta entries. affectedRows="
                                                    + deleteResponse.rowCount()
                                                    + ", database=" + database
                                                    + ", table=" + table))
                                    .map(ignore -> {
                                        if (modelNames.isEmpty()) {
                                            logger.debug(() -> "No model names found for cache invalidation. "
                                                    + "database=" + database + ", table=" + table);
                                        } else {
                                            logger.debug(() -> "Invalidating cache for "
                                                    + modelNames.size() + " model name(s)");
                                            LakehouseModelMetaHelper.invalidateCachedModels(modelNames);
                                            logger.debug(() -> "Cache invalidation completed for database="
                                                    + database + ", table=" + table);
                                        }
                                        return dropResponse;
                                    })))
                    .map(dropResponse -> {
                        items.add(
                                BulkItemResponse.builder()
                                        .id(itemId)
                                        .operation(OP_DROP_TABLE)
                                        .affectedRows(dropResponse.rowCount())
                                        .build()
                        );
                        long took = System.currentTimeMillis() - start;
                        logger.info("dropTable flow completed. database={}, table={}, tookInMillis={}",
                                database, table, took);
                        return new BulkResponse(items, took);
                    })
                    .onErrorResumeNext(error -> {
                        if (isTableNotFoundError(error)) {
                            String failureMessage = "Table '" + database + "." + table
                                    + "' does not exist.";
                            logger.warn("Drop table failed because table is missing. database={}, table={}",
                                    database, table);
                            return Single.just(buildDropTableFailureResponse(
                                    items,
                                    itemId,
                                    failureMessage,
                                    start));
                        }
                        return Single.error(error);
                    });
        } catch (Exception ex) {
            logger.error("dropTable flow failed. error={}", ex.getMessage());
            items.add(BulkItemResponse.builder()
                    .id("drop-table")
                    .operation(OP_DROP_TABLE)
                    .failureMessage(ex.getMessage())
                    .build());

            return Single.just(new BulkResponse(items, System.currentTimeMillis() - start));
        }
    }

    private boolean isTableNotFoundError(Throwable error) {
        if (error == null) {
            return false;
        }
        String message = error.getMessage();
        if ((message == null || message.isBlank()) && error.getCause() != null) {
            message = error.getCause().getMessage();
        }
        if (message == null || message.isBlank()) {
            return false;
        }
        String normalized = message.toLowerCase(java.util.Locale.ENGLISH);
        return normalized.contains("unknown table")
                || normalized.contains("does not exist")
                || normalized.contains("doesn't exist");
    }

    private BulkResponse buildDropTableFailureResponse(
            List<BulkItemResponse> items,
            String itemId,
            String failureMessage,
            long start) {
        items.add(BulkItemResponse.builder()
                .id(itemId)
                .operation(OP_DROP_TABLE)
                .failureMessage(failureMessage)
                .build());
        return new BulkResponse(items, System.currentTimeMillis() - start);
    }

    @Override
    public Single<BulkResponse> queryRecords(Query query, ReadContext context) {
        long start = System.currentTimeMillis();
        List<BulkItemResponse> items = new ArrayList<>();

        return Single.fromCallable(() -> LakehouseQueryUtils.extractSingleLuceneFtsTerm(query).getSchemaId())
                .flatMapMaybe(schemaId -> {
                    if (schemaId == null || schemaId.isBlank()) {
                        return Maybe.error(new IllegalArgumentException("Missing schemaId in query term"));
                    }
                    return getObjectTypeMetadata(schemaId, logger);
                })
                .map(metadata -> {
                    String luceneFilter = LakehouseQueryUtils.extractLuceneFilter(query);
                    if (LakehouseQueryUtils.containsSubtypeFilter(luceneFilter)) {
                        throw new UnsupportedOperationException("Subtype lakehouse query is not implemented yet");
                    }
                    String innerQuery = buildInnerQueryFromBaseModel(metadata);
                    return new LakehouseViewRewrite(innerQuery, metadata).getSelectStatement(query);
                })
                .flatMapSingle(sql -> {
                    logger.debug("Lakehouse query SQL -> {}", sql);
                    return executeDirect(sql, false);
                })
                .map(rowSet -> {
                    List<Map<String, Object>> results = rowSetToList(rowSet);

                    items.add(
                            BulkItemResponse.builder()
                                    .operation(OP_QUERY)
                                    .affectedRows(results.size())
                                    .returnedResults(results)
                                    .build()
                    );

                    return new BulkResponse(items, System.currentTimeMillis() - start);
                })
                .onErrorReturn(ex -> failedQueryResponse(items, start, ex.getMessage()));
    }

    private BulkResponse failedQueryResponse(
            List<BulkItemResponse> items,
            long start,
            String message) {

        items.add(
                BulkItemResponse.builder()
                        .operation(OP_QUERY)
                        .failureMessage(message)
                        .build()
        );
        return new BulkResponse(items, System.currentTimeMillis() - start);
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

    private List<String> extractModelNames(RowSet<Row> rowSet) {
        List<String> modelNames = new ArrayList<>();
        for (Row row : rowSet) {
            String modelName = row.getString(MODEL_NAME_COLUMN);
            if (modelName != null && !modelName.trim().isEmpty()) {
                modelNames.add(modelName);
            }
        }
        return modelNames;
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
        String modelName = lakehouseModelMeta.getModelName();
        return LakehouseModelMetaHelper.getModel(modelName, logger)
                .flatMapSingle(priorModelMeta -> {
                    logger.debug(() -> "prior model found for : " + modelName
                                    + " model_defn is : " + priorModelMeta.getModelDefinition());
                    if (Objects.equals(priorModelMeta, lakehouseModelMeta)) {
                        logger.info("No changes in the model/schema, table creation not required for : {}", modelName);
                        return Single.just(true);
                    }
                    return acquireLockAndApplyDdl(lakehouseModelMeta, priorModelMeta);
                })
                .onErrorResumeNext(throwable -> {
                    if (throwable instanceof NotFoundException) {
                        logger.warn("Prior model does not exist for {}, proceeding with ddl apply", modelName);
                        return acquireLockAndApplyDdl(lakehouseModelMeta, null);
                    }
                    logger.error("Failed to fetch prior model for : " + modelName
                            + ", needs reloading of schemas after restart", throwable);
                    return Single.error(throwable);
                });
    }

    private Single<Boolean> acquireLockAndApplyDdl(LakehouseModelMeta newModelMeta, LakehouseModelMeta priorModelMeta) {
        return dnpContextRx.synchronization()
                .lock(DISTRIBUTED_LOCK_NAME + newModelMeta.getDbName() + newModelMeta.getModelName())
                .tryAcquire(DEFAULT_WAIT_TIME, LOCK_LEASE_TIME_IN_MS, MILLISECONDS)
                .onErrorResumeNext(throwable -> {
                    logger.warn("Failed to acquire lock for create table : {}", throwable.getMessage());
                    //if the 2 pods try to acquire lock at the same time of them might fail
                    //error logging needed ??
                    return Single.error(throwable);
                })
                .flatMap(ignored -> {
                            logger.info("Lock acquired now will create table for :{} ", newModelMeta.getModelName());
                            return LakehouseModelMetaHelper.applyDdl(newModelMeta, priorModelMeta,
                                    Collections.emptyList(), logger);
                }
                )
                .doOnError(th -> logger.error("Failed to create table " + newModelMeta.getTableName() + " for schema:"
                        + newModelMeta.getModelName(), th))
                .doOnSuccess(v -> logger.info("Table created for schema:{}, dbName:{}, tableName:{}",
                        newModelMeta.getModelName(), newModelMeta.getDbName(), newModelMeta.getTableName()))
                .map(rowsImpacted -> rowsImpacted.rowCount() > 0);
    }

}
