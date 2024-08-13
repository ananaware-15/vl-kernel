package com.tracelink.dnp.sdk.context.worldview.js.tldb;

import com.tracelink.dnp.api.context.worldview.rx.TLDBClientRx;
import com.tracelink.dnp.api.context.worldview.tldb.context.ReadContext;
import com.tracelink.dnp.api.context.worldview.tldb.context.WriteContext;
import com.tracelink.dnp.api.context.worldview.tldb.query.Query;
import com.tracelink.dnp.api.exceptions.BadRequestException;
import com.tracelink.dnp.polyglot.PolyglotInterop;
import com.tracelink.dnp.polyglot.js.Promise;
import com.tracelink.dnp.polyglot.docs.annotations.JsClass;
import com.tracelink.dnp.polyglot.docs.annotations.JsFunction;
import com.tracelink.dnp.polyglot.docs.annotations.JsParameter;
import com.tracelink.dnp.polyglot.docs.annotations.JsReturnType;
import com.tracelink.dnp.sdk.context.worldview.result.WorldviewDeleteResultImpl;
import com.tracelink.dnp.sdk.context.worldview.result.WorldviewReadResultImpl;
import com.tracelink.dnp.sdk.context.worldview.result.WorldviewWriteResultImpl;
import com.tracelink.dnp.utils.functional.Try;
import io.reactivex.Single;
import io.vertx.core.json.Json;
import io.vertx.core.json.JsonObject;
import org.apache.commons.lang3.tuple.Pair;
import org.graalvm.polyglot.HostAccess;
import org.graalvm.polyglot.Value;

import java.util.List;
import java.util.Set;

/**
 * The TLDB javascript client.
 */
@SuppressWarnings("unused")
@JsClass(displayName = "TLDBClient", description = "Client interface to TLDB")
public class TLDBClientJs {
    private final TLDBClientRx tldbClient;
    private final PolyglotInterop jsJava;

    /**
     * Initializes the TLDB javascript client.
     *
     * @param tldbClientRx - The Rx TLDB client.
     * @param jsJava       - The javascript promise transformer.
     */
    public TLDBClientJs(TLDBClientRx tldbClientRx, PolyglotInterop jsJava) {
        this.tldbClient = tldbClientRx;
        this.jsJava = jsJava;
    }

    /**
     * Creates the read context.
     *
     * @return - The read context.
     */
    @JsFunction(description = "Creates the TraceLink Database read context.",
            parameters = {},
            returnType = @JsReturnType(
                    type = TLDBReadContext.class,
                    description = "The TraceLink database read context instance."))
    @HostAccess.Export
    public Value createReadContext() {
        return Value.asValue(new TLDBReadContext());
    }

    /**
     * Creates the write context.
     *
     * @return - The write context.
     */
    @JsFunction(description = "Creates the TraceLink Database write context.",
            parameters = {},
            returnType = @JsReturnType(
                    type = TLDBWriteContext.class,
                    description = "The TraceLink database write context instance."))
    @HostAccess.Export
    public Value createWriteContext() {
        return Value.asValue(new TLDBWriteContext());
    }

    /**
     * Gets one document.
     *
     * @param value   - The value.
     * @param context - The read context.
     * @return - The read result.
     */
    @JsFunction(description = "Gets one document from TraceLink Database.",
            parameters = {
                    @JsParameter(
                            type = String.class,
                            name = "value",
                            description = "The value."
                    ),
                    @JsParameter(
                            type = TLDBReadContext.class,
                            name = "readContext",
                            description = "The TraceLink database read context."
                    )
            },
            returnType = @JsReturnType(
                    type = Promise.class,
                    genericType = WorldviewReadResultImpl.class,
                    description = "The TraceLink database read result."))
    @HostAccess.Export
    public Value getOne(String value, TLDBReadContext context) {
        var result = toInternalContextSafe(context)
                .flatMap(ctx -> tldbClient.getOne(value, ctx));
        return jsJava.toAsyncObject(result);
    }

    /**
     * Inserts one document.
     *
     * @param value   - The value.
     * @param context - The write context.
     * @return - The write result.
     */
    @JsFunction(description = "Inserts one document into TraceLink Database.",
            parameters = {
                    @JsParameter(
                            type = String.class,
                            name = "value",
                            description = "The value."
                    ),
                    @JsParameter(
                            type = TLDBWriteContext.class,
                            name = "writeContext",
                            description = "The TraceLink database write context."
                    )
            },
            returnType = @JsReturnType(
                    type = Promise.class,
                    genericType = WorldviewWriteResultImpl.class,
                    description = "The TraceLink database write result."))
    @HostAccess.Export
    public Value insertOne(String value, TLDBWriteContext context) {
        var result = toInternalContextSafe(context)
                .flatMap(ctx -> tldbClient.insertOne(value, ctx));
        return jsJava.toAsyncObject(result);
    }

    /**
     * Insert one record into LogicalDB. Allows the bypass of workflow-based operations if they are not required.
     *
     * @param json           a json represents data to be inserted
     * @param context        write request context
     * @param bypassWorkflow allows the bypass of workflow operations
     * @return The write result.
     */
    @JsFunction(description = "Insert one record into LogicalDB. Allows the bypass of workflow-based operations.",
            parameters = {
                    @JsParameter(
                            type = String.class,
                            name = "json",
                            description = "The record to be saved."
                    ),
                    @JsParameter(
                            type = TLDBWriteContext.class,
                            name = "writeContext",
                            description = "The TraceLink database write context."
                    ),
                    @JsParameter(
                            type = Boolean.class,
                            name = "bypassWorkflow",
                            description = "Bypass workflow operations"
                    )
            },
            returnType = @JsReturnType(
                    type = Promise.class,
                    genericType = WorldviewReadResultImpl.class,
                    description = "The TraceLink database read result."))
    @HostAccess.Export
    public Value insertOne(String json, TLDBWriteContext context, boolean bypassWorkflow) {
        var result = toInternalContextSafe(context)
                .flatMap(ctx -> tldbClient.insertOne(json, ctx, bypassWorkflow));
        return jsJava.toAsyncObject(result);
    }

    /**
     * Saves one document.
     *
     * @param value   - The value.
     * @param context - The write context.
     * @return - The write result.
     */
    @JsFunction(description = "Saves one document into TraceLink Database.",
            parameters = {
                    @JsParameter(
                            type = String.class,
                            name = "value",
                            description = "The value."
                    ),
                    @JsParameter(
                            type = TLDBWriteContext.class,
                            name = "writeContext",
                            description = "The TraceLink database write context."
                    )
            },
            returnType = @JsReturnType(
                    type = Promise.class,
                    genericType = WorldviewWriteResultImpl.class,
                    description = "The TraceLink database write result."))
    @HostAccess.Export
    public Value saveOne(String value, TLDBWriteContext context) {
        var result = toInternalContextSafe(context)
                .flatMap(ctx -> tldbClient.saveOne(value, ctx));
        return jsJava.toAsyncObject(result);
    }

    /**
     * Save one record into LogicalDB. Allows the bypass of workflow-based operations if they are not required.
     *
     * @param json           the record to be saved
     * @param context        write request context
     * @param bypassWorkflow set to true to ignore workflow-related calls if workflow isn't necessary
     * @return The write result.
     */
    @JsFunction(description = "Save one record into LogicalDB. Allows the bypass of workflow-based operations",
            parameters = {
                    @JsParameter(
                            type = String.class,
                            name = "json",
                            description = "The record to be saved."
                    ),
                    @JsParameter(
                            type = TLDBWriteContext.class,
                            name = "writeContext",
                            description = "The TraceLink database write context."
                    ),
                    @JsParameter(
                            type = Boolean.class,
                            name = "bypassWorkflow",
                            description = "Bypass workflow operations"
                    )
            },
            returnType = @JsReturnType(
                    type = Promise.class,
                    genericType = WorldviewWriteResultImpl.class,
                    description = "The TraceLink database write result."))
    @HostAccess.Export
    public Value saveOne(String json, TLDBWriteContext context, boolean bypassWorkflow) {
        var result = toInternalContextSafe(context)
                .flatMap(ctx -> tldbClient.saveOne(json, ctx, bypassWorkflow));
        return jsJava.toAsyncObject(result);
    }

    /**
     * Deletes one document.
     *
     * @param value   - The value.
     * @param context - The write context.
     * @return - The delete result.
     */
    @JsFunction(description = "Deletes one document from TraceLink Database.",
            parameters = {
                    @JsParameter(
                            type = String.class,
                            name = "value",
                            description = "The value."
                    ),
                    @JsParameter(
                            type = TLDBWriteContext.class,
                            name = "writeContext",
                            description = "The TraceLink database write context."
                    )
            },
            returnType = @JsReturnType(
                    type = Promise.class,
                    genericType = WorldviewDeleteResultImpl.class,
                    description = "The TraceLink database delete result."))
    @HostAccess.Export
    public Value deleteOne(String value, TLDBWriteContext context) {
        var result = toInternalContextSafe(context)
                .flatMap(ctx -> tldbClient.deleteOne(value, ctx));
        return jsJava.toAsyncObject(result);
    }

    /**
     * Gets one latest document.
     *
     * @param value   - The value.
     * @param context - The read context.
     * @return - The read result.
     */
    @JsFunction(description = "Gets one latest document from TraceLink Database.",
            parameters = {
                    @JsParameter(
                            type = String.class,
                            name = "value",
                            description = "The value."
                    ),
                    @JsParameter(
                            type = TLDBReadContext.class,
                            name = "readContext",
                            description = "The TraceLink database read context."
                    )
            },
            returnType = @JsReturnType(
                    type = Promise.class,
                    genericType = WorldviewReadResultImpl.class,
                    description = "The TraceLink database read result."))
    @HostAccess.Export
    public Value getOneLatest(String value, TLDBReadContext context) {
        var result = toInternalContextSafe(context)
                .flatMap(ctx -> tldbClient.getOneLatest(value, ctx));
        return jsJava.toAsyncObject(result);
    }

    /**
     * Scans the documents.
     *
     * @param value   - The value.
     * @param count   - The count.
     * @param context - The read context.
     * @return - The read result.
     */
    @JsFunction(description = "Scans documents from TraceLink Database.",
            parameters = {
                    @JsParameter(
                            type = String.class,
                            name = "value",
                            description = "The value."
                    ),
                    @JsParameter(
                            type = int.class,
                            name = "count",
                            description = "The count."
                    ),
                    @JsParameter(
                            type = TLDBReadContext.class,
                            name = "readContext",
                            description = "The TraceLink database read context."
                    )
            },
            returnType = @JsReturnType(
                    type = Promise.class,
                    genericType = WorldviewReadResultImpl.class,
                    description = "The TraceLink database read result."))
    @HostAccess.Export
    public Value scan(String value, int count, TLDBReadContext context) {
        var result = toInternalContextSafe(context)
                .flatMap(ctx -> tldbClient.scan(value, count, ctx));
        return jsJava.toAsyncObject(result);
    }

    /**
     * Scans the latest documents.
     *
     * @param value   - The value.
     * @param count   - The count.
     * @param context - The read context.
     * @return - The read result.
     */
    @JsFunction(description = "Scans latest documents from TraceLink Database.",
            parameters = {
                    @JsParameter(
                            type = String.class,
                            name = "value",
                            description = "The value."
                    ),
                    @JsParameter(
                            type = int.class,
                            name = "count",
                            description = "The count."
                    ),
                    @JsParameter(
                            type = TLDBReadContext.class,
                            name = "readContext",
                            description = "The TraceLink database read context."
                    )
            },
            returnType = @JsReturnType(
                    type = Promise.class,
                    genericType = WorldviewReadResultImpl.class,
                    description = "The TraceLink database read result."))
    @HostAccess.Export
    public Value scanLatest(String value, int count, TLDBReadContext context) {
        var result = toInternalContextSafe(context)
                .flatMap(ctx -> tldbClient.scanLatest(value, count, ctx));
        return jsJava.toAsyncObject(result);
    }

    /**
     * Queries the documents.
     *
     * @param query   - The query.
     * @param context - The read context.
     * @return - The read result.
     */
    @JsFunction(description = "Queries documents from TraceLink Database.",
            parameters = {
                    @JsParameter(
                            type = TLDBQuery.class,
                            name = "query",
                            description = "The query."
                    ),
                    @JsParameter(
                            type = TLDBReadContext.class,
                            name = "readContext",
                            description = "The TraceLink database read context."
                    )
            },
            returnType = @JsReturnType(
                    type = Promise.class,
                    genericType = WorldviewReadResultImpl.class,
                    description = "The TraceLink database read result."))
    @HostAccess.Export
    public Value query(JsonObject query, TLDBReadContext context) {
        var result = toTldbQuerySafe(query)
                .flatMap(qry -> toInternalContextSafe(context).map(ctx -> Pair.of(qry, ctx)))
                .flatMap(pair -> tldbClient.query(pair.getLeft(), pair.getRight()));

        return jsJava.toAsyncObject(result);
    }

    /**
     * Queries the latest documents.
     *
     * @param query   - The query.
     * @param context - The read context.
     * @return - The read result.
     */
    @JsFunction(description = "Queries latest documents from TraceLink Database.",
            parameters = {
                    @JsParameter(
                            type = TLDBQuery.class,
                            name = "query",
                            description = "The query."
                    ),
                    @JsParameter(
                            type = TLDBReadContext.class,
                            name = "readContext",
                            description = "The TraceLink database read context."
                    )
            },
            returnType = @JsReturnType(
                    type = Promise.class,
                    genericType = WorldviewReadResultImpl.class,
                    description = "The TraceLink database read result."))
    @HostAccess.Export
    public Value queryLatest(JsonObject query, TLDBReadContext context) {
        var result = toTldbQuerySafe(query)
                .flatMap(qry -> toInternalContextSafe(context).map(ctx -> Pair.of(qry, ctx)))
                .flatMap(pair -> tldbClient.queryLatest(pair.getLeft(), pair.getRight()));
        return jsJava.toAsyncObject(result);
    }

    /**
     * Gets many documents.
     *
     * @param keys    - The keys of the documents to get.
     * @param context - The read context.
     * @return - The read result.
     */
    @JsFunction(description = "Get many documents from TraceLink Database.",
            parameters = {
                    @JsParameter(
                            type = String.class,
                            isArray = true,
                            name = "keys",
                            description = "The keys of the documents to get."
                    ),
                    @JsParameter(
                            type = TLDBReadContext.class,
                            name = "readContext",
                            description = "The TraceLink database read context."
                    )
            },
            returnType = @JsReturnType(
                    type = Promise.class,
                    genericType = WorldviewReadResultImpl.class,
                    description = "The TraceLink database read result."))
    @HostAccess.Export
    public Value getMany(List<String> keys, TLDBReadContext context) {
        var result = toInternalContextSafe(context)
                .flatMap(ctx -> tldbClient.getMany(keys, ctx));
        return jsJava.toAsyncObject(result);
    }

    /**
     * Gets many latest documents.
     *
     * @param keys    - The keys of the documents to get.
     * @param context - The read context.
     * @return - The read result.
     */
    @JsFunction(description = "Get many latest documents from TraceLink Database.",
            parameters = {
                    @JsParameter(
                            type = String.class,
                            isArray = true,
                            name = "keys",
                            description = "The keys of the documents to get."
                    ),
                    @JsParameter(
                            type = TLDBReadContext.class,
                            name = "readContext",
                            description = "The TraceLink database read context."
                    )
            },
            returnType = @JsReturnType(
                    type = Promise.class,
                    genericType = WorldviewReadResultImpl.class,
                    description = "The TraceLink database read result."))
    @HostAccess.Export
    public Value getManyLatest(List<String> keys, TLDBReadContext context) {
        var result = toInternalContextSafe(context)
                .flatMap(ctx -> tldbClient.getManyLatest(keys, ctx));
        return jsJava.toAsyncObject(result);
    }

    /**
     * Inserts many documents.
     *
     * @param values  - The values.
     * @param context - The write context.
     * @return - The write result.
     */
    @JsFunction(description = "Inserts many documents into TraceLink Database.",
            parameters = {
                    @JsParameter(
                            type = String.class,
                            isArray = true,
                            name = "values",
                            description = "The documents to insert, in JSON string format."
                    ),
                    @JsParameter(
                            type = TLDBWriteContext.class,
                            name = "writeContext",
                            description = "The TraceLink database write context."
                    )
            },
            returnType = @JsReturnType(
                    type = Promise.class,
                    genericType = WorldviewWriteResultImpl.class,
                    description = "The TraceLink database write result."))
    @HostAccess.Export
    public Value insertMany(List<String> values, TLDBWriteContext context) {
        var result = toInternalContextSafe(context)
                .flatMap(ctx -> tldbClient.insertMany(values, ctx));
        return jsJava.toAsyncObject(result);
    }

    /**
     * Inserts many documents. Allows the bypass of workflow-based operations if they are not required.
     *
     * @param values  - The values.
     * @param context - The write context.
     * @param bypassWorkflow - Allows the bypass of workflow operations.
     * @return - The write result.
     */
    @JsFunction(description = "Inserts many documents into TraceLink Database. Allows "
            + "the bypass of workflow-based operations.",
            parameters = {
                    @JsParameter(
                            type = String.class,
                            isArray = true,
                            name = "values",
                            description = "The documents to insert, in JSON string format."
                    ),
                    @JsParameter(
                            type = TLDBWriteContext.class,
                            name = "writeContext",
                            description = "The TraceLink database write context."
                    ),
                    @JsParameter(
                            type = Boolean.class,
                            name = "bypassWorkflow",
                            description = "Bypass workflow operations."
                    )
            },
            returnType = @JsReturnType(
                    type = Promise.class,
                    genericType = WorldviewWriteResultImpl.class,
                    description = "The TraceLink database write result."))
    @HostAccess.Export
    public Value insertMany(List<String> values, TLDBWriteContext context, boolean bypassWorkflow) {
        var result = toInternalContextSafe(context)
                .flatMap(ctx -> tldbClient.insertMany(values, ctx, bypassWorkflow));
        return jsJava.toAsyncObject(result);
    }

    /**
     * Saves many documents.
     *
     * @param values  - The values.
     * @param context - The write context.
     * @return - The write result.
     */
    @JsFunction(description = "Saves many documents into TraceLink Database.",
            parameters = {
                    @JsParameter(
                            type = String.class,
                            isArray = true,
                            name = "values",
                            description = "The documents to save, in JSON string format."
                    ),
                    @JsParameter(
                            type = TLDBWriteContext.class,
                            name = "writeContext",
                            description = "The TraceLink database write context."
                    )
            },
            returnType = @JsReturnType(
                    type = Promise.class,
                    genericType = WorldviewWriteResultImpl.class,
                    description = "The TraceLink database write result."))
    @HostAccess.Export
    public Value saveMany(List<String> values, TLDBWriteContext context) {
        var result = toInternalContextSafe(context)
                .flatMap(ctx -> tldbClient.saveMany(values, ctx));
        return jsJava.toAsyncObject(result);
    }

    /**
     * Deletes many documents.
     *
     * @param keys    - The keys to delete.
     * @param context - The write context.
     * @return - The delete result.
     */
    @JsFunction(description = "Deletes many documents from TraceLink Database.",
            parameters = {
                    @JsParameter(
                            type = String.class,
                            isArray = true,
                            name = "keys",
                            description = "The keys to delete."
                    ),
                    @JsParameter(
                            type = TLDBWriteContext.class,
                            name = "writeContext",
                            description = "The TraceLink database write context."
                    )
            },
            returnType = @JsReturnType(
                    type = Promise.class,
                    genericType = WorldviewDeleteResultImpl.class,
                    description = "The TraceLink database delete result."))
    @HostAccess.Export
    public Value deleteMany(List<String> keys, TLDBWriteContext context) {
        var result = toInternalContextSafe(context)
                .flatMap(ctx -> tldbClient.deleteMany(keys, ctx));
        return jsJava.toAsyncObject(result);
    }

    /**
     * Batch write multiple documents.
     *
     * @param batch   - The batch.
     * @param context - The write context.
     * @return - The batch write result.
     */
    @JsFunction(description = "Batch write multiple documents into TraceLink Database.",
            parameters = {
                    @JsParameter(
                            type = TLDBWriteBatch.class,
                            name = "batch",
                            description = "The batch."
                    ),
                    @JsParameter(
                            type = TLDBWriteContext.class,
                            name = "writeContext",
                            description = "The TraceLink database write context."
                    )
            },
            returnType = @JsReturnType(
                    type = Promise.class,
                    genericType = WorldviewWriteResultImpl.class,
                    description = "The TraceLink database write result."))
    @HostAccess.Export
    public Value batchWrite(TLDBWriteBatch batch, TLDBWriteContext context) {
        var result = toInternalContextSafe(context)
                .flatMap(ctx -> tldbClient.batchWrite(batch.getWriteBatch(), ctx));
        return jsJava.toAsyncObject(result);
    }

    /**
     * Batch write multiple documents. Allows the bypass of workflow-based operations if they are not required.
     *
     * @param batch   - The batch.
     * @param context - The write context.
     * @param bypassWorkflow - Allows the bypass of workflow operations.
     * @return - The batch write result.
     */
    @JsFunction(description = "Batch write multiple documents into TraceLink Database. Allows the bypass of "
            + "workflow-based operations.",
            parameters = {
                    @JsParameter(
                            type = TLDBWriteBatch.class,
                            name = "batch",
                            description = "The batch."
                    ),
                    @JsParameter(
                            type = TLDBWriteContext.class,
                            name = "writeContext",
                            description = "The TraceLink database write context."
                    ),
                    @JsParameter(
                            type = Boolean.class,
                            name = "bypassWorkflow",
                            description = "Bypass workflow operations"
                    )
            },
            returnType = @JsReturnType(
                    type = Promise.class,
                    genericType = WorldviewWriteResultImpl.class,
                    description = "The TraceLink database write result."))
    @HostAccess.Export
    public Value batchWrite(TLDBWriteBatch batch, TLDBWriteContext context, boolean bypassWorkflow) {
        var result = toInternalContextSafe(context)
                .flatMap(ctx -> tldbClient.batchWrite(batch.getWriteBatch(), ctx, bypassWorkflow));
        return jsJava.toAsyncObject(result);
    }

    /**
     * Creates a write batch.
     *
     * @return - The write batch.
     */
    @JsFunction(description = "Creates a TraceLink Database write batch.",
            parameters = {},
            returnType = @JsReturnType(
                    type = TLDBWriteBatch.class,
                    description = "The TraceLink database write batch instance."))
    @HostAccess.Export
    public Value createWriteBatch() {
        var batch = new TLDBWriteBatch(this.tldbClient.createWriteBatch());
        return Value.asValue(batch);
    }

    /**
     * Get records with the id and schema ids from LogicalDB.
     *
     * @param id        id of the records that will be got.
     * @param schemaIds schema ids of the documents.
     * @param context   read request context
     * @return The read result.
     */
    @JsFunction(description = "Gets the record with the id and schema ids from LogicalDB.",
            parameters = {
                    @JsParameter(
                            type = String.class,
                            name = "id",
                            description = "The record Id."
                    ),
                    @JsParameter(
                            type = String.class,
                            isArray = true,
                            name = "schemaIds",
                            description = "Schema ids of the documents."
                    ),
                    @JsParameter(
                            type = TLDBReadContext.class,
                            name = "context",
                            description = "The TraceLink database write context."
                    )
            },
            returnType = @JsReturnType(
                    type = Promise.class,
                    genericType = WorldviewReadResultImpl.class,
                    description = "The TraceLink database read result."))
    @HostAccess.Export
    public Value getById(String id, Set<String> schemaIds, TLDBReadContext context) {
        var result = toInternalContextSafe(context)
                .flatMap(ctx -> tldbClient.getById(id, schemaIds, ctx));
        return jsJava.toAsyncObject(result);
    }

    /**
     * Get records with id and schema ids after the provided database transaction id from LogicalDB.
     *
     * @param id        id of the records that will be got.
     * @param schemaIds schema ids of the documents.
     * @param dbTxId    database transaction id
     * @param context   read request context
     * @return The read result.
     */
    @JsFunction(description = "Get records after the provided database transaction id from LogicalDB.",
            parameters = {
                    @JsParameter(
                            type = String.class,
                            name = "id",
                            description = "The record Id."
                    ),
                    @JsParameter(
                            type = String.class,
                            isArray = true,
                            name = "schemaIds",
                            description = "Schema ids of the documents."
                    ),
                    @JsParameter(
                            type = Long.class,
                            name = "dbTxId",
                            description = "Schema ids of the documents."
                    ),
                    @JsParameter(
                            type = TLDBReadContext.class,
                            name = "context",
                            description = "The TraceLink database read context."
                    )
            },
            returnType = @JsReturnType(
                    type = Promise.class,
                    genericType = WorldviewReadResultImpl.class,
                    description = "The TraceLink database read result."))
    @HostAccess.Export
    public Value getByIdAfterTransaction(String id, Set<String> schemaIds, long dbTxId, TLDBReadContext context) {
        var result = toInternalContextSafe(context)
                .flatMap(ctx -> tldbClient.getByIdAfterTransaction(id, schemaIds, dbTxId, ctx));
        return jsJava.toAsyncObject(result);
    }

    /**
     * Get record with pk after the provided database transaction id from LogicalDB.
     *
     * @param pk        primary key of the record that will be fetched.
     * @param dbTxId    database transaction id
     * @param context   read request context
     * @return The read result.
     */
    @JsFunction(description = "Get records after the provided database transaction id from LogicalDB.",
            parameters = {
                    @JsParameter(
                            type = String.class,
                            name = "pk",
                            description = "Primary key"
                    ),
                    @JsParameter(
                            type = Long.class,
                            name = "dbTxId",
                            description = "Schema ids of the documents."
                    ),
                    @JsParameter(
                            type = TLDBReadContext.class,
                            name = "context",
                            description = "The TraceLink database read context."
                    )
            },
            returnType = @JsReturnType(
                    type = Promise.class,
                    genericType = WorldviewReadResultImpl.class,
                    description = "The TraceLink database read result."))
    @HostAccess.Export
    public Value getOneAfterTransaction(String pk, long dbTxId, TLDBReadContext context) {
        var result = toInternalContextSafe(context)
                .flatMap(ctx -> tldbClient.getOneAfterTransaction(pk, dbTxId, ctx));
        return jsJava.toAsyncObject(result);
    }

    /**
     * Get records with id and schema ids after the provided database transaction id from LogicalDB.
     *
     * @param pks        primary keys of the records that will be got.
     * @param dbTxId    database transaction id
     * @param context   read request context
     * @return The read result.
     */
    @JsFunction(description = "Get records after the provided database transaction id from LogicalDB.",
            parameters = {
                    @JsParameter(
                            type = String.class,
                            name = "id",
                            description = "The record Id."
                    ),
                    @JsParameter(
                            type = String.class,
                            isArray = true,
                            name = "schemaIds",
                            description = "Schema ids of the documents."
                    ),
                    @JsParameter(
                            type = Long.class,
                            name = "dbTxId",
                            description = "Schema ids of the documents."
                    ),
                    @JsParameter(
                            type = TLDBReadContext.class,
                            name = "context",
                            description = "The TraceLink database read context."
                    )
            },
            returnType = @JsReturnType(
                    type = Promise.class,
                    genericType = WorldviewReadResultImpl.class,
                    description = "The TraceLink database read result."))
    @HostAccess.Export
    public Value getManyAfterTransaction(List<String> pks, long dbTxId, TLDBReadContext context) {
        var result = toInternalContextSafe(context)
                .flatMap(ctx -> tldbClient.getManyAfterTransaction(pks, dbTxId, ctx));
        return jsJava.toAsyncObject(result);
    }

    /**
     * Scan docs after the provided database transaction id from LogicalDB.
     *
     * @param lastScanKey        lastScankey.
     * @param pageSize     Page size.
     * @param dbTxId    database transaction id
     * @param context   read request context
     * @return The read result.
     */
    @JsFunction(description = "Get records after the provided database transaction id from LogicalDB.",
            parameters = {
                    @JsParameter(
                            type = String.class,
                            name = "lastScanKey",
                            description = "lastScanKey"
                    ),
                    @JsParameter(
                            type = Integer.class,
                            isArray = true,
                            name = "pageSize",
                            description = "Page size"
                    ),
                    @JsParameter(
                            type = Long.class,
                            name = "dbTxId",
                            description = "Schema ids of the documents."
                    ),
                    @JsParameter(
                            type = TLDBReadContext.class,
                            name = "context",
                            description = "The TraceLink database read context."
                    )
            },
            returnType = @JsReturnType(
                    type = Promise.class,
                    genericType = WorldviewReadResultImpl.class,
                    description = "The TraceLink database read result."))
    @HostAccess.Export
    public Value scanAfterTransaction(String lastScanKey, int pageSize, long dbTxId, TLDBReadContext context) {
        var result = toInternalContextSafe(context)
                .flatMap(ctx -> tldbClient.scanAfterTransaction(lastScanKey, pageSize , dbTxId, ctx));
        return jsJava.toAsyncObject(result);
    }

    /**
     * Scan docs after the provided database transaction id from LogicalDB.
     *
     * @param queryJson Query
     * @param dbTxId    database transaction id
     * @param context   read request context
     * @return The read result.
     */
    @JsFunction(description = "Get records after the provided database transaction id from LogicalDB.",
            parameters = {
                    @JsParameter(
                            type = TLDBQuery.class,
                            name = "query",
                            description = "query"
                    ),
                    @JsParameter(
                            type = Long.class,
                            name = "dbTxId",
                            description = "Schema ids of the documents."
                    ),
                    @JsParameter(
                            type = TLDBReadContext.class,
                            name = "context",
                            description = "The TraceLink database read context."
                    )
            },
            returnType = @JsReturnType(
                    type = Promise.class,
                    genericType = WorldviewReadResultImpl.class,
                    description = "The TraceLink database read result."))
    @HostAccess.Export
    public Value queryAfterTransaction(JsonObject queryJson, Long dbTxId, TLDBReadContext context) {
        var result = toTldbQuerySafe(queryJson)
                .flatMap(qry -> toInternalContextSafe(context).map(ctx -> Pair.of(qry, ctx)))
                .flatMap(pair -> tldbClient.queryAfterTransaction(pair.getLeft(), dbTxId, pair.getRight()));
        return jsJava.toAsyncObject(result);
    }

    /**
     * Get the records with id and schema ids from the latest LogicalDB view
     *
     * @param id        id of the records that will be got.
     * @param schemaIds schema ids of the documents.
     * @param context   read request context
     * @return The read result.
     */
    @JsFunction(description = "Get the records with id and schema ids from the latest LogicalDB view.",
            parameters = {
                    @JsParameter(
                            type = String.class,
                            name = "id",
                            description = "The record Id."
                    ),
                    @JsParameter(
                            type = String.class,
                            isArray = true,
                            name = "schemaIds",
                            description = "Schema ids of the documents."
                    ),
                    @JsParameter(
                            type = TLDBReadContext.class,
                            name = "context",
                            description = "The TraceLink database write context."
                    )
            },
            returnType = @JsReturnType(
                    type = Promise.class,
                    genericType = WorldviewReadResultImpl.class,
                    description = "The TraceLink database read result."))
    @HostAccess.Export
    public Value getByIdLatest(String id, Set<String> schemaIds, TLDBReadContext context) {
        var result = toInternalContextSafe(context)
                .flatMap(ctx -> tldbClient.getByIdLatest(id, schemaIds, ctx));
        return jsJava.toAsyncObject(result);
    }

    private static Single<ReadContext> toInternalContextSafe(TLDBReadContext context) {
        return Try.ofNullable(context)
                .map(TLDBReadContext::toInternal)
                .mapException(ex -> new BadRequestException("Read context cannot be null or undefined"))
                .toSingle();
    }

    private static Single<WriteContext> toInternalContextSafe(TLDBWriteContext context) {
        return Try.ofNullable(context)
                .map(TLDBWriteContext::toInternal)
                .mapException(ex -> new BadRequestException("Write context cannot be null or undefined"))
                .toSingle();
    }

    private static Single<Query> toTldbQuerySafe(JsonObject query) {
        return Try.ofNullable(query)
                .mapException(ex -> new BadRequestException("Query cannot be null or undefined"))
                .map(JsonObject::encode)
                .map(json -> Json.decodeValue(json, Query.class))
                .toSingle();
    }
}
