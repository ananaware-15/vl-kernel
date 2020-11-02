package com.tracelink.dnp.sdk.context.worldview.js.tldb;

import com.tracelink.dnp.api.context.worldview.rx.TLDBClientRx;
import com.tracelink.dnp.api.context.worldview.tldb.query.Query;
import com.tracelink.dnp.api.exceptions.DnpException;
import com.tracelink.dnp.sdk.annotations.js.JsFunction;
import com.tracelink.dnp.sdk.annotations.js.JsParameter;
import com.tracelink.dnp.sdk.annotations.js.JsReturnType;
import com.tracelink.dnp.sdk.context.js.JsJava;
import com.tracelink.dnp.sdk.context.worldview.result.WorldviewDeleteResultImpl;
import com.tracelink.dnp.sdk.context.worldview.result.WorldviewReadResultImpl;
import com.tracelink.dnp.sdk.context.worldview.result.WorldviewWriteResultImpl;
import com.tracelink.dnp.utils.functional.Try;
import io.vertx.core.json.Json;
import io.vertx.core.json.JsonObject;
import org.graalvm.polyglot.HostAccess;
import org.graalvm.polyglot.Value;

import java.util.List;

import static com.google.common.collect.Lists.newArrayList;

/**
 * The TLDB javascript client.
 */
public class TLDBClientJs {
    private final TLDBClientRx tldbClient;
    private final JsJava jsJava;

    /**
     * Initializes the TLDB javascript client.
     * @param tldbClientRx - The Rx TLDB client.
     * @param jsJava - The javascript promise transformer.
     */
    public TLDBClientJs(TLDBClientRx tldbClientRx, JsJava jsJava) {
        this.tldbClient = tldbClientRx;
        this.jsJava = jsJava;
    }

    /**
     * Creates the read context.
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
     * @param value - The value.
     * @param readContext - The read context.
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
                    type = WorldviewReadResultImpl.class,
                    description = "The TraceLink database read result."))
    @HostAccess.Export
    public Value getOne(String value, TLDBReadContext readContext) {
        var result = this.tldbClient.getOne(value, readContext.toInternal());
        return jsJava.toPromiseJson(result);
    }

    /**
     * Inserts one document.
     * @param value - The value.
     * @param writeContext - The write context.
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
                    type = WorldviewWriteResultImpl.class,
                    description = "The TraceLink database write result."))
    @HostAccess.Export
    public Value insertOne(String value, TLDBWriteContext writeContext) {
        var result = this.tldbClient.insertOne(value, writeContext.toInternal());
        return jsJava.toPromiseJson(result);
    }

    /**
     * Saves one document.
     * @param value - The value.
     * @param writeContext - The write context.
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
                    type = WorldviewWriteResultImpl.class,
                    description = "The TraceLink database write result."))
    @HostAccess.Export
    public Value saveOne(String value, TLDBWriteContext writeContext) {
        var result = this.tldbClient.saveOne(value, writeContext.toInternal());
        return jsJava.toPromiseJson(result);
    }

    /**
     * Deletes one document.
     * @param value - The value.
     * @param writeContext - The write context.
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
                    type = WorldviewDeleteResultImpl.class,
                    description = "The TraceLink database delete result."))
    @HostAccess.Export
    public Value deleteOne(String value, TLDBWriteContext writeContext) {
        var result = this.tldbClient.deleteOne(value, writeContext.toInternal());
        return jsJava.toPromiseJson(result);
    }

    /**
     * Gets one latest document.
     * @param value - The value.
     * @param readContext - The read context.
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
                    type = WorldviewReadResultImpl.class,
                    description = "The TraceLink database read result."))
    @HostAccess.Export
    public Value getOneLatest(String value, TLDBReadContext readContext) {
        var result = this.tldbClient.getOneLatest(value, readContext.toInternal());
        return jsJava.toPromiseJson(result);
    }

    /**
     * Scans the documents.
     * @param value - The value.
     * @param count - The count.
     * @param readContext - The read context.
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
                    type = WorldviewReadResultImpl.class,
                    description = "The TraceLink database read result."))
    @HostAccess.Export
    public Value scan(String value, int count, TLDBReadContext readContext) {
        var result = this.tldbClient.scan(value, count, readContext.toInternal());
        return jsJava.toPromiseJson(result);
    }

    /**
     * Scans the latest documents.
     * @param value - The value.
     * @param count - The count.
     * @param readContext - The read context.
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
                    type = WorldviewReadResultImpl.class,
                    description = "The TraceLink database read result."))
    @HostAccess.Export
    public Value scanLatest(String value, int count, TLDBReadContext readContext) {
        var result = this.tldbClient.scanLatest(value, count, readContext.toInternal());
        return jsJava.toPromiseJson(result);
    }

    /**
     * Queries the documents.
     * @param query - The query.
     * @param readContext - The read context.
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
                    type = WorldviewReadResultImpl.class,
                    description = "The TraceLink database read result."))
    @HostAccess.Export
    public Value query(JsonObject query, TLDBReadContext readContext) {
        var result = Try.of(query::encode)
                .map(json -> Json.decodeValue(json, Query.class))
                .toSingle()
                .flatMap(q -> this.tldbClient.query(q, readContext.toInternal()));

        return jsJava.toPromiseJson(result);
    }

    /**
     * Queries the latest documents.
     * @param query - The query.
     * @param readContext - The read context.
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
                    type = WorldviewReadResultImpl.class,
                    description = "The TraceLink database read result."))
    @HostAccess.Export
    public Value queryLatest(JsonObject query, TLDBReadContext readContext) {
        var result = Try.of(query::encode)
                .map(json -> Json.decodeValue(json, Query.class))
                .toSingle()
                .flatMap(q -> this.tldbClient.queryLatest(q, readContext.toInternal()));
        return jsJava.toPromiseJson(result);
    }

    /**
     * Gets many documents.
     * @param keys - The keys of the documents to get.
     * @param readContext - The read context.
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
                    type = WorldviewReadResultImpl.class,
                    description = "The TraceLink database read result."))
    @HostAccess.Export
    public Value getMany(List<String> keys, TLDBReadContext readContext) {
        var result = this.tldbClient.getMany(newArrayList(keys), readContext.toInternal());
        return jsJava.toPromiseJson(result);
    }

    /**
     * Gets many latest documents.
     * @param keys - The keys of the documents to get.
     * @param readContext - The read context.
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
                    type = WorldviewReadResultImpl.class,
                    description = "The TraceLink database read result."))
    @HostAccess.Export
    public Value getManyLatest(List<String> keys, TLDBReadContext readContext) {
        var result = this.tldbClient.getManyLatest(newArrayList(keys), readContext.toInternal());
        return jsJava.toPromiseJson(result);
    }

    /**
     * Inserts many documents.
     * @param values - The values.
     * @param writeContext - The write context.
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
                    type = WorldviewWriteResultImpl.class,
                    description = "The TraceLink database write result."))
    @HostAccess.Export
    public Value insertMany(List<String> values, TLDBWriteContext writeContext) {
        var result = this.tldbClient.insertMany(newArrayList(values), writeContext.toInternal());
        return jsJava.toPromiseJson(result);
    }

    /**
     * Saves many documents.
     * @param values - The values.
     * @param writeContext - The write context.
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
                    type = WorldviewWriteResultImpl.class,
                    description = "The TraceLink database write result."))
    @HostAccess.Export
    public Value saveMany(List<String> values, TLDBWriteContext writeContext) {
        var result = this.tldbClient.saveMany(newArrayList(values), writeContext.toInternal());
        return jsJava.toPromiseJson(result);
    }

    /**
     * Deletes many documents.
     * @param keys - The keys to delete.
     * @param writeContext - The write context.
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
                    type = WorldviewDeleteResultImpl.class,
                    description = "The TraceLink database delete result."))
    @HostAccess.Export
    public Value deleteMany(List<String> keys, TLDBWriteContext writeContext) {
        var result = this.tldbClient.deleteMany(newArrayList(keys), writeContext.toInternal());
        return jsJava.toPromiseJson(result);
    }

    /**
     * Batch write multiple documents.
     * @param batch - The batch.
     * @param writeContext - The write context.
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
                    type = WorldviewWriteResultImpl.class,
                    description = "The TraceLink database write result."))
    @HostAccess.Export
    public Value batchWrite(TLDBWriteBatch batch, TLDBWriteContext writeContext) {
        var result = this.tldbClient.batchWrite(batch.getWriteBatch(), writeContext.toInternal());
        return jsJava.toPromiseJson(result);
    }

    /**
     * Creates a write batch.
     * @return - The write batch.
     * @throws DnpException - The exception.
     */
    @JsFunction(description = "Creates a TraceLink Database write batch.",
            parameters = {},
            returnType = @JsReturnType(
                    type = TLDBWriteBatch.class,
                    description = "The TraceLink database write batch instance."))
    @HostAccess.Export
    public Value createWriteBatch() throws DnpException {
        var batch = new TLDBWriteBatch(this.tldbClient.createWriteBatch());
        return Value.asValue(batch);
    }
}
