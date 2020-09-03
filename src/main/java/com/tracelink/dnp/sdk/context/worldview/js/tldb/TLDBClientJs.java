package com.tracelink.dnp.sdk.context.worldview.js.tldb;

import com.tracelink.dnp.api.context.worldview.rx.TLDBClientRx;
import com.tracelink.dnp.api.exceptions.DnpException;
import com.tracelink.dnp.sdk.annotations.js.JsFunction;
import com.tracelink.dnp.sdk.annotations.js.JsParameter;
import com.tracelink.dnp.sdk.annotations.js.JsReturnType;
import com.tracelink.dnp.sdk.context.js.JsPromisify;
import com.tracelink.dnp.sdk.context.worldview.result.WorldviewDeleteResultImpl;
import com.tracelink.dnp.sdk.context.worldview.result.WorldviewReadResultImpl;
import com.tracelink.dnp.sdk.context.worldview.result.WorldviewWriteResultImpl;
import org.graalvm.polyglot.Value;
import org.graalvm.polyglot.HostAccess;

import java.util.List;

/**
 * The TLDB javascript client.
 */
public class TLDBClientJs {
    private TLDBClientRx tldbClient;
    private final JsPromisify jsPromisify;

    /**
     * Initializes the TLDB javascript client.
     * @param tldbClientRx - The Rx TLDB client.
     * @param jsPromisify - The javascript promise transformer.
     */
    public TLDBClientJs(
            TLDBClientRx tldbClientRx,
            JsPromisify jsPromisify) {
        this.tldbClient = tldbClientRx;
        this.jsPromisify = jsPromisify;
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
     * Creates the query.
     * @return - The query.
     */
    @JsFunction(description = "Creates the TraceLink Database query.",
            parameters = {},
            returnType = @JsReturnType(
                    type = TLDBQuery.class,
                    description = "The TraceLink database query instance."))
    @HostAccess.Export
    public Value createQuery() {
        return Value.asValue(new TLDBQuery());
    }

    /**
     * Creates the query predicate.
     * @return - The query predicate.
     */
    @JsFunction(description = "Creates the TraceLink Database query predicate.",
            parameters = {},
            returnType = @JsReturnType(
                    type = TLDBPredicate.class,
                    description = "The TraceLink database query predicate instance."))
    @HostAccess.Export
    public Value createQueryPredicate() {
        return Value.asValue(new TLDBPredicate());
    }

    /**
     * Creates the query term.
     * @return - The query term.
     */
    @JsFunction(description = "Creates the TraceLink Database query term.",
            parameters = {},
            returnType = @JsReturnType(
                    type = TLDBTerm.class,
                    description = "The TraceLink database query term instance."))
    @HostAccess.Export
    public Value createQueryTerm() {
        return Value.asValue(new TLDBTerm());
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
        return jsPromisify.toPromiseJson(result);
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
        return jsPromisify.toPromiseJson(result);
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
        return jsPromisify.toPromiseJson(result);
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
        return jsPromisify.toPromiseJson(result);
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
        return jsPromisify.toPromiseJson(result);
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
        return jsPromisify.toPromiseJson(result);
    }

    /**
     * Scans the latest documents.
     * @param value - The value.
     * @param count - The count.
     * @param readContext - The read context.
     * @return - The read result.
     */
    /**
     * Scans the documents.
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
        return jsPromisify.toPromiseJson(result);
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
    public Value query(TLDBQuery query, TLDBReadContext readContext) {
        var result = this.tldbClient.query(query.toInternal(), readContext.toInternal());
        return jsPromisify.toPromiseJson(result);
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
    public Value queryLatest(TLDBQuery query, TLDBReadContext readContext) {
        var result = this.tldbClient.queryLatest(query.toInternal(), readContext.toInternal());
        return jsPromisify.toPromiseJson(result);
    }

    /**
     * Gets many documents.
     * @param values - The values.
     * @param readContext - The read context.
     * @return - The read result.
     */
    @JsFunction(description = "Get many documents from TraceLink Database.",
            parameters = {
                    @JsParameter(
                            type = List.class,
                            name = "values",
                            description = "The values."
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
    public Value getMany(List<String> values, TLDBReadContext readContext) {
        var result = this.tldbClient.getMany(values, readContext.toInternal());
        return jsPromisify.toPromiseJson(result);
    }

    /**
     * Gets many latest documents.
     * @param values - The values.
     * @param readContext - The read context.
     * @return - The read result.
     */
    @JsFunction(description = "Get many latest documents from TraceLink Database.",
            parameters = {
                    @JsParameter(
                            type = List.class,
                            name = "values",
                            description = "The values."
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
    public Value getManyLatest(List<String> values, TLDBReadContext readContext) {
        var result = this.tldbClient.getManyLatest(values, readContext.toInternal());
        return jsPromisify.toPromiseJson(result);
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
                            type = List.class,
                            name = "values",
                            description = "The values."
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
        var result = this.tldbClient.insertMany(values, writeContext.toInternal());
        return jsPromisify.toPromiseJson(result);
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
                            type = List.class,
                            name = "values",
                            description = "The values."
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
        var result = this.tldbClient.saveMany(values, writeContext.toInternal());
        return jsPromisify.toPromiseJson(result);
    }

    /**
     * Deletes many documents.
     * @param values - The values.
     * @param writeContext - The write context.
     * @return - The delete result.
     */
    @JsFunction(description = "Deletes many documents from TraceLink Database.",
            parameters = {
                    @JsParameter(
                            type = List.class,
                            name = "values",
                            description = "The values."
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
    public Value deleteMany(List<String> values, TLDBWriteContext writeContext) {
        var result = this.tldbClient.deleteMany(values, writeContext.toInternal());
        return jsPromisify.toPromiseJson(result);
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
        return jsPromisify.toPromiseJson(result);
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
