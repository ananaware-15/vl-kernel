package com.tracelink.dnp.sdk.context.worldview.js.extensible;

import com.tracelink.dnp.api.context.worldview.custompersister.context.ReadContext;
import com.tracelink.dnp.api.context.worldview.custompersister.context.WriteContext;
import com.tracelink.dnp.api.context.worldview.custompersister.result.DeleteResult;
import com.tracelink.dnp.api.context.worldview.custompersister.result.ReadResult;
import com.tracelink.dnp.api.context.worldview.custompersister.result.SearchResult;
import com.tracelink.dnp.api.context.worldview.custompersister.result.WriteResult;
import com.tracelink.dnp.api.context.worldview.rx.ExtensibleClientRx;
import com.tracelink.dnp.api.context.worldview.tldb.query.Query;
import com.tracelink.dnp.api.exceptions.BadRequestException;
import com.tracelink.dnp.api.models.TLJsonObject;
import com.tracelink.dnp.polyglot.PolyglotInterop;
import com.tracelink.dnp.polyglot.docs.annotations.JsClass;
import com.tracelink.dnp.polyglot.docs.annotations.JsFunction;
import com.tracelink.dnp.polyglot.docs.annotations.JsParameter;
import com.tracelink.dnp.polyglot.docs.annotations.JsReturnType;
import com.tracelink.dnp.polyglot.js.Promise;
import com.tracelink.dnp.utils.functional.Try;
import io.reactivex.Single;
import org.graalvm.polyglot.HostAccess;
import org.graalvm.polyglot.Value;

/**
 * JavaScript-facing wrapper for extensible worldview operations.
 */
@SuppressWarnings("unused")
@JsClass(displayName = "ExtensibleClient", description = "Client interface for worldview extensible operations")
public class ExtensibleClientJs {
    private final ExtensibleClientRx extensibleClientRx;
    private final PolyglotInterop jsJava;

    /**
     * Creates a JavaScript-facing wrapper around the extensible worldview client.
     *
     * @param extensibleClientRx the rx extensible client implementation
     * @param jsJava the polyglot interop helper used to convert Rx types to JS promises
     */
    public ExtensibleClientJs(ExtensibleClientRx extensibleClientRx, PolyglotInterop jsJava) {
        this.extensibleClientRx = extensibleClientRx;
        this.jsJava = jsJava;
    }

    /**
     * Upserts a payload through the extensible client.
     *
     * @param payload the payload to persist
     * @param writeContext the write options to apply, or null to use defaults
     * @return a JavaScript promise for the write result
     */
    @JsFunction(description = "Upserts a payload through the extensible client.",
            parameters = {
                    @JsParameter(type = String.class, name = "payload", description = "The payload to persist."),
                    @JsParameter(type = WriteContext.class, name = "writeContext",
                            description = "The extensible write options.")
            },
            returnType = @JsReturnType(type = Promise.class, genericType = WriteResult.class,
                    description = "The extensible write result."))
    @HostAccess.Export
    public Value upsert(String payload, WriteContext writeContext) {
        return jsJava.toAsyncObject(extensibleClientRx.upsert(payload,
                writeContext == null ? WriteContext.builder().build() : writeContext));
    }

    /**
     * Deletes a document through the extensible client.
     *
     * @param id the identifier of the document to delete
     * @param writeContext the write options to apply, or null to use defaults
     * @return a JavaScript promise for the delete result
     */
    @JsFunction(description = "Deletes a document through the extensible client.",
            parameters = {
                    @JsParameter(type = String.class, name = "id", description = "The document identifier."),
                    @JsParameter(type = WriteContext.class, name = "writeContext",
                            description = "The extensible write options.")
            },
            returnType = @JsReturnType(type = Promise.class, genericType = DeleteResult.class,
                    description = "The extensible delete result."))
    @HostAccess.Export
    public Value delete(String id, WriteContext writeContext) {
        return jsJava.toAsyncObject(extensibleClientRx.delete(id,
                writeContext == null ? WriteContext.builder().build() : writeContext));
    }

    /**
     * Searches documents through the extensible client.
     *
     * @param query the query string to execute
     * @param readContext the search options to apply, or null to use defaults
     * @return a JavaScript promise for the search result
     */
    @JsFunction(description = "Searches through the extensible client.",
            parameters = {
                    @JsParameter(type = Query.class, name = "query", description = "The lucene query."),
                    @JsParameter(type = ReadContext.class, name = "searchOptions",
                            description = "The extensible search options.")
            },
            returnType = @JsReturnType(type = Promise.class, genericType = SearchResult.class,
                    description = "The extensible search result."))
    @HostAccess.Export
    public Value search(TLJsonObject query, ReadContext readContext) {
        var result = toLuceneQuerySafe(query)
                .flatMap(qry -> extensibleClientRx.search(qry,
                        readContext == null ? ReadContext.builder().build() : readContext));
        return jsJava.toAsyncObject(result);
    }

    /**
     * Reads a document through the extensible client.
     *
     * @param id the identifier of the document to fetch
     * @param readContext the read options to apply, or null to use defaults
     * @return a JavaScript promise for the read result
     */
    @JsFunction(description = "Gets a document through the extensible client.",
            parameters = {
                    @JsParameter(type = String.class, name = "id", description = "The document identifier."),
                    @JsParameter(type = ReadContext.class, name = "readContext",
                            description = "The extensible read context.")
            },
            returnType = @JsReturnType(type = Promise.class, genericType = ReadResult.class,
                    description = "The extensible read result."))
    @HostAccess.Export
    public Value get(String id, ReadContext readContext) {
        return jsJava.toAsyncObject(extensibleClientRx.get(id,
                readContext == null ? ReadContext.builder().build() : readContext).toSingle());
    }

    private static Single<Query> toLuceneQuerySafe(TLJsonObject query) {
        return Try.ofNullable(query)
                .mapException(ex -> new BadRequestException("Query cannot be null or undefined"))
                .flatMap(obj -> obj.mapTo(Query.class))
                .toSingle();
    }
}
