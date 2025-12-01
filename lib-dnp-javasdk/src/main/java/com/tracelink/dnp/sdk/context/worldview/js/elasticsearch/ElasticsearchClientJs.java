package com.tracelink.dnp.sdk.context.worldview.js.elasticsearch;

import com.tracelink.dnp.api.context.worldview.elasticsearch.ESApiVersionEnum;
import com.tracelink.dnp.api.context.worldview.elasticsearch.ESIndexTypeEnum;
import com.tracelink.dnp.api.context.worldview.elasticsearch.SemanticSearchQuery;
import com.tracelink.dnp.api.context.worldview.rx.ElasticsearchClientRx;
import com.tracelink.dnp.api.context.worldview.tldb.query.Query;
import com.tracelink.dnp.api.exceptions.BadRequestException;
import com.tracelink.dnp.api.models.TLJsonObject;
import com.tracelink.dnp.polyglot.PolyglotInterop;
import com.tracelink.dnp.polyglot.docs.annotations.JsFunction;
import com.tracelink.dnp.polyglot.docs.annotations.JsParameter;
import com.tracelink.dnp.polyglot.docs.annotations.JsReturnType;
import com.tracelink.dnp.polyglot.js.Promise;
import com.tracelink.dnp.utils.functional.Try;
import io.reactivex.Single;
import org.graalvm.polyglot.HostAccess;
import org.graalvm.polyglot.Value;

import java.util.List;

public class ElasticsearchClientJs {

    private final ElasticsearchClientRx delegate;
    private final PolyglotInterop jsJava;

    public ElasticsearchClientJs(ElasticsearchClientRx delegate, PolyglotInterop jsJava) {
        this.delegate = delegate;
        this.jsJava = jsJava;
    }

    /**
     * Insert or update documents into Elasticsearch
     *
     * @param esIndexType  - Elasticsearch index type
     * @param payload - List of documents to be indexed
     * @return Bulk response for index action
     */
    @JsFunction(description = "Index document into elasticsearch",
            parameters = {
                    @JsParameter(type = JsESIndexType.class,
                            name = "esIndexType",
                            description = "Elasticsearch index type"),
                    @JsParameter(type = String.class,
                            name = "payload",
                            description = "A list of documents to be indexed")
            },
            returnType = @JsReturnType(type = Promise.class,
                    genericType = JsBulkResponse.class,
                    description = "Bulk response for index action"))
    @HostAccess.Export
    public Value index(String esIndexType, List<String> payload) {
        ESIndexTypeEnum indexType = JsESIndexType.convert(esIndexType);
        var result = delegate.index(indexType, payload)
                .map(JsBulkResponse::fromElasticsearchResponse);
        return jsJava.toAsyncObject(result);
    }

    /**
     * Insert or update documents into Elasticsearch
     *
     * @param esIndexType  - Elasticsearch index type
     * @param payload - List of documents to be indexed
     * @param esApiVersion - The version of WV ES API
     * @return Bulk response for index action
     */
    @JsFunction(description = "Index document into elasticsearch",
            parameters = {
                    @JsParameter(type = JsESIndexType.class,
                            name = "esIndexType",
                            description = "Elasticsearch index type"),
                    @JsParameter(type = String.class,
                            name = "payload",
                            description = "A list of documents to be indexed"),
                    @JsParameter(type = JsESApiVersion.class,
                            name = "esApiVersion",
                            description = "Elasticsearch api version")
            },
            returnType = @JsReturnType(type = Promise.class,
                    genericType = JsBulkResponse.class,
                    description = "Bulk response for index action"))
    @HostAccess.Export
    public Value index(String esIndexType, List<String> payload, String esApiVersion) {
        ESIndexTypeEnum indexType = JsESIndexType.convert(esIndexType);
        ESApiVersionEnum apiVersion = JsESApiVersion.convert(esApiVersion);
        var result = delegate.index(indexType, payload, apiVersion)
                .map(JsBulkResponse::fromElasticsearchResponse);
        return jsJava.toAsyncObject(result);
    }

    /**
     * Update existing documents into Elasticsearch
     *
     * @param esIndexType  - Elasticsearch index type
     * @param payload - List of documents to be indexed
     * @return Bulk response for update action
     */
    @JsFunction(description = "Update existing documents in Elasticsearch",
            parameters = {
                    @JsParameter(type = JsESIndexType.class,
                            name = "esIndexType",
                            description = "Elasticsearch index type"),
                    @JsParameter(type = String.class,
                            name = "payload",
                            description = "A list of documents to be indexed")
            },
            returnType = @JsReturnType(type = Promise.class,
                    genericType = JsBulkResponse.class,
                    description = "Bulk response for update action"))
    @HostAccess.Export
    public Value update(String esIndexType, List<String> payload) {
        ESIndexTypeEnum indexType = JsESIndexType.convert(esIndexType);
        var result = delegate.update(indexType, payload)
                .map(JsBulkResponse::fromElasticsearchResponse);
        return jsJava.toAsyncObject(result);
    }

    /**
     * Update existing documents into Elasticsearch
     *
     * @param esIndexType  - Elasticsearch index type
     * @param payload - List of documents to be indexed
     * @param esApiVersion - The version of WV ES API
     * @return Bulk response for update action
     */
    @JsFunction(description = "Update existing documents in Elasticsearch",
            parameters = {
                    @JsParameter(type = JsESIndexType.class,
                            name = "esIndexType",
                            description = "Elasticsearch index type"),
                    @JsParameter(type = String.class,
                            name = "payload",
                            description = "A list of documents to be indexed"),
                    @JsParameter(type = JsESApiVersion.class,
                            name = "esApiVersion",
                            description = "Elasticsearch api version")
            },
            returnType = @JsReturnType(type = Promise.class,
                    genericType = JsBulkResponse.class,
                    description = "Bulk response for update action"))
    @HostAccess.Export
    public Value update(String esIndexType, List<String> payload, String esApiVersion) {
        ESIndexTypeEnum indexType = JsESIndexType.convert(esIndexType);
        ESApiVersionEnum apiVersion = JsESApiVersion.convert(esApiVersion);
        var result = delegate.update(indexType, payload, apiVersion)
                .map(JsBulkResponse::fromElasticsearchResponse);
        return jsJava.toAsyncObject(result);
    }

    /**
     * Index new documents into Elasticsearch
     *
     * @param esIndexType  - Elasticsearch index type
     * @param payload - List of documents to be indexed
     * @return Bulk response for create action
     */
    @JsFunction(description = "Index new documents into Elasticsearch",
            parameters = {
                    @JsParameter(type = JsESIndexType.class,
                            name = "esIndexType",
                            description = "Elasticsearch index type"),
                    @JsParameter(type = String.class,
                            name = "payload",
                            description = "A list of documents to be indexed")
            },
            returnType = @JsReturnType(type = Promise.class,
                    genericType = JsBulkResponse.class,
                    description = "Bulk response for create action"))
    @HostAccess.Export
    public Value create(String esIndexType, List<String> payload) {
        ESIndexTypeEnum indexType = JsESIndexType.convert(esIndexType);
        var result = delegate.create(indexType, payload)
                .map(JsBulkResponse::fromElasticsearchResponse);
        return jsJava.toAsyncObject(result);
    }

    /**
     * Index new documents into Elasticsearch
     *
     * @param esIndexType  - Elasticsearch index type
     * @param payload - List of documents to be indexed
     * @param esApiVersion - The version of WV ES API
     * @return Bulk response for create action
     */
    @JsFunction(description = "Index new documents into Elasticsearch",
            parameters = {
                    @JsParameter(type = JsESIndexType.class,
                            name = "esIndexType",
                            description = "Elasticsearch index type"),
                    @JsParameter(type = String.class,
                            name = "payload",
                            description = "A list of documents to be indexed"),
                    @JsParameter(type = JsESApiVersion.class,
                            name = "esApiVersion",
                            description = "Elasticsearch api version")
            },
            returnType = @JsReturnType(type = Promise.class,
                    genericType = JsBulkResponse.class,
                    description = "Bulk response for create action"))
    @HostAccess.Export
    public Value create(String esIndexType, List<String> payload, String esApiVersion) {
        ESIndexTypeEnum indexType = JsESIndexType.convert(esIndexType);
        ESApiVersionEnum apiVersion = JsESApiVersion.convert(esApiVersion);
        var result = delegate.create(indexType, payload, apiVersion)
                .map(JsBulkResponse::fromElasticsearchResponse);
        return jsJava.toAsyncObject(result);
    }

    /**
     * Delete documents from Elasticsearch
     *
     * @param esIndexType - Elasticsearch index type
     * @param keys   - A list of document ids
     * @return Bulk response for delete action
     */
    @JsFunction(description = "Delete documents from elasticsearch",
            parameters = {
                    @JsParameter(type = JsESIndexType.class,
                            name = "esIndexType",
                            description = "Elasticsearch index type"),
                    @JsParameter(type = String.class,
                            name = "keys",
                            description = "A list of document ids")
            },
            returnType = @JsReturnType(type = Promise.class,
                    genericType = JsBulkResponse.class,
                    description = "Bulk response for delete action"))
    @HostAccess.Export
    public Value delete(String esIndexType, List<String> keys) {
        ESIndexTypeEnum indexType = JsESIndexType.convert(esIndexType);
        var result = delegate.delete(indexType, keys)
                .map(JsBulkResponse::fromElasticsearchResponse);
        return jsJava.toAsyncObject(result);

    }

    /**
     * Get documents from Elasticsearch
     *
     * @param esIndexType - Elasticsearch index type
     * @param keys   - A list of document ids
     * @return MultiGet response for get action
     */
    @JsFunction(description = "Get documents from elasticsearch",
            parameters = {
                    @JsParameter(type = JsESIndexType.class,
                            name = "esIndexType",
                            description = "Elasticsearch index type"),
                    @JsParameter(type = String.class,
                            name = "keys",
                            description = "A list of document ids")
            },
            returnType = @JsReturnType(type = Promise.class,
                    genericType = JsMultiGetResponse.class,
                    description = "MultiGet response for get action"))
    @HostAccess.Export
    public Value get(String esIndexType, List<String> keys) {
        ESIndexTypeEnum indexType = JsESIndexType.convert(esIndexType);
        var result = delegate.get(indexType, keys)
                .map(JsMultiGetResponse::fromElasticsearchResponse);
        return jsJava.toAsyncObject(result);

    }

    /**
     * Search documents in Elasticsearch
     *
     * @param esIndexType      Elasticsearch index type
     * @param queryObject Query object
     * @return Search response for search action
     * @throws BadRequestException BadRequestException
     */
    @JsFunction(description = "Search documents in elasticsearch",
            parameters = {
                    @JsParameter(type = JsESIndexType.class,
                            name = "esIndexType",
                            description = "Elasticsearch index type"),
                    @JsParameter(type = JsQueryObject.class,
                            name = "queryObject",
                            description = "Query objects contains search parameters")
            },
            returnType = @JsReturnType(type = Promise.class,
                    genericType = JsSearchResponse.class,
                    description = "Search response for search action"))
    @HostAccess.Export
    public Value search(String esIndexType, TLJsonObject queryObject) throws BadRequestException {
        ESIndexTypeEnum indexType = JsESIndexType.convert(esIndexType);
        var result = delegate.search(indexType,
                JsQueryObject.toQueryObject(queryObject))
                .map(JsSearchResponse::fromElasticsearchResponse);
        return jsJava.toAsyncElasticsearchSearchResult(result);

    }

    /**
     * Searches for documents within a specified document creation date range in the Elasticsearch index
     * of the given type.
     *
     * @param esIndexType              The type of Elasticsearch index to search within. Should be WRITE_ONCE only.
     * @param queryObject              The query object used to filter search results.
     * @param fromDocumentCreationUTCTimestampInMS The starting time of the document creation in UTC timestamp in
     *                                             Milliseconds format for date range filtering.
     * @param toDocumentCreationUTCTimestampInMS   The ending time of the document creation in UTC timestamp in
     *                                             Milliseconds format for date range filtering.
     * @return A Single representing the search results within the specified date range.
     */
    @JsFunction(description = "Searches for documents within a specified document creation date range in the "
            + "Elasticsearch index of the given type.",
            parameters = {
                    @JsParameter(type = JsESIndexType.class,
                            name = "esIndexType",
                            description = "Elasticsearch index to search within"),
                    @JsParameter(type = JsQueryObject.class,
                            name = "queryObject",
                            description = "Query object used to filter search results"),
                    @JsParameter(type = Long.class,
                            name = "fromDocumentCreationUTCTimestampInMS",
                            description = "The starting time of the document creation in UTC timestamp in Milliseconds "
                                    + "format for date range filtering."),
                    @JsParameter(type = Long.class,
                            name = "toDocumentCreationUTCTimestampInMS",
                            description = "The ending time of the document creation in UTC timestamp in Milliseconds "
                                    + "format for date range filtering.")
            },
            returnType = @JsReturnType(type = Promise.class,
                    genericType = JsSearchResponse.class,
                    description = "Search response for search action"))
    @HostAccess.Export
    public Value searchWithinDateRange(String esIndexType,
                                       TLJsonObject queryObject,
                                       Long fromDocumentCreationUTCTimestampInMS,
                                       Long toDocumentCreationUTCTimestampInMS) {

        ESIndexTypeEnum indexType = JsESIndexType.convert(esIndexType);
        var result = Single.defer(() ->
                delegate.searchWithinDateRange(indexType, JsQueryObject.toQueryObject(queryObject),
                                fromDocumentCreationUTCTimestampInMS,
                                toDocumentCreationUTCTimestampInMS)
                        .map(JsSearchResponse::fromElasticsearchResponse));
        return jsJava.toAsyncElasticsearchSearchResult(result);
    }

    /**
     * Translate query to queryObject
     *
     * @param query Query object
     * @return queryObject response for search action
     * @throws BadRequestException BadRequestException
     */
    @JsFunction(description = "Translate query to queryObject",
            parameters = {
                    @JsParameter(
                            type = Query.class,
                            name = "query",
                            description = "The query."
                    )
            },
            returnType = @JsReturnType(type = Promise.class,
                    genericType = JsQueryObject.class,
                    description = "QueryObject"))
    @HostAccess.Export
    public Value translate(TLJsonObject query) throws BadRequestException {
        //Will revert the code
        var result = toVectorQuery(query)
                .flatMap(vectorQuery -> {
                    if (vectorQuery.getFtsInfo() != null
                            && vectorQuery.getFtsInfo().getVectorQuery() != null
                            && !vectorQuery.getFtsInfo().getVectorQuery().trim().isEmpty()) {
                        return delegate.translateVectorQuery(vectorQuery);
                    } else {
                        return toLuceneQuery(query)
                                .flatMap(delegate::translate);
                    }
                })
                .onErrorResumeNext(throwable -> {
                    // If toVectorQuery fails, try as regular query
                    return toLuceneQuery(query)
                            .flatMap(delegate::translate);
                });

        return jsJava.toAsyncObject(result);
    }

    /**
     * Translates a JSON object representing a query into a {@link Query} object.
     *
     * @param query The JSON object representing the query.
     * @return A Single that emits the translated {@link Query} object.
     */
    private static Single<Query> toLuceneQuery(TLJsonObject query) {
        return Try.ofNullable(query)
                .mapException(ex -> new BadRequestException("Query cannot be null or undefined"))
                .flatMap(obj -> obj.mapTo(Query.class))
                .toSingle();
    }

    /**
     * Translates a JSON object representing a query into a {@link
     * com.tracelink.dnp.api.context.worldview.elasticsearch.SemanticSearchQuery} object.
     * This is not needed added just for testing purpose
     * @param query The JSON object representing the query.
     * @return A Single that emits the translated {@link Query} object.
     */
    private static Single<SemanticSearchQuery> toVectorQuery(TLJsonObject query) {
        return Try.ofNullable(query)
                .mapException(ex -> new BadRequestException("Query cannot be null or undefined"))
                .flatMap(obj -> obj.mapTo(SemanticSearchQuery.class))
                .toSingle();
    }
}
