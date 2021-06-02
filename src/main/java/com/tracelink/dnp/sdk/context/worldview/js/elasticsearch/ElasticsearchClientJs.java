package com.tracelink.dnp.sdk.context.worldview.js.elasticsearch;

import com.tracelink.dnp.api.context.worldview.elasticsearch.ESIndexTypeEnum;
import com.tracelink.dnp.api.context.worldview.rx.ElasticsearchClientRx;
import com.tracelink.dnp.api.exceptions.BadRequestException;
import com.tracelink.dnp.sdk.annotations.js.JsFunction;
import com.tracelink.dnp.sdk.annotations.js.JsParameter;
import com.tracelink.dnp.sdk.annotations.js.JsReturnType;
import com.tracelink.dnp.sdk.context.js.JsJava;
import io.vertx.core.json.JsonObject;
import org.graalvm.polyglot.HostAccess;
import org.graalvm.polyglot.Value;

import java.util.List;

public class ElasticsearchClientJs {

    private final ElasticsearchClientRx delegate;
    private final JsJava jsJava;

    public ElasticsearchClientJs(ElasticsearchClientRx delegate, JsJava jsJava) {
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
            returnType = @JsReturnType(type = JsBulkResponse.class,
                    description = "Bulk response for index action"))
    @HostAccess.Export
    public Value index(String esIndexType, List<String> payload) {
        ESIndexTypeEnum indexType = JsESIndexType.convert(esIndexType);
        var result = delegate.index(indexType, payload)
                .map(JsBulkResponse::fromElasticsearchResponse);
        return jsJava.toPromiseJson(result);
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
            returnType = @JsReturnType(type = JsBulkResponse.class,
                    description = "Bulk response for update action"))
    @HostAccess.Export
    public Value update(String esIndexType, List<String> payload) {
        ESIndexTypeEnum indexType = JsESIndexType.convert(esIndexType);
        var result = delegate.update(indexType, payload)
                .map(JsBulkResponse::fromElasticsearchResponse);
        return jsJava.toPromiseJson(result);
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
            returnType = @JsReturnType(type = JsBulkResponse.class,
                    description = "Bulk response for create action"))
    @HostAccess.Export
    public Value create(String esIndexType, List<String> payload) {
        ESIndexTypeEnum indexType = JsESIndexType.convert(esIndexType);
        var result = delegate.create(indexType, payload)
                .map(JsBulkResponse::fromElasticsearchResponse);
        return jsJava.toPromiseJson(result);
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
            returnType = @JsReturnType(type = JsBulkResponse.class,
                    description = "Bulk response for delete action"))
    @HostAccess.Export
    public Value delete(String esIndexType, List<String> keys) {
        ESIndexTypeEnum indexType = JsESIndexType.convert(esIndexType);
        var result = delegate.delete(indexType, keys)
                .map(JsBulkResponse::fromElasticsearchResponse);
        return jsJava.toPromiseJson(result);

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
            returnType = @JsReturnType(type = JsMultiGetResponse.class,
                    description = "MultiGet response for get action"))
    @HostAccess.Export
    public Value get(String esIndexType, List<String> keys) {
        ESIndexTypeEnum indexType = JsESIndexType.convert(esIndexType);
        var result = delegate.get(indexType, keys)
                .map(JsMultiGetResponse::fromElasticsearchResponse);
        return jsJava.toPromiseJson(result);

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
            returnType = @JsReturnType(type = JsSearchResponse.class,
                    description = "Search response for search action"))
    @HostAccess.Export
    public Value search(String esIndexType, JsonObject queryObject) throws BadRequestException {
        ESIndexTypeEnum indexType = JsESIndexType.convert(esIndexType);
        var result = delegate.search(indexType,
                JsQueryObject.toQueryObject(queryObject))
                .map(JsSearchResponse::fromElasticsearchResponse);
        return jsJava.toPromiseElasticsearchSearchResultJson(result);

    }

    /**
     * Get PIT id from Elasticsearch
     *
     * @param esIndexType      Elasticsearch index type
     * @param keepAliveInMinutes Validity period for PIT
     * @return PIT id
     */
    @JsFunction(description = "Get PIT id from elasticsearch",
            parameters = {
                    @JsParameter(type = JsESIndexType.class,
                            name = "esIndexType",
                            description = "Elasticsearch index type"),
                    @JsParameter(type = Integer.class,
                            name = "keepAliveInMinutes",
                            description = "The duration of validity of the point in time"),
            },
            returnType = @JsReturnType(type = String.class,
                    description = "PIT id"))
    @HostAccess.Export
    public Value getPIT(String esIndexType, Integer keepAliveInMinutes) {
        ESIndexTypeEnum indexType = JsESIndexType.convert(esIndexType);
        var result = delegate.getPIT(indexType, keepAliveInMinutes);
        return jsJava.toPromiseString(result);
    }

    /**
     * Delete PIT id
     *
     * @param esIndexType   Elasticsearch index type
     * @param pitId         PIT id
     * @return Boolean indicating deletion status
     */
    @JsFunction(description = "Delete PIT id",
            parameters = {
                    @JsParameter(type = JsESIndexType.class,
                            name = "esIndexType",
                            description = "Elasticsearch index type"),
                    @JsParameter(type = String.class,
                            name = "pitId",
                            description = "PIT id"),
            },
            returnType = @JsReturnType(type = Boolean.class,
                    description = "True if deletion successful; false otherwise"))
    @HostAccess.Export
    public Value deletePIT(String esIndexType, String pitId) {
        ESIndexTypeEnum indexType = JsESIndexType.convert(esIndexType);
        var result = delegate.deletePIT(indexType, pitId);
        return jsJava.toPromiseBoolean(result);
    }
}
