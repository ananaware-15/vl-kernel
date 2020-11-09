package com.tracelink.dnp.sdk.context.worldview.js.elasticsearch;

import com.tracelink.dnp.api.context.worldview.elasticsearch.ESTypeEnum;
import com.tracelink.dnp.api.context.worldview.rx.ElasticsearchClientRx;
import com.tracelink.dnp.sdk.annotations.js.JsFunction;
import com.tracelink.dnp.sdk.annotations.js.JsParameter;
import com.tracelink.dnp.sdk.annotations.js.JsReturnType;
import com.tracelink.dnp.sdk.context.js.JsJava;
import io.vertx.core.json.JsonObject;
import org.graalvm.polyglot.HostAccess;
import org.graalvm.polyglot.Value;

import java.io.IOException;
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
     * @param esType  - Elasticsearch index type
     * @param payload - List of documents to be indexed
     * @return True if object exists; false otherwise
     */
    @JsFunction(description = "Index document into elasticsearch",
            parameters = {
                    @JsParameter(type = JsESType.class,
                            name = "esType",
                            description = "Elasticsearch index type"),
                    @JsParameter(type = String.class,
                            name = "payload",
                            description = "A list of documents to be indexed")
            },
            returnType = @JsReturnType(type = JsBulkResponse.class,
                    description = "Bulk response for index action"))
    @HostAccess.Export
    public Value index(String esType, List<String> payload) {
        ESTypeEnum esTypeEnum = JsESType.convert(esType);
        var result = delegate.index(esTypeEnum, payload)
                .map(JsBulkResponse::fromElasticsearchResponse);
        return jsJava.toPromiseJson(result);
    }

    /**
     * Update existing documents into Elasticsearch
     *
     * @param esType  - Elasticsearch index type
     * @param payload - List of documents to be indexed
     * @return True if object exists; false otherwise
     */
    @JsFunction(description = "Update existing documents in Elasticsearch",
            parameters = {
                    @JsParameter(type = JsESType.class,
                            name = "esType",
                            description = "Elasticsearch index type"),
                    @JsParameter(type = String.class,
                            name = "payload",
                            description = "A list of documents to be indexed")
            },
            returnType = @JsReturnType(type = JsBulkResponse.class,
                    description = "Bulk response for update action"))
    @HostAccess.Export
    public Value update(String esType, List<String> payload) {
        ESTypeEnum esTypeEnum = JsESType.convert(esType);
        var result = delegate.update(esTypeEnum, payload)
                .map(JsBulkResponse::fromElasticsearchResponse);
        ;
        return jsJava.toPromiseJson(result);
    }

    /**
     * Index new documents into Elasticsearch
     *
     * @param esType  - Elasticsearch index type
     * @param payload - List of documents to be indexed
     * @return True if object exists; false otherwise
     */
    @JsFunction(description = "Index new documents into Elasticsearch",
            parameters = {
                    @JsParameter(type = JsESType.class,
                            name = "esType",
                            description = "Elasticsearch index type"),
                    @JsParameter(type = String.class,
                            name = "payload",
                            description = "A list of documents to be indexed")
            },
            returnType = @JsReturnType(type = JsBulkResponse.class,
                    description = "Bulk response for create action"))
    @HostAccess.Export
    public Value create(String esType, List<String> payload) {
        ESTypeEnum esTypeEnum = JsESType.convert(esType);
        var result = delegate.create(esTypeEnum, payload)
                .map(JsBulkResponse::fromElasticsearchResponse);
        ;
        return jsJava.toPromiseJson(result);
    }

    /**
     * Delete documents from Elasticsearch
     *
     * @param esType - Elasticsearch index type
     * @param keys   - A list of document ids
     * @return True if object exists; false otherwise
     */
    @JsFunction(description = "Delete documents from elasticsearch",
            parameters = {
                    @JsParameter(type = JsESType.class,
                            name = "esType",
                            description = "Elasticsearch index type"),
                    @JsParameter(type = String.class,
                            name = "keys",
                            description = "A list of document ids")
            },
            returnType = @JsReturnType(type = JsBulkResponse.class,
                    description = "Bulk response for delete action"))
    @HostAccess.Export
    public Value delete(String esType, List<String> keys) {
        ESTypeEnum esTypeEnum = JsESType.convert(esType);
        var result = delegate.delete(esTypeEnum, keys)
                .map(JsBulkResponse::fromElasticsearchResponse);
        return jsJava.toPromiseJson(result);

    }

    /**
     * Get documents from Elasticsearch
     *
     * @param esType - Elasticsearch index type
     * @param keys   - A list of document ids
     * @return True if object exists; false otherwise
     */
    @JsFunction(description = "Get documents from elasticsearch",
            parameters = {
                    @JsParameter(type = JsESType.class,
                            name = "esType",
                            description = "Elasticsearch index type"),
                    @JsParameter(type = String.class,
                            name = "keys",
                            description = "A list of document ids")
            },
            returnType = @JsReturnType(type = JsMultiGetResponse.class,
                    description = "MultiGet response for get action"))
    @HostAccess.Export
    public Value get(String esType, List<String> keys) {
        ESTypeEnum esTypeEnum = JsESType.convert(esType);
        var result = delegate.get(esTypeEnum, keys)
                .map(JsMultiGetResponse::fromElasticsearchResponse);
        return jsJava.toPromiseJson(result);

    }

    /**
     * Search documents in Elasticsearch
     *
     * @param esType      Elasticsearch index type
     * @param queryObject Query object
     * @return True if object exists; false otherwise
     * @throws IOException IOException
     */
    @JsFunction(description = "Search documents in elasticsearch",
            parameters = {
                    @JsParameter(type = JsESType.class,
                            name = "esType",
                            description = "Elasticsearch index type"),
                    @JsParameter(type = JsQueryObject.class,
                            name = "queryObject",
                            description = "Query objects contains search parameters")
            },
            returnType = @JsReturnType(type = JsSearchResponse.class,
                    description = "Search response for search action"))
    @HostAccess.Export
    public Value search(String esType, JsonObject queryObject) throws IOException {
        ESTypeEnum esTypeEnum = JsESType.convert(esType);
        var result = delegate.search(esTypeEnum,
                JsQueryObject.toQueryObject(queryObject))
                .map(JsSearchResponse::fromElasticsearchResponse);
        return jsJava.toPromiseJson(result);

    }
}
