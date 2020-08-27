package com.tracelink.dnp.sdk.context.worldview.rx;

import com.tracelink.dnp.api.context.headers.EventHeaders;
import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.api.context.worldview.elasticsearch.QueryObject;
import com.tracelink.dnp.api.context.worldview.rx.ElasticSearchClientRx;
import com.tracelink.dnp.api.context.worldview.tldb.ESTypeEnum;
import com.tracelink.dnp.sdk.context.worldview.BaseElasticSearchClient;
import com.tracelink.dnp.sdk.context.worldview.ElasticSearchValidationException;
import com.tracelink.dnp.sdk.context.worldview.result.ElasticSearchValidationResult;
import com.tracelink.dnp.utils.functional.Try;
import com.tracelink.wv.utils.schema.SchemaValidator;
import io.reactiverse.elasticsearch.client.reactivex.RestHighLevelClient;
import io.reactivex.Single;
import org.elasticsearch.action.DocWriteRequest;
import org.elasticsearch.action.bulk.BulkRequest;
import org.elasticsearch.action.bulk.BulkResponse;
import org.elasticsearch.action.delete.DeleteRequest;
import org.elasticsearch.action.get.MultiGetRequest;
import org.elasticsearch.action.get.MultiGetResponse;
import org.elasticsearch.action.index.IndexRequest;
import org.elasticsearch.action.search.SearchRequest;
import org.elasticsearch.action.search.SearchResponse;
import org.elasticsearch.client.RequestOptions;
import org.elasticsearch.client.Response;
import org.elasticsearch.index.query.QueryBuilders;
import org.elasticsearch.index.query.QueryStringQueryBuilder;
import org.elasticsearch.search.builder.SearchSourceBuilder;

import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.stream.Collectors;

/**
 * An Elasticsearch client reactive based api.
 */
public class ElasticSearchClientRxImpl extends BaseElasticSearchClient implements ElasticSearchClientRx {

    private final RestHighLevelClient restHighLevelClient;

    /**
     * Constructor
     * @param contextLogger the contextLogger
     * @param eventHeaders the eventHeaders
     * @param schemaValidator the schemaValidator to use
     * @param restHighLevelClient restHighLevelClient used to communicate with ES
     */
    public ElasticSearchClientRxImpl(ContextLogger contextLogger,
                                     EventHeaders eventHeaders,
                                     SchemaValidator schemaValidator,
                                     RestHighLevelClient restHighLevelClient) {
        super(contextLogger, eventHeaders, schemaValidator);
        this.restHighLevelClient = restHighLevelClient;
    }

    /**
     * This method validates (phase 1) and then indexes(phase 2) each document in the supplied payload.
     * <p/>
     * <b>Validation</b>
     * <p/>
     * Validation is an "all or nothing" process. If 1 or more document(s) fail validation, an onError event will
     * be triggered and none of the documents will move to the indexing phase. The thrown Exception will contain a
     * list of the documents that failed validation as well as the reason for failure.
     * Validation consists of the following parts:
     * Part 1: Ensure all document(s) in the payload can be converted to JsonObject(s).
     * Part 2: Ensure each document in the payload has a schemaId and that the schema is loaded.
     * Part 3: Ensure that each document passes schema validation.
     * <p/>
     * Assuming all documents pass validation, the entire payload is sent to elasticsearch in a BulkRequest.
     * If this BulkRequest is successfully transmitted, the returned Single is an elasticsearch BulkResponse.
     * Any exception that occurs while converting this payload to a BulkRequest or while sending the BulkRequest
     * will trigger an OnError.
     *
     * @param indexType type of ES index to write to
     * @param payload   list of json documents (each as String), to be indexed
     * @return A Single {@link BulkResponse} object containing the information returned by Amazon elasticsearch for
     *     the index request.
     */
    public Single<BulkResponse> index(ESTypeEnum indexType, List<String> payload) {

        contextLogger.debug("received index request for {} with payload size {}", indexType, payload.size());
        return Single.fromCallable(() -> {
            BulkRequest request = new BulkRequest();
            Map<Boolean, List<ElasticSearchValidationResult>> toJson = payload.stream().map(this::validateDoc)
                    .collect(Collectors.partitioningBy(vr -> vr.getResult().isSuccess()));

            List<ElasticSearchValidationResult> successes = toJson.getOrDefault(Boolean.TRUE, Collections.emptyList());
            List<ElasticSearchValidationResult> failures = toJson.getOrDefault(Boolean.FALSE, Collections.emptyList());
            if (failures.size() > 0) {
                throw new ElasticSearchValidationException("unable to validate 1 or more supplied docs", failures);
            }
            successes.stream().map(s -> s.getResult().get().getMap())
                    .map(mitem -> toIndexRequest(getIndexByType(indexType), mitem))
                    .forEachOrdered(request::add);
            return request;
        }).flatMap(request -> restHighLevelClient.rxBulkAsync(request, RequestOptions.DEFAULT));
    }

    /**
     * {@inheritDoc}
     */
    @Override
    public Single<BulkResponse> update(ESTypeEnum indexType, List<String> payload) {
        throw new UnsupportedOperationException();
    }

    /**
     * {@inheritDoc}
     */
    @Override
    public Single<BulkResponse> upsert(ESTypeEnum indexType, List<String> payload) {
        throw new UnsupportedOperationException();
    }

    /**
     * {@inheritDoc}
     */
    public Single<MultiGetResponse> get(ESTypeEnum indexType, List<String> keys) {
        return Single.fromCallable(() -> {
            MultiGetRequest request = new MultiGetRequest();
            String indexName = getIndexByType(indexType);
            keys.stream()
                    .map(key -> new MultiGetRequest.Item(indexName, key))
                    .forEach(request::add);
            return request;
        }).flatMap(request -> restHighLevelClient.rxMgetAsync(request, RequestOptions.DEFAULT));
    }

    /**
     * {@inheritDoc}
     */
    public Single<BulkResponse> delete(ESTypeEnum indexType, List<String> keys) {
        return Single.fromCallable(() -> {
            BulkRequest request = new BulkRequest();
            String indexName = getIndexByType(indexType);
            keys.stream()
                    .map(key -> new DeleteRequest(indexName, key))
                    .forEach(request::add);
            return request;
        }).flatMap(request -> restHighLevelClient.rxBulkAsync(request, RequestOptions.DEFAULT));
    }

    /**
     * {@inheritDoc}
     */
    @Override
    public Single<SearchResponse> search(ESTypeEnum indexType, QueryObject queryObject) {
        return Single.fromCallable(() -> {
            SearchSourceBuilder searchSourceBuilder = new SearchSourceBuilder();
            QueryStringQueryBuilder queryStringBuilder =
                    constructQueryStringParams(
                            QueryBuilders.queryStringQuery("data.\\*:(" + queryObject.getQueryString() + ") AND "
                                    + "schemaId:\"" + queryObject.getSchemaId() + "\""),
                            queryObject);

            searchSourceBuilder.query(queryStringBuilder);

            return new SearchRequest()
                    .indices(getIndexByType(indexType))
                    .source(searchSourceBuilder);
        }).flatMap(searchRequest -> restHighLevelClient.rxSearchAsync(searchRequest, RequestOptions.DEFAULT));

    }

    private String getIndexByType(ESTypeEnum indexType) {
        switch (indexType) {
            case MUTABLE:
                return "mutable";
            case WRITE_ONCE:
                return "write_once";
            default:
                return "mutable";
        }
    }
}
