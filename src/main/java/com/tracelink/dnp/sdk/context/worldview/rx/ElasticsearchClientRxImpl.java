package com.tracelink.dnp.sdk.context.worldview.rx;

import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.api.context.worldview.elasticsearch.ESIndexTypeEnum;
import com.tracelink.dnp.api.context.worldview.elasticsearch.QueryObject;
import com.tracelink.dnp.api.context.worldview.rx.ElasticsearchClientRx;
import com.tracelink.dnp.api.exceptions.BadRequestException;
import com.tracelink.dnp.sdk.context.worldview.BaseElasticsearchClient;
import com.tracelink.dnp.sdk.context.worldview.ElasticsearchActionType;
import com.tracelink.dnp.sdk.context.worldview.common.DnpHeaderData;
import com.tracelink.dnp.sdk.context.worldview.common.ElasticsearchMetricsEnum;
import com.tracelink.dnp.sdk.context.worldview.common.WorldviewMetricRegistry;
import com.tracelink.dnp.sdk.context.worldview.factory.ClientFactory;
import com.tracelink.dnp.sdk.context.worldview.result.ElasticsearchValidationResult;
import com.tracelink.dnp.sdk.context.worldview.utils.WvAccessControls;
import com.tracelink.dnp.sdk.utils.PropertiesUtils;
import com.tracelink.dnp.utils.parser.JsonObject;
import com.tracelink.wv.utils.schema.SchemaValidator;
import io.reactiverse.elasticsearch.client.reactivex.RestHighLevelClient;
import io.reactivex.Single;
import io.vertx.reactivex.core.buffer.Buffer;
import io.vertx.reactivex.ext.web.client.HttpResponse;
import io.vertx.reactivex.ext.web.client.WebClient;
import io.vertx.reactivex.ext.web.codec.BodyCodec;
import org.apache.commons.lang3.StringUtils;
import org.apache.commons.lang3.reflect.FieldUtils;
import org.apache.lucene.search.join.ScoreMode;
import org.elasticsearch.action.DocWriteRequest;
import org.elasticsearch.action.bulk.BulkRequest;
import org.elasticsearch.action.bulk.BulkResponse;
import org.elasticsearch.action.delete.DeleteRequest;
import org.elasticsearch.action.get.MultiGetRequest;
import org.elasticsearch.action.get.MultiGetResponse;
import org.elasticsearch.action.search.SearchRequest;
import org.elasticsearch.action.search.SearchResponse;
import org.elasticsearch.client.RequestOptions;
import org.elasticsearch.index.query.MatchQueryBuilder;
import org.elasticsearch.index.query.QueryBuilders;
import org.elasticsearch.index.reindex.BulkByScrollResponse;
import org.elasticsearch.index.reindex.DeleteByQueryRequest;
import org.elasticsearch.search.builder.SearchSourceBuilder;
import org.elasticsearch.search.fetch.subphase.FetchSourceContext;

import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.stream.Collectors;
import java.util.stream.Stream;

import static org.apache.commons.lang3.StringUtils.isEmpty;

/**
 * An Elasticsearch client reactive based api.
 */
public class ElasticsearchClientRxImpl extends BaseElasticsearchClient implements ElasticsearchClientRx {


    private final RestHighLevelClient restHighLevelClientRx;
    private final org.elasticsearch.client.RestHighLevelClient restHighLevelClient;
    private final WebClient webClient;

    /**
     * Constructor
     * @param contextLogger the contextLogger
     * @param dnpHeaderData the dnpHeaderData
     * @param schemaValidator the schemaValidator to use
     * @param wvAccessControls access control wrapper object
     * @param restHighLevelClientRx restHighLevelClientRx used to communicate with ES
     * @param restHighLevelClient non-rx restHighLevelClient used to communicate with ES
     * @param worldviewMetricRegistry worldviewRegistry
     * @param webClient vertx web client
     */
    public ElasticsearchClientRxImpl(ContextLogger contextLogger,
                                     DnpHeaderData dnpHeaderData,
                                     SchemaValidator schemaValidator,
                                     WvAccessControls wvAccessControls,
                                     RestHighLevelClient restHighLevelClientRx,
                                     org.elasticsearch.client.RestHighLevelClient restHighLevelClient,
                                     WebClient webClient,
                                     WorldviewMetricRegistry worldviewMetricRegistry) {
        super(contextLogger, dnpHeaderData, schemaValidator, wvAccessControls, worldviewMetricRegistry);
        this.restHighLevelClientRx = restHighLevelClientRx;
        this.restHighLevelClient = restHighLevelClient;
        this.webClient = webClient;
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
    public Single<BulkResponse> index(ESIndexTypeEnum indexType, List<String> payload) {
        Single<BulkResponse> action = indexInternal(indexType, payload, DocWriteRequest.OpType.INDEX);
        return wrapInMetricsSingle(action, ElasticsearchMetricsEnum.INDEX);
    }

    /**
     * {@inheritDoc}
     */
    @Override
    public Single<BulkResponse> update(ESIndexTypeEnum indexType, List<String> payload) {
        Single<BulkResponse> action = indexInternal(indexType, payload, DocWriteRequest.OpType.UPDATE);
        return wrapInMetricsSingle(action, ElasticsearchMetricsEnum.UPDATE);
    }

    /**
     * {@inheritDoc}
     */
    @Override
    public Single<BulkResponse> create(ESIndexTypeEnum indexType, List<String> payload) {
        Single<BulkResponse> action = indexInternal(indexType, payload, DocWriteRequest.OpType.CREATE);
        return wrapInMetricsSingle(action, ElasticsearchMetricsEnum.CREATE);
    }

    /**
     * {@inheritDoc}
     */
    public Single<MultiGetResponse> get(ESIndexTypeEnum indexType, List<String> keys) {
        Single<MultiGetResponse> action = Single.fromCallable(() -> {
            validateKeysAndAccessControl(restHighLevelClient, indexType, keys);

            var indexNames = getIndexNamesForReadAlias(restHighLevelClient, indexType);
            MultiGetRequest request = new MultiGetRequest();
            keys.stream()
                    .flatMap(key -> indexNames.stream()
                            .map(indexName -> new MultiGetRequest.Item(indexName, key)
                            .fetchSourceContext(new FetchSourceContext(
                                    true,
                                    new String[]{},
                                    new String[]{APP_NAME, DATASPACE, OWNER_ID, CONTEXTUAL_OWNER_ID}))))
                    .forEach(request::add);
            return request;
        }).flatMap(request -> restHighLevelClientRx.rxMgetAsync(request, RequestOptions.DEFAULT));

        return wrapInMetricsSingle(action, ElasticsearchMetricsEnum.GET);
    }

    /**
     * {@inheritDoc}
     */
    public Single<BulkResponse> delete(ESIndexTypeEnum indexType, List<String> keys) {
        Single<BulkResponse> action = Single.fromCallable(() -> {
            validateKeysAndAccessControl(restHighLevelClient, indexType, keys);

            var indexNames = getIndexNamesForReadAlias(restHighLevelClient, indexType);
            BulkRequest request = new BulkRequest();
            keys.stream()
                    .flatMap(key -> indexNames.stream()
                            .map(indexName -> new DeleteRequest(indexName, key)))
                    .forEach(request::add);
            return request;
        }).flatMap(request -> restHighLevelClientRx.rxBulkAsync(request, RequestOptions.DEFAULT));
        return wrapInMetricsSingle(action, ElasticsearchMetricsEnum.DELETE);
    }

    /**
     * {@inheritDoc}
     */
    @Override
    public Single<SearchResponse> search(ESIndexTypeEnum indexType, QueryObject queryObject) {
        Single<SearchResponse> action = Single.fromCallable(() -> {
            var queryStringSB = new StringBuilder();

            if (isEmpty(queryObject.getSchemaId())) {
                throw new BadRequestException(SCHEMA_ID + " cannot be empty");
            } else if (schemaValidator.getSchema(queryObject.getSchemaId()) == null) {
                throw new BadRequestException("Schema for " + SCHEMA_ID + " is not found");
            } else {
                queryStringSB.append(SCHEMA_ID).append(":\"").append(queryObject.getSchemaId()).append("\"");
            }

            if (!isEmpty(queryObject.getQueryStringQuery())) {
                queryStringSB.append(" AND (").append(queryObject.getQueryStringQuery()).append(")");
            }

            if (!PropertiesUtils.isLocal()) {
                queryStringSB.append(injectAccessControl(queryObject.getSchemaId()));
            }

            var queryString = queryStringSB.toString();
            contextLogger.debug("Elasticsearch Query string query: " + queryString);
            var queryStringBuilder =
                    constructQueryStringParams(
                            QueryBuilders.queryStringQuery(queryString),
                            queryObject);

            var boolQueryBuilder = QueryBuilders.boolQuery().must(queryStringBuilder);

            var nestedQueries = queryObject.getNestedQueries();
            if (null != nestedQueries && !nestedQueries.isEmpty()) {
                for (var nestedQuery : nestedQueries.entrySet()) {
                    var nestedQueryBuilder = QueryBuilders.nestedQuery(nestedQuery.getKey(),
                            QueryBuilders.queryStringQuery(nestedQuery.getValue()),
                            ScoreMode.Avg);

                    boolQueryBuilder.must(nestedQueryBuilder);
                }

            }
            var searchSourceBuilder = new SearchSourceBuilder();
            searchSourceBuilder.query(boolQueryBuilder)
                    .from(queryObject.getResultFrom())
                    .size(queryObject.getResultSize());

            var aggregationQuery = queryObject.getAggregationQuery();
            if (aggregationQuery != null) {
                parseQuery(searchSourceBuilder, aggregationQuery);
            }

            var sortingQuery = queryObject.getSortingQuery();
            if (sortingQuery != null) {
                parseQuery(searchSourceBuilder, sortingQuery);
            }

            var pitId = queryObject.getPitId();
            if (pitId != null) {
                int pitKeepAliveInMinutes = queryObject.getPitKeepAliveInMinutes();
                String pitQuery = String.format("{\"pit\": {\"id\": \"%s\",\"keep_alive\": \"%dm\"}}",
                        pitId, pitKeepAliveInMinutes);
                parseQuery(searchSourceBuilder, pitQuery);
            }

            var searchAfter = queryObject.getSearchAfter();
            if (searchAfter != null) {
                searchSourceBuilder.searchAfter(searchAfter);
            }

            searchSourceBuilder.fetchSource(new String[]{}, new String[]{APP_NAME, DATASPACE, OWNER_ID,
                    CONTEXTUAL_OWNER_ID});

            SearchRequest searchRequest;
            if (pitId != null) {
                searchRequest = new SearchRequest()
                        .source(searchSourceBuilder);
                searchRequest.setCcsMinimizeRoundtrips(false);
                FieldUtils.writeDeclaredField(searchRequest, "indicesOptions", null, true);
            } else {
                searchRequest = new SearchRequest()
                        .indices(getIndexAliasByTypeAndAction(indexType, ElasticsearchActionType.READ))
                        .source(searchSourceBuilder);

            }
            return searchRequest;
        }).flatMap(searchRequest -> restHighLevelClientRx.rxSearchAsync(searchRequest, RequestOptions.DEFAULT));

        return wrapInMetricsSingle(action, ElasticsearchMetricsEnum.SEARCH);
    }

    /**
     * Delete all the documents for a given application specified in the header for a given index
     * @param indexType elasticsearch indexType
     * @return ES response object {@code Single<{@link BulkByScrollResponse}>}
     */
    public Single<BulkByScrollResponse> deleteByApp(ESIndexTypeEnum indexType) {
        DeleteByQueryRequest deleteByQueryRequest =
                new DeleteByQueryRequest(getIndexAliasByTypeAndAction(indexType, ElasticsearchActionType.WRITE))
                        .setQuery(new MatchQueryBuilder(APP_NAME, dnpHeaderData.getAppName()));
        return restHighLevelClientRx.rxDeleteByQueryAsync(deleteByQueryRequest, RequestOptions.DEFAULT);
    }

    /**
     * Delete all the documents for a given dataspace specified in the header for a given index
     * @param indexType elasticsearch indexType
     * @return ES response object {@code Single<{@link BulkByScrollResponse}>}
     */
    public Single<BulkByScrollResponse> deleteByDataspace(ESIndexTypeEnum indexType) {
        DeleteByQueryRequest deleteByQueryRequest =
                new DeleteByQueryRequest(getIndexAliasByTypeAndAction(indexType, ElasticsearchActionType.WRITE))
                        .setQuery(new MatchQueryBuilder(APP_NAME, dnpHeaderData.getDataSpace()));
        return restHighLevelClientRx.rxDeleteByQueryAsync(deleteByQueryRequest, RequestOptions.DEFAULT);
    }

    private Single<BulkResponse> indexInternal(ESIndexTypeEnum indexType,
                                               List<String> payload,
                                               DocWriteRequest.OpType opType) {

        contextLogger.debug("received index request for {} with payload size {}", indexType, payload.size());
        return Single.fromCallable(() -> {
            BulkRequest request = new BulkRequest();
            Map<Boolean, List<ElasticsearchValidationResult>> toJson = payload.stream()
                    .map(input -> validateDoc(input, opType))
                    .collect(Collectors.partitioningBy(vr -> vr.getResult().isSuccess()));

            List<ElasticsearchValidationResult> successes =
                    toJson.getOrDefault(Boolean.TRUE, Collections.emptyList());

            // filter for all the documents that have id field. For documents that have already existed
            // this would be an update operation. We'd need to check for schema version and access control
            var docsWithId = getDocMapWithLookupKey(successes);

            var indexedDocMap = getInternal(restHighLevelClient, indexType, docsWithId.keySet());
            var idToContentMap = indexedDocMap.entrySet().stream()
                    .collect(Collectors.toMap(Map.Entry::getKey, item -> item.getValue().getRight()));
            var idToIndexMap = indexedDocMap.entrySet().stream()
                    .collect(Collectors.toMap(Map.Entry::getKey, item -> item.getValue().getLeft()));

            var createAccessControlCheckResult = getCreateAccessControlValidationResult(successes, idToIndexMap);
            var createAccessControlFailures = createAccessControlCheckResult.getOrDefault(Boolean.FALSE,
                    Collections.emptyList());

            var updateAccessControlCheckResult = getUpdateAccessControlValidationResult(idToContentMap, docsWithId);
            var updateAccessControlFailures = updateAccessControlCheckResult.getOrDefault(Boolean.FALSE,
                    Collections.emptyList());
            var updateAccessControlSuccess = updateAccessControlCheckResult.getOrDefault(
                    Boolean.TRUE, Collections.emptyList());

            var validateContentResult = getContentValidationResult(
                    idToContentMap,
                    getDocMapWithLookupKey(updateAccessControlSuccess));
            var contentValidationFailures = validateContentResult.getOrDefault(Boolean.FALSE,
                    Collections.emptyList());

            List<ElasticsearchValidationResult> schemaValidationFailures =
                    toJson.getOrDefault(Boolean.FALSE, Collections.emptyList());

            List<ElasticsearchValidationResult> failures = Stream.concat(Stream.concat(Stream.concat(
                    schemaValidationFailures.stream(),
                    contentValidationFailures.stream()),
                    updateAccessControlFailures.stream()),
                    createAccessControlFailures.stream())
                    .collect(Collectors.toList());

            handleValidationFailures(failures);

            successes.stream().map(s -> {
                var docMap = s.getResult().get().getMap();
                if (s.processNetworkIdExists() && dnpHeaderData.getProcessNetworkId() != null) {
                    ((Map<String, String>) docMap.get(docMap.get(SCHEMA_ID)))
                            .put(PROCESS_NETWORK_ID, dnpHeaderData.getProcessNetworkId());
                }
                docMap.put(APP_NAME, dnpHeaderData.getAppName());
                docMap.put(DATASPACE, dnpHeaderData.getDataSpace());
                docMap.put(OWNER_ID, dnpHeaderData.getOwnerId());
                docMap.put(CONTEXTUAL_OWNER_ID, dnpHeaderData.getContextualOwner());
                String targetIndex = getIndexAliasByTypeAndAction(indexType, ElasticsearchActionType.WRITE);

                // For an existing data, instead of the write alias we need to know which index the they're from
                // and write it back to the original location
                if (s.getDocId() != null && idToIndexMap.get(s.getDocId()) != null) {
                    targetIndex = idToIndexMap.get(s.getDocId());
                }
                DocWriteRequest<?> req =
                        opType == DocWriteRequest.OpType.UPDATE
                                ? toUpdateRequest(targetIndex, docMap) : toIndexRequest(targetIndex, docMap, opType);
                return req;
            })
                    .forEachOrdered(request::add);
            return request;
        }).flatMap(request -> restHighLevelClientRx.rxBulkAsync(request, RequestOptions.DEFAULT));
    }

    /**
     * Get PIT (point in time) to perform pagination in Elasticsearch
     *
     * @param indexType elasticsearch indexType
     * @param timeInMinutes PIT validity length in minutes
     * @return PIT
     */
    public Single<String> getPIT(ESIndexTypeEnum indexType, int timeInMinutes) {

        var action = Single.fromCallable(() -> webClient
                .postAbs(ClientFactory.getElasticsearchEndpoint()
                        + String.format(PIT_POST_PATH,
                        getIndexAliasByTypeAndAction(indexType, ElasticsearchActionType.READ),
                        timeInMinutes))
                .as(BodyCodec.string()))
                .flatMap(request -> request.rxSendBuffer(Buffer.buffer(StringUtils.EMPTY)))
                .map(HttpResponse::body)
                .map(io.vertx.core.json.JsonObject::new)
                .map(response -> response.getString("id"));
        return wrapInMetricsSingle(action, ElasticsearchMetricsEnum.GET_PIT);
    }

    /**
     * Delete PIT (point in time) after Elasticsearch pagination done
     *
     * @param indexType elasticsearch indexType
     * @param pitId PIT validity length in minutes
     * @return boolean whether the deletion successful
     */
    public Single<Boolean> deletePIT(ESIndexTypeEnum indexType, String pitId) {
        var action = Single.fromCallable(() -> webClient
                .deleteAbs(ClientFactory.getElasticsearchEndpoint() + PIT_DELETE_PATH)
                .putHeader("content-type", "application/json")
                .as(BodyCodec.string()))
                .flatMap(request -> request.rxSendBuffer(Buffer.buffer(String.format(PIT_DELETE_BODY, pitId))))
                .map(HttpResponse::body)
                .map(io.vertx.core.json.JsonObject::new)
                .map(response -> response.getBoolean("succeeded"));
        return wrapInMetricsSingle(action, ElasticsearchMetricsEnum.DELETE_PIT);
    }

    private Map<String, Map<String, Object>> getDocMapWithLookupKey(
            List<ElasticsearchValidationResult> validationResults) {
        return validationResults.stream()
                .map(s -> s.getResult().get().getMap())
                .filter(mapItem -> mapItem.get("id") != null)
                .collect(Collectors.toMap(
                        mapItem -> generateDocId(mapItem.get(SCHEMA_ID).toString(), mapItem.get("id").toString()),
                        mapItem -> {
                            // need to convert JsonObject to map in the data node as well
                            var docMap = mapItem;
                            if (mapItem.get(mapItem.get(SCHEMA_ID)) instanceof JsonObject) {
                                var dataMap = ((JsonObject) mapItem.get(mapItem.get(SCHEMA_ID)))
                                        .getMap();
                                docMap.put(mapItem.get(SCHEMA_ID).toString(), dataMap);
                            }
                            return docMap;
                        }
                ));
    }
}
