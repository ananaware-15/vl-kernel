package com.tracelink.dnp.sdk.context.worldview.rx;

import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.api.context.worldview.elasticsearch.ESIndexTypeEnum;
import com.tracelink.dnp.api.context.worldview.elasticsearch.QueryObject;
import com.tracelink.dnp.api.context.worldview.rx.ElasticsearchClientRx;
import com.tracelink.dnp.api.exceptions.BadRequestException;
import com.tracelink.dnp.sdk.context.worldview.BaseElasticsearchClient;
import com.tracelink.dnp.sdk.context.worldview.common.DnpHeaderData;
import com.tracelink.dnp.sdk.context.worldview.result.ElasticsearchValidationResult;
import com.tracelink.dnp.sdk.context.worldview.utils.WvAccessControls;
import com.tracelink.dnp.sdk.exceptions.ElasticsearchValidationException;
import com.tracelink.dnp.utils.parser.JsonObject;
import com.tracelink.wv.utils.schema.SchemaValidator;
import io.reactiverse.elasticsearch.client.reactivex.RestHighLevelClient;
import io.reactivex.Single;
import org.apache.commons.lang3.tuple.Pair;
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
import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.common.xcontent.NamedXContentRegistry;
import org.elasticsearch.common.xcontent.XContentFactory;
import org.elasticsearch.common.xcontent.XContentParser;
import org.elasticsearch.common.xcontent.XContentType;
import org.elasticsearch.index.query.MatchQueryBuilder;
import org.elasticsearch.index.query.QueryBuilders;
import org.elasticsearch.index.reindex.BulkByScrollResponse;
import org.elasticsearch.index.reindex.DeleteByQueryRequest;
import org.elasticsearch.search.SearchModule;
import org.elasticsearch.search.builder.SearchSourceBuilder;
import org.elasticsearch.search.fetch.subphase.FetchSourceContext;

import java.util.ArrayList;
import java.util.Arrays;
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

    /**
     * Constructor
     * @param contextLogger the contextLogger
     * @param dnpHeaderData the dnpHeaderData
     * @param schemaValidator the schemaValidator to use
     * @param wvAccessControls access control wrapper object
     * @param restHighLevelClientRx restHighLevelClientRx used to communicate with ES
     * @param restHighLevelClient non-rx restHighLevelClient used to communicate with ES
     */
    public ElasticsearchClientRxImpl(ContextLogger contextLogger,
                                     DnpHeaderData dnpHeaderData,
                                     SchemaValidator schemaValidator,
                                     WvAccessControls wvAccessControls,
                                     RestHighLevelClient restHighLevelClientRx,
                                     org.elasticsearch.client.RestHighLevelClient restHighLevelClient
    ) {
        super(contextLogger, dnpHeaderData, schemaValidator, wvAccessControls);
        this.restHighLevelClientRx = restHighLevelClientRx;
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
    public Single<BulkResponse> index(ESIndexTypeEnum indexType, List<String> payload) {
        return indexInternal(indexType, payload, DocWriteRequest.OpType.INDEX);
    }

    /**
     * {@inheritDoc}
     */
    @Override
    public Single<BulkResponse> update(ESIndexTypeEnum indexType, List<String> payload) {
        return indexInternal(indexType, payload, DocWriteRequest.OpType.UPDATE);
    }

    /**
     * {@inheritDoc}
     */
    @Override
    public Single<BulkResponse> create(ESIndexTypeEnum indexType, List<String> payload) {
        return indexInternal(indexType, payload, DocWriteRequest.OpType.CREATE);
    }

    /**
     * {@inheritDoc}
     */
    public Single<MultiGetResponse> get(ESIndexTypeEnum indexType, List<String> keys) {
        return Single.fromCallable(() -> {
            MultiGetRequest request = new MultiGetRequest();
            String indexName = getIndexByType(indexType);
            keys.stream()
                    .map(key -> new MultiGetRequest.Item(indexName, key)
                            .fetchSourceContext(new FetchSourceContext(
                                    true,
                                    new String[]{},
                                    new String[]{APP_NAME,DATASPACE})))
                    .forEach(request::add);
            return request;
        }).flatMap(request -> restHighLevelClientRx.rxMgetAsync(request, RequestOptions.DEFAULT));
    }

    /**
     * {@inheritDoc}
     */
    public Single<BulkResponse> delete(ESIndexTypeEnum indexType, List<String> keys) {
        return Single.fromCallable(() -> {
            BulkRequest request = new BulkRequest();
            String indexName = getIndexByType(indexType);
            keys.stream()
                    .map(key -> new DeleteRequest(indexName, key))
                    .forEach(request::add);
            return request;
        }).flatMap(request -> restHighLevelClientRx.rxBulkAsync(request, RequestOptions.DEFAULT));
    }

    /**
     * {@inheritDoc}
     */
    @Override
    public Single<SearchResponse> search(ESIndexTypeEnum indexType, QueryObject queryObject) {
        return Single.fromCallable(() -> {
            var queryStringSB = new StringBuilder();

            if (!isEmpty(queryObject.getSchemaId())) {
                queryStringSB.append(SCHEMA_ID).append(":\"").append(queryObject.getSchemaId()).append("\"");
            } else {
                throw new BadRequestException(SCHEMA_ID + " cannot be empty");
            }

            if (!isEmpty(queryObject.getQueryStringQuery())) {
                queryStringSB.append(" AND (").append(queryObject.getQueryStringQuery()).append(")");
            }

            var queryStringBuilder =
                    constructQueryStringParams(
                            QueryBuilders.queryStringQuery(queryStringSB.toString()),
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
                SearchModule searchModule = new SearchModule(Settings.EMPTY, false, Collections.emptyList());
                XContentParser parser = XContentFactory
                        .xContent(XContentType.JSON)
                        .createParser(new NamedXContentRegistry(searchModule.getNamedXContents()),
                                null,
                                aggregationQuery);
                searchSourceBuilder.parseXContent(parser);
            }

            searchSourceBuilder.fetchSource(new String[]{}, new String[]{APP_NAME, DATASPACE});

            var searchRequest = new SearchRequest()
                    .indices(getIndexByType(indexType))
                    .source(searchSourceBuilder);

            return searchRequest;
        }).flatMap(searchRequest -> restHighLevelClientRx.rxSearchAsync(searchRequest, RequestOptions.DEFAULT));

    }

    /**
     * Delete all the documents for a given application specified in the header for a given index
     * @param indexType elasticsearch indexType
     * @return ES response object {@code Single<{@link BulkByScrollResponse}>}
     */
    public Single<BulkByScrollResponse> deleteByApp(ESIndexTypeEnum indexType) {
        DeleteByQueryRequest deleteByQueryRequest = new DeleteByQueryRequest(getIndexByType(indexType))
                .setQuery(new MatchQueryBuilder(APP_NAME, dnpHeaderData.getAppName()));
        return restHighLevelClientRx.rxDeleteByQueryAsync(deleteByQueryRequest, RequestOptions.DEFAULT);
    }

    /**
     * Delete all the documents for a given dataspace specified in the header for a given index
     * @param indexType elasticsearch indexType
     * @return ES response object {@code Single<{@link BulkByScrollResponse}>}
     */
    public Single<BulkByScrollResponse> deleteByDataspace(ESIndexTypeEnum indexType) {
        DeleteByQueryRequest deleteByQueryRequest = new DeleteByQueryRequest(getIndexByType(indexType))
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
            List<ElasticsearchValidationResult> validationFailures =
                    toJson.getOrDefault(Boolean.FALSE, Collections.emptyList());

            // filter for all the documents that have id field
            List<String> docIds = successes.stream()
                    .map(s -> s.getResult().get().getMap())
                    .filter(mapItem -> mapItem.get("id") != null)
                    .map(mapItem -> String.format("%s%s", mapItem.get(SCHEMA_ID), mapItem.get("id")))
                    .collect(Collectors.toList());

            List<ElasticsearchValidationResult> schemaVersionFailures = Collections.emptyList();
            List<ElasticsearchValidationResult> accessControlFailures = Collections.emptyList();

            if (docIds.size() > 0) {
                MultiGetRequest multiGetRequest = new MultiGetRequest();
                String indexName = getIndexByType(indexType);
                docIds.stream()
                        .map(key -> new MultiGetRequest.Item(indexName, key))
                        .forEach(multiGetRequest::add);

                // perform a multiget and for those comes back with matching documents, we do version check
                Map<String, Map<String, Object>> indexedDocMap =
                        Arrays.stream(restHighLevelClient.mget(multiGetRequest, RequestOptions.DEFAULT).getResponses())
                                .filter(resp -> resp.getResponse().isExists())
                                .collect(Collectors.toMap(
                                        resp -> resp.getResponse().getId(),
                                        resp -> resp.getResponse().getSourceAsMap()
                                ));

                Map<String, Integer> schemaVersionMap = indexedDocMap.entrySet().stream()
                        .collect(Collectors.toMap(
                                Map.Entry::getKey,
                                e -> (Integer) e.getValue().get(SCHEMA_VERSION)));


                Map<Boolean, List<ElasticsearchValidationResult>> schemaVersionCheck = successes.stream()
                        .map(validationResult -> {
                            JsonObject docJsonObject = validationResult.getResult().get();
                            Map<String, Object> docMap = docJsonObject.getMap();
                            String docId = String.format("%s%s", docMap.get(SCHEMA_ID), docMap.get("id"));
                            return Pair.of(docId, docJsonObject.toString());
                        })
                        .filter(pair -> schemaVersionMap.get(pair.getLeft()) != null)
                        .map(pair -> validateVersion(pair.getRight(), schemaVersionMap.get(pair.getLeft())))
                        .collect(Collectors.partitioningBy(vr -> vr.getResult().isSuccess()));


                schemaVersionFailures = schemaVersionCheck.getOrDefault(Boolean.FALSE, Collections.emptyList());

                Map<String, Map<String, String>> accessControlMap = indexedDocMap.entrySet().stream()
                        .collect(Collectors.toMap(
                                Map.Entry::getKey,
                                e -> {
                                    Map<String, String> accessControl =
                                            Map.of(OWNER_ID, e.getValue().get(OWNER_ID).toString(),
                                                    OBJECT_TYPE, e.getValue().get(OBJECT_TYPE).toString());
                                    if (e.getValue().get(PARTNER_NODE_ID) != null) {
                                        accessControl.put(
                                                PARTNER_NODE_ID,
                                                e.getValue().get(PARTNER_NODE_ID).toString());
                                    }
                                    return accessControl;
                                }
                        ));

                Map<Boolean, List<ElasticsearchValidationResult>> accessControlCheck = successes.stream()
                        .map(validationResult -> {
                            JsonObject docJsonObject = validationResult.getResult().get();
                            Map<String, Object> docMap = docJsonObject.getMap();
                            String docId = String.format("%s%s", docMap.get(SCHEMA_ID), docMap.get("id"));
                            return Pair.of(docId, docJsonObject.toString());
                        })
                        .filter(pair -> accessControlMap.get(pair.getLeft()) != null)
                        .map(pair -> validateAccessControl(pair.getRight(), accessControlMap.get(pair.getLeft())))
                        .collect(Collectors.partitioningBy(vr -> vr.getResult().isSuccess()));

                accessControlFailures = accessControlCheck.getOrDefault(Boolean.FALSE, Collections.emptyList());

            }

            List<ElasticsearchValidationResult> failures = Stream.concat(
                    Stream.concat(validationFailures.stream(), schemaVersionFailures.stream()),
                    accessControlFailures.stream())
                    .collect(Collectors.toList());

            if (failures.size() > 0) {
                List<String> failureMessages = new ArrayList<>();
                failures.stream().map(failure -> failure.getResult()
                        .getOrElseGet(ex -> {
                            failureMessages.add(String.format("Input: %s -- %s: %s",
                                    failure.getInputToValidateSummary(100),
                                    ex.getClass().getSimpleName(),
                                    ex.getMessage()));
                            return new JsonObject();
                        })).collect(Collectors.toList());

                String errorMessage = String.format("unable to validate 1 or more supplied docs: %s",
                        Arrays.toString(failureMessages.toArray()));
                throw new BadRequestException(errorMessage,
                        new ElasticsearchValidationException(errorMessage, failures));
            }

            successes.stream().map(s -> {
                var docMap = s.getResult().get().getMap();
                if (s.processNetworkIdExists() && dnpHeaderData.getProcessNetworkId() != null) {
                    ((Map<String, String>) docMap.get(SCHEMA_ID))
                            .put(PROCESS_NETWORK_ID, dnpHeaderData.getProcessNetworkId());
                }
                return docMap;
            }).map(mitem -> {
                mitem.put(APP_NAME, dnpHeaderData.getAppName());
                mitem.put(DATASPACE, dnpHeaderData.getDataSpace());
                mitem.put(OWNER_ID, dnpHeaderData.getOwnerId());
                DocWriteRequest<?> req =
                        opType == DocWriteRequest.OpType.UPDATE
                                ? toUpdateRequest(getIndexByType(indexType), mitem) :
                                toIndexRequest(getIndexByType(indexType), mitem, opType);
                return req;
            })
                    .forEachOrdered(request::add);
            return request;
        }).flatMap(request -> restHighLevelClientRx.rxBulkAsync(request, RequestOptions.DEFAULT));
    }
}
