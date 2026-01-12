package com.tracelink.dnp.sdk.context.worldview;

import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.api.context.solution.SolutionClient;
import com.tracelink.dnp.api.context.worldview.ElasticsearchClient;
import com.tracelink.dnp.api.context.worldview.elasticsearch.QueryObject;
import com.tracelink.dnp.api.context.worldview.elasticsearch.ESIndexTypeEnum;
import com.tracelink.dnp.sdk.context.worldview.common.DnpHeaderData;
import com.tracelink.dnp.sdk.context.worldview.common.WorldviewMetricRegistry;
import com.tracelink.dnp.sdk.context.worldview.result.ElasticsearchValidationResult;
import com.tracelink.dnp.sdk.context.worldview.rx.OS2ESResponseConverter;
import com.tracelink.dnp.sdk.context.worldview.utils.WvAccessControls;
import com.tracelink.dnp.sdk.exceptions.ElasticsearchValidationException;
import com.tracelink.dnp.sdk.exceptions.InternalException;
import com.tracelink.dnp.sdk.redis.RedisClient;
import com.tracelink.dnp.utils.functional.Try;
import com.tracelink.wv.utils.common.schema.ClientSchemaManager;
import com.tracelink.wv.utils.util.json.JsonUtils;
import org.opensearch.action.get.MultiGetResponse;
import org.opensearch.action.search.SearchResponse;
import org.opensearch.action.bulk.BulkResponse;
import org.opensearch.action.DocWriteRequest;
import org.opensearch.action.bulk.BulkRequest;
import org.opensearch.action.delete.DeleteRequest;
import org.opensearch.action.get.MultiGetRequest;
import org.opensearch.action.search.SearchRequest;
import org.opensearch.client.RequestOptions;
import org.opensearch.client.RestHighLevelClient;
import org.opensearch.index.query.QueryBuilders;
import org.opensearch.index.query.QueryStringQueryBuilder;
import org.opensearch.search.builder.SearchSourceBuilder;

import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.stream.Collectors;

public class ElasticsearchClientImpl extends BaseElasticsearchClient implements ElasticsearchClient {

    private final RestHighLevelClient restHighLevelClient;

    /**
     * Constructor
     * @param contextLogger the contextLogger
     * @param dnpHeaderData the eventHeaders
     * @param clientSchemaManager the clientSchemaManager
     * @param wvAccessControls access control wrapper object
     * @param restHighLevelClient restHighLevelClient used to communicate with ES
     * @param worldviewMetricRegistry worldviewRegistry
     * @param redisClient             redisClient instance
     * @param solutionClient          solutionClient instance
     */
    public ElasticsearchClientImpl(ContextLogger contextLogger,
                                   DnpHeaderData dnpHeaderData,
                                   ClientSchemaManager clientSchemaManager,
                                   WvAccessControls wvAccessControls,
                                   RestHighLevelClient restHighLevelClient,
                                   WorldviewMetricRegistry worldviewMetricRegistry,
                                   RedisClient redisClient,
                                   SolutionClient solutionClient) {
        super(contextLogger, dnpHeaderData, clientSchemaManager, wvAccessControls, worldviewMetricRegistry, redisClient,
                solutionClient);
        this.restHighLevelClient = restHighLevelClient;
    }

    /**
     * {@inheritDoc}
     */
    @Override
    public Try<org.elasticsearch.action.bulk.BulkResponse> index(ESIndexTypeEnum indexType, List<String> payload) {
        return indexInternal(indexType, payload, DocWriteRequest.OpType.INDEX)
                .flatMap(osResp -> Try.of(() ->
                        OS2ESResponseConverter.convertBulkResponse(osResp, contextLogger)));
    }

    /**
     * {@inheritDoc}
     */
    @Override
    public Try<org.elasticsearch.action.bulk.BulkResponse> update(ESIndexTypeEnum indexType, List<String> payload) {
        return indexInternal(indexType, payload, DocWriteRequest.OpType.UPDATE)
                .flatMap(osResp -> Try.of(() ->
                        OS2ESResponseConverter.convertBulkResponse(osResp, contextLogger)));
    }

    /**
     * {@inheritDoc}
     */
    @Override
    public Try<org.elasticsearch.action.bulk.BulkResponse> create(ESIndexTypeEnum indexType, List<String> payload) {
        return indexInternal(indexType, payload, DocWriteRequest.OpType.CREATE)
                .flatMap(osResp -> Try.of(() ->
                        OS2ESResponseConverter.convertBulkResponse(osResp, contextLogger)));
    }

    /**
     * {@inheritDoc}
     */
    @Override
    public Try<org.elasticsearch.action.get.MultiGetResponse> get(ESIndexTypeEnum indexType, List<String> keys) {
        return Try.of(() -> {
            MultiGetRequest request = new MultiGetRequest();
            String indexAliasName = getIndexAliasByTypeAndAction(indexType, ElasticsearchActionType.READ);
            keys.stream()
                    .map(key -> new MultiGetRequest.Item(indexAliasName, key))
                    .forEach(request::add);
            MultiGetResponse osResp =
                    restHighLevelClient.mget(request, RequestOptions.DEFAULT);
            return OS2ESResponseConverter.convertMultiGetResponse(osResp, contextLogger);
        });
    }

    /**
     * {@inheritDoc}
     */
    @Override
    public Try<org.elasticsearch.action.bulk.BulkResponse> delete(ESIndexTypeEnum indexType, List<String> keys) {
        return Try.of(() -> {
            BulkRequest request = new BulkRequest();
            String indexAliasName = getIndexAliasByTypeAndAction(indexType, ElasticsearchActionType.WRITE);
            keys.stream()
                    .map(key -> new DeleteRequest(indexAliasName, key))
                    .forEach(request::add);
            BulkResponse osResp =
                    restHighLevelClient.bulk(request, RequestOptions.DEFAULT);
            return OS2ESResponseConverter.convertBulkResponse(osResp, contextLogger);
        });
    }

    /**
     * {@inheritDoc}
     */
    @Override
    public Try<org.elasticsearch.action.search.SearchResponse> search(ESIndexTypeEnum indexType,
                                                                      QueryObject queryObject) {
        return Try.of(() -> {
            SearchSourceBuilder searchSourceBuilder = new SearchSourceBuilder();
            QueryStringQueryBuilder queryStringBuilder =
                    constructQueryStringParams(
                            QueryBuilders.queryStringQuery("(" + queryObject.getQueryStringQuery() + ") AND "
                                    + "schemaId:\"" + queryObject.getSchemaId() + "\""),
                            queryObject);

            searchSourceBuilder.query(queryStringBuilder);

            SearchRequest searchRequest = new SearchRequest()
                    .indices(getIndexAliasByTypeAndAction(indexType, ElasticsearchActionType.READ))
                    .source(searchSourceBuilder);
            SearchResponse osResp =
                    restHighLevelClient.search(searchRequest, RequestOptions.DEFAULT);
            return OS2ESResponseConverter.convertSearchResponse(osResp, contextLogger);
        });
    }

    private Try<BulkResponse> indexInternal(ESIndexTypeEnum indexType,
                                            List<String> payload,
                                            DocWriteRequest.OpType opType) {
        return Try.of(() -> {
            BulkRequest request = new BulkRequest();

            Map<Boolean, List<ElasticsearchValidationResult>> toJson = payload.stream()
                    .map(input -> {
                        try {
                            return validateDoc(JsonUtils.fromString(input), opType, clientSchemaManager, indexType)
                                    .blockingGet();
                        } catch (Exception e) {
                            throw new InternalException(e);
                        }
                    })
                    .collect(Collectors.partitioningBy(vr -> vr.getResult().isSuccess()));

            List<ElasticsearchValidationResult> successes = toJson.getOrDefault(Boolean.TRUE, Collections.emptyList());
            List<ElasticsearchValidationResult> failures = toJson.getOrDefault(Boolean.FALSE, Collections.emptyList());

            if (failures.size() > 0) {
                throw new ElasticsearchValidationException("unable to validate 1 or more supplied input", failures);
            }

            successes.stream().map(s -> s.getResult().get().getMap())
                    .map(mitem -> {
                        var docId = new StringBuilder();
                        DocWriteRequest<?> req =
                                opType == DocWriteRequest.OpType.UPDATE
                                        ? toUpdateRequest(
                                                getIndexAliasByTypeAndAction(indexType,
                                                        ElasticsearchActionType.WRITE), mitem, docId) :
                                        toIndexRequest(
                                                getIndexAliasByTypeAndAction(indexType,
                                                        ElasticsearchActionType.WRITE), mitem, opType, docId);
                        return req;
                    })
                    .forEachOrdered(request::add);
            return restHighLevelClient.bulk(request, RequestOptions.DEFAULT);
        });
    }
}
