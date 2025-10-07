package com.tracelink.dnp.sdk.context.worldview;

import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.api.context.solution.SolutionClient;
import com.tracelink.dnp.api.context.worldview.ElasticsearchClient;
import com.tracelink.dnp.api.context.worldview.elasticsearch.QueryObject;
import com.tracelink.dnp.api.context.worldview.elasticsearch.ESIndexTypeEnum;
import com.tracelink.dnp.sdk.context.worldview.common.DnpHeaderData;
import com.tracelink.dnp.sdk.context.worldview.common.WorldviewMetricRegistry;
import com.tracelink.dnp.sdk.context.worldview.result.ElasticsearchValidationResult;
import com.tracelink.dnp.sdk.context.worldview.utils.WvAccessControls;
import com.tracelink.dnp.sdk.exceptions.ElasticsearchValidationException;
import com.tracelink.dnp.sdk.exceptions.InternalException;
import com.tracelink.dnp.sdk.redis.RedisClient;
import com.tracelink.dnp.utils.functional.Try;
import com.tracelink.wv.utils.common.schema.ClientSchemaManager;
import com.tracelink.wv.utils.util.json.JsonUtils;
import org.elasticsearch.action.DocWriteRequest;
import org.elasticsearch.action.bulk.BulkRequest;
import org.elasticsearch.action.bulk.BulkResponse;
import org.elasticsearch.action.delete.DeleteRequest;
import org.elasticsearch.action.get.MultiGetRequest;
import org.elasticsearch.action.get.MultiGetResponse;
import org.elasticsearch.action.search.SearchRequest;
import org.elasticsearch.action.search.SearchResponse;
import org.elasticsearch.client.RequestOptions;
import org.elasticsearch.client.RestHighLevelClient;
import org.elasticsearch.index.query.QueryBuilders;
import org.elasticsearch.index.query.QueryStringQueryBuilder;
import org.elasticsearch.search.builder.SearchSourceBuilder;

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
    public Try<BulkResponse> index(ESIndexTypeEnum indexType, List<String> payload) {
        return indexInternal(indexType, payload, DocWriteRequest.OpType.INDEX);
    }

    /**
     * {@inheritDoc}
     */
    @Override
    public Try<BulkResponse> update(ESIndexTypeEnum indexType, List<String> payload) {
        return indexInternal(indexType, payload, DocWriteRequest.OpType.UPDATE);
    }

    /**
     * {@inheritDoc}
     */
    @Override
    public Try<BulkResponse> create(ESIndexTypeEnum indexType, List<String> payload) {
        return indexInternal(indexType, payload, DocWriteRequest.OpType.CREATE);
    }

    /**
     * {@inheritDoc}
     */
    @Override
    public Try<MultiGetResponse> get(ESIndexTypeEnum indexType, List<String> keys) {
        return Try.of(() -> {
            MultiGetRequest request = new MultiGetRequest();
            String indexAliasName = getIndexAliasByTypeAndAction(indexType, ElasticsearchActionType.READ);
            keys.stream()
                    .map(key -> new MultiGetRequest.Item(indexAliasName, key))
                    .forEach(request::add);
            return restHighLevelClient.mget(request, RequestOptions.DEFAULT);
        });
    }

    /**
     * {@inheritDoc}
     */
    @Override
    public Try<BulkResponse> delete(ESIndexTypeEnum indexType, List<String> keys) {
        return Try.of(() -> {
            BulkRequest request = new BulkRequest();
            String indexAliasName = getIndexAliasByTypeAndAction(indexType, ElasticsearchActionType.WRITE);
            keys.stream()
                    .map(key -> new DeleteRequest(indexAliasName, key))
                    .forEach(request::add);
            return restHighLevelClient.bulk(request, RequestOptions.DEFAULT);
        });
    }

    /**
     * {@inheritDoc}
     */
    @Override
    public Try<SearchResponse> search(ESIndexTypeEnum indexType, QueryObject queryObject) {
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
            return restHighLevelClient.search(searchRequest, RequestOptions.DEFAULT);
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
