package com.tracelink.dnp.sdk.context.worldview.rx;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ArrayNode;
import com.fasterxml.jackson.databind.node.ObjectNode;
import com.tracelink.bedrock.utils.RerankingUtils;
import com.tracelink.dnp.api.context.headers.Headers;
import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.api.context.rx.DnpContextRx;
import com.tracelink.dnp.api.context.worldview.elasticsearch.ESApiVersionEnum;
import com.tracelink.dnp.api.context.worldview.elasticsearch.ESIndexTypeEnum;
import com.tracelink.dnp.api.context.worldview.elasticsearch.ESLogicalOperatorEnum;
import com.tracelink.dnp.api.context.worldview.elasticsearch.SemanticSearchQuery;
import com.tracelink.dnp.api.context.worldview.elasticsearch.QueryObject;
import com.tracelink.dnp.api.context.worldview.rx.ElasticsearchClientRx;
import com.tracelink.dnp.api.context.worldview.tldb.query.Query;
import com.tracelink.dnp.api.exceptions.AccessDeniedException;
import com.tracelink.dnp.api.exceptions.BadRequestException;
import com.tracelink.dnp.api.exceptions.InternalServerErrorException;
import com.tracelink.dnp.api.exceptions.NotFoundException;
import com.tracelink.dnp.api.messages.v2.payload.MessageOptions;
import com.tracelink.dnp.api.messages.v2.payload.PartitionGroupConfiguration;
import com.tracelink.dnp.featureflags.FeatureToggleClient;
import com.tracelink.dnp.pojos.opensearchmanager.opensearchbulkrequestv2.Data;
import com.tracelink.dnp.pojos.opensearchmanager.opensearchbulkrequestv2.OpensearchManagerOpensearchBulkRequestV2;
import com.tracelink.dnp.pojos.opensearchmanager.opensearchbulkrequestv2.OpensearchPayload;
import com.tracelink.dnp.sdk.context.worldview.BaseElasticsearchClient;
import com.tracelink.dnp.sdk.context.worldview.ElasticsearchActionType;
import com.tracelink.dnp.sdk.context.worldview.common.DnpHeaderData;
import com.tracelink.dnp.sdk.context.worldview.common.DnpHeaderDataAdapter;
import com.tracelink.dnp.sdk.context.worldview.common.ElasticsearchMetricsEnum;
import com.tracelink.dnp.sdk.context.worldview.common.WorldviewMetricRegistry;
import com.tracelink.dnp.sdk.context.worldview.factory.ElasticsearchClientRxFactory;
import com.tracelink.dnp.sdk.context.worldview.result.ElasticsearchValidationResult;
import com.tracelink.dnp.sdk.context.worldview.utils.ElasticsearchCustomizationCache;
import com.tracelink.dnp.sdk.context.worldview.utils.ElasticsearchIndexGenerator;
import com.tracelink.dnp.sdk.context.worldview.utils.ElasticsearchUtils;
import com.tracelink.dnp.sdk.context.worldview.utils.LuceneToOpenSearchQueryConverter;
import com.tracelink.dnp.sdk.context.worldview.utils.QueryStringQueryToDSLConverter;
import com.tracelink.dnp.sdk.context.worldview.utils.SemanticSearchToOpenSearchQueryConverter;
import com.tracelink.dnp.sdk.context.worldview.utils.WvAccessControls;
import com.tracelink.dnp.sdk.context.worldview.utils.WvUtils;
import com.tracelink.dnp.sdk.exceptions.InternalException;
import com.tracelink.dnp.sdk.redis.RedisClient;
import com.tracelink.dnp.utils.DnpUtils;
import com.tracelink.dnp.utils.parser.Json;
import com.tracelink.dnp.utils.parser.JsonObject;
import com.tracelink.wv.client.exception.WvClientException;
import com.tracelink.wv.utils.common.model.index.IndexMode;
import com.tracelink.wv.utils.common.schema.ClientSchemaManager;
import com.tracelink.wv.utils.common.schema.IndexDef;
import com.tracelink.wv.utils.common.schema.Schema;
import com.tracelink.wv.utils.util.Guid;
import com.tracelink.wv.utils.util.json.JsonUtils;
import com.tracelink.wv.utils.util.schema.SubTypeUtils;
import io.reactivex.Completable;
import io.reactivex.Flowable;
import io.reactivex.Observable;
import io.reactivex.Single;
import io.reactivex.schedulers.Schedulers;
import org.apache.commons.collections4.CollectionUtils;
import org.apache.commons.lang3.ArrayUtils;
import org.apache.commons.lang3.StringUtils;
import org.apache.commons.lang3.tuple.Pair;
import org.apache.commons.lang3.tuple.Triple;
import org.apache.lucene.search.TotalHits;
import org.apache.lucene.search.join.ScoreMode;
import org.elasticsearch.action.search.SearchResponseSections;
import org.opensearch.OpenSearchException;
import org.opensearch.action.DocWriteRequest;
import org.opensearch.action.admin.indices.alias.get.GetAliasesRequest;
import org.opensearch.action.bulk.BulkItemResponse;
import org.opensearch.action.bulk.BulkRequest;
import org.opensearch.action.bulk.BulkResponse;
import org.opensearch.action.delete.DeleteRequest;
import org.opensearch.action.delete.DeleteResponse;
import org.opensearch.action.get.GetResponse;
import org.opensearch.action.get.MultiGetItemResponse;
import org.opensearch.action.get.MultiGetRequest;
import org.opensearch.action.get.MultiGetResponse;
import org.opensearch.action.index.IndexResponse;
import org.opensearch.action.search.SearchRequest;
import org.opensearch.action.search.SearchResponse;
import org.opensearch.client.GetAliasesResponse;
import org.opensearch.client.RequestOptions;
import org.opensearch.common.xcontent.XContentFactory;
import org.opensearch.core.common.bytes.BytesReference;
import org.opensearch.core.index.shard.ShardId;
import org.opensearch.core.xcontent.XContentBuilder;
import org.opensearch.index.get.GetResult;
import org.opensearch.index.query.BoolQueryBuilder;
import org.opensearch.index.query.MatchQueryBuilder;
import org.opensearch.index.query.MultiMatchQueryBuilder;
import org.opensearch.index.query.NestedQueryBuilder;
import org.opensearch.index.query.Operator;
import org.opensearch.index.query.QueryBuilder;
import org.opensearch.index.query.QueryBuilders;
import org.opensearch.index.query.QueryStringQueryBuilder;
import org.opensearch.index.query.RangeQueryBuilder;
import org.opensearch.index.reindex.BulkByScrollResponse;
import org.opensearch.index.reindex.DeleteByQueryRequest;
import org.opensearch.search.SearchHit;
import org.opensearch.search.builder.SearchSourceBuilder;
import org.opensearch.search.fetch.subphase.FetchSourceContext;

import java.io.IOException;
import java.time.ZonedDateTime;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.TimeZone;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import java.util.stream.Collectors;
import java.util.stream.IntStream;
import java.util.stream.Stream;

import static com.tracelink.dnp.sdk.context.worldview.utils.ElasticsearchUtils.performCommonCustomAttributeSubstitution;
import static com.tracelink.dnp.sdk.utils.GlobalConstants.TL_4717_OPENSEARCH_BATCH_PROCESSING;
import static com.tracelink.dnp.sdk.utils.GlobalConstants.TL_67844_DISABLE_UNBOUNDED_QUERIES_FOR_WRITE_ONCE;
import static com.tracelink.dnp.sdk.utils.GlobalConstants.TL_73449_WV_ES_ENABLE_DOC_EXISTENCE_CHECK_ON_CREATE;
import static com.tracelink.dnp.sdk.utils.GlobalConstants.TL_73449_WV_ES_ENABLE_DOC_EXISTENCE_CHECK_ON_UPDATE;
import static com.tracelink.dnp.sdk.utils.GlobalConstants.TL_89156_WV_ES_ENABLE_DSL_BASED_QUERY_STRING_PARSING;
import static io.reactivex.Single.defer;
import static org.apache.commons.lang3.StringUtils.isEmpty;
import static software.amazon.awssdk.profiles.ProfileProperty.REGION;

/**
 * An Elasticsearch client reactive based api.
 */
public class ElasticsearchClientRxImpl extends BaseElasticsearchClient implements ElasticsearchClientRx {

    private org.opensearch.client.RestHighLevelClient restHighLevelClient;
    private final ElasticsearchClientRxFactory factory;
    private final DnpContextRx dnpContextRx;
    private final ClientSchemaManager vdbClientSchemaManager;

    private static final ConcurrentHashMap<String, String> INDEX_CACHE = new ConcurrentHashMap<>();
    private static final ScheduledExecutorService SCHEDULER = Executors.newScheduledThreadPool(1);
    private static final Map<ESIndexTypeEnum, ClientSchemaManager> SCHEMA_MANAGERS = new HashMap<>();
    private static final ObjectMapper OBJECT_MAPPER = Json.IMPL.getMapper();

    private static final Set<String> VECTOR_WRITE_WHITELIST_APPS  = Set.of("datamesh-pipeline-manager");
    private static final Set<String> VECTOR_DELETE_WHITELIST_APPS = Set.of("datamesh-pipeline-manager");
    private static final Set<String> VECTOR_SEARCH_WHITELIST_APPS = Set.of("semantic-search-manager");
    private static final Set<String> VECTOR_GET_WHITELIST_APPS = Set.of("datamesh-pipeline-manager",
            "semantic-search-manager");

    /**
     * Constructor
     *
     * @param contextLogger           the contextLogger
     * @param dnpHeaderData           the dnpHeaderData
     * @param clientSchemaManager         the clientSchemaManager to use
     * @param vdbClientSchemaManager         the clientSchemaManager for vdb
     * @param wvAccessControls        access control wrapper object
     * @param restHighLevelClient     non-rx restHighLevelClient used to communicate with ES
     * @param worldviewMetricRegistry worldviewRegistry
     * @param redisClient             redisClient instance
     * @param dnpContextRx            dnpContextRx instance
     * @param factory                 elasticsearchClientRxFactory instance
     */
    public ElasticsearchClientRxImpl(ContextLogger contextLogger,
                                     DnpHeaderData dnpHeaderData,
                                     ClientSchemaManager clientSchemaManager,
                                     ClientSchemaManager vdbClientSchemaManager,
                                     WvAccessControls wvAccessControls,
                                     org.opensearch.client.RestHighLevelClient restHighLevelClient,
                                     WorldviewMetricRegistry worldviewMetricRegistry,
                                     RedisClient redisClient,
                                     DnpContextRx dnpContextRx,
                                     ElasticsearchClientRxFactory factory
    ) {
        super(contextLogger, dnpHeaderData, clientSchemaManager, wvAccessControls,
                worldviewMetricRegistry, redisClient, dnpContextRx.solution(), dnpContextRx.transport().events());
        this.restHighLevelClient = restHighLevelClient;
        this.factory = factory;
        this.dnpContextRx = dnpContextRx;
        this.vdbClientSchemaManager = vdbClientSchemaManager;
        this.SCHEMA_MANAGERS.put(ESIndexTypeEnum.VECTOR, vdbClientSchemaManager);
        this.SCHEMA_MANAGERS.put(ESIndexTypeEnum.MUTABLE, clientSchemaManager);
        this.SCHEMA_MANAGERS.put(ESIndexTypeEnum.WRITE_ONCE, clientSchemaManager);
    }

    /**
     * Create a copy of this ElasticsearchClientRx with new context and headers.
     *
     * @param context - DNP context
     * @param headers - New headers
     * @return New ElasticsearchClientRx instance
     */
    public ElasticsearchClientRx clone(DnpContextRx context, Headers headers) {
        return new ElasticsearchClientRxFactory(context.log(),
                DnpHeaderDataAdapter.from(headers.event()),
                factory.getModuleContext(),
                factory.getVertx(),
                WvAccessControls.create(wvAccessControls.getTokenClient(),
                        wvAccessControls.isLinkingOn(),
                        factory.getModuleContext().getLinkingOff(),
                        context.log()),
                factory.getRedisClient(),
                context).createClient();
    }

    /**
     * Checks whether a given error indicates a token expiry issue and updates a retry flag accordingly.
     *
     * @param err                    The Throwable error to be checked.
     * @param isRetryWithNewESClient An AtomicBoolean flag indicating whether a retry with a new Elasticsearch client
     *                               is required.
     * @return True if the error indicates token expiry and a retry is set to true, otherwise false.
     */
    private boolean isTokenExpiryError(Throwable err, AtomicBoolean isRetryWithNewESClient) {
        if (!isRetryWithNewESClient.get() && err instanceof org.opensearch.OpenSearchStatusException) {
            // Check if the error is due to an expired security token.
            if (err.getCause() != null && err.getCause().getMessage().contains("The security token included"
                    + " in the request is expired")) {
                isRetryWithNewESClient.set(true);
                contextLogger.debug("OPENSEARCH: The security token is expired. Handle the token"
                        + " refresh or re-authentication here.", err);
                return true; // Retry with a new client.
            }
        }
        contextLogger.error("OPENSEARCH: Error other than token expiry", err);
        return false; // Do not retry.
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
     * @param indexType  type of ES index to write to
     * @param payload    list of json documents (each as String), to be indexed
     * @param apiVersion The version of WV ES API
     * @return A Single {@link BulkResponse} object containing the information returned by Amazon elasticsearch for
     *     the index request.
     */
    public Single<org.elasticsearch.action.bulk.BulkResponse> index(ESIndexTypeEnum indexType, List<String> payload,
                                                                    ESApiVersionEnum apiVersion) {
        // Use a flag to determine whether to retry with a new OpenSearch client if the token is expired.
        AtomicBoolean isRetryWithNewESClient = new AtomicBoolean(false);

        Single<org.elasticsearch.action.bulk.BulkResponse> action =
                validateAccessAndInitialize(indexType, VECTOR_WRITE_WHITELIST_APPS, isRetryWithNewESClient)
                .andThen(Single.defer(() -> indexInternal(indexType, payload, DocWriteRequest.OpType.INDEX, apiVersion,
                        false)))
                .retry(err -> isTokenExpiryError(err, isRetryWithNewESClient))
                .map(resp -> OS2ESResponseConverter.convertBulkResponse(resp, contextLogger));

        return wrapInMetricsSingle(action, ElasticsearchMetricsEnum.INDEX);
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
     * @param indexType  type of ES index to write to
     * @param payload    list of json documents (each as String), to be indexed
     * @param apiVersion The version of WV ES API
     * @param isTLS3Request checks if the request is from tls3
     * @return A Single {@link BulkResponse} object containing the information returned by Amazon elasticsearch for
     *     the index request.
     */
    public Single<org.elasticsearch.action.bulk.BulkResponse> index(ESIndexTypeEnum indexType,
                                                                    List<String> payload,
                                                                    ESApiVersionEnum apiVersion,
                                                                    Boolean isTLS3Request) {
        // Use a flag to determine whether to retry with a new OpenSearch client if the token is expired.
        AtomicBoolean isRetryWithNewESClient = new AtomicBoolean(false);

        Single<org.elasticsearch.action.bulk.BulkResponse> action =
                validateAccessAndInitialize(indexType, VECTOR_WRITE_WHITELIST_APPS, isRetryWithNewESClient)
                .andThen(Single.defer(() -> indexInternal(indexType, payload, DocWriteRequest.OpType.INDEX, apiVersion,
                        isTLS3Request)))
                .retry(err -> isTokenExpiryError(err, isRetryWithNewESClient))
                .map(resp -> OS2ESResponseConverter.convertBulkResponse(resp, contextLogger));

        return wrapInMetricsSingle(action, ElasticsearchMetricsEnum.INDEX);
    }

    /**
     * Indexes documents for ICS client with OpenSearch token-expiry handling.
     * This method wraps {@link #indexInternal} to retry the operation when the
     * OpenSearch security token expires. It intentionally does not apply metrics
     * or response conversion.
     *
     * @param indexType  the Elasticsearch index type
     * @param payload    the list of documents to be indexed
     * @param opType     the index operation type (INDEX, CREATE, UPDATE)
     * @param apiVersion the API version to use
     * @return a {@link Single} emitting the OpenSearch {@link BulkResponse}
     */
    public Single<BulkResponse> indexForICS(
            ESIndexTypeEnum indexType,
            List<String> payload,
            DocWriteRequest.OpType opType,
            ESApiVersionEnum apiVersion) {

        AtomicBoolean isRetryWithNewESClient = new AtomicBoolean(false);

        return validateAccessAndInitialize(indexType, VECTOR_WRITE_WHITELIST_APPS, isRetryWithNewESClient)
                .andThen(Single.defer(() -> indexInternal(indexType, payload, opType, apiVersion, true)))
                .retry(err -> isTokenExpiryError(err, isRetryWithNewESClient));
    }

    /**
     * {@inheritDoc}
     */
    @Override
    public Single<org.elasticsearch.action.bulk.BulkResponse> update(ESIndexTypeEnum indexType, List<String> payload,
                                                                     ESApiVersionEnum apiVersion) {
        // Use a flag to determine whether to retry with a new OpenSearch client if the token is expired.
        AtomicBoolean isRetryWithNewESClient = new AtomicBoolean(false);

        Single<org.elasticsearch.action.bulk.BulkResponse> action =
                validateAccessAndInitialize(indexType, VECTOR_WRITE_WHITELIST_APPS, isRetryWithNewESClient)
                .andThen(Single.defer(() -> indexInternal(indexType, payload, DocWriteRequest.OpType.UPDATE, apiVersion,
                        false)))
                .retry(err -> isTokenExpiryError(err, isRetryWithNewESClient))
                .map(resp -> OS2ESResponseConverter.convertBulkResponse(resp, contextLogger));

        return wrapInMetricsSingle(action, ElasticsearchMetricsEnum.UPDATE);
    }



    /**
     * {@inheritDoc}
     */
    @Override
    public Single<org.elasticsearch.action.bulk.BulkResponse> create(ESIndexTypeEnum indexType, List<String> payload,
                                                                     ESApiVersionEnum apiVersion) {
        // Use a flag to determine whether to retry with a new OpenSearch client if the token is expired.
        AtomicBoolean isRetryWithNewESClient = new AtomicBoolean(false);

        Single<org.elasticsearch.action.bulk.BulkResponse> action =
                validateAccessAndInitialize(indexType, VECTOR_WRITE_WHITELIST_APPS, isRetryWithNewESClient)
                .andThen(Single.defer(() -> indexInternal(indexType, payload, DocWriteRequest.OpType.CREATE, apiVersion,
                                false)))
                .retry(err -> isTokenExpiryError(err, isRetryWithNewESClient))
                .map(resp -> OS2ESResponseConverter.convertBulkResponse(resp, contextLogger));

        return wrapInMetricsSingle(action, ElasticsearchMetricsEnum.CREATE);
    }

    /**
     * {@inheritDoc}
     */
    public Single<org.elasticsearch.action.get.MultiGetResponse> get(ESIndexTypeEnum indexType, List<String> keys) {
        // Use a flag to determine whether to retry with a new OpenSearch client if the token is expired.
        AtomicBoolean isRetryWithNewESClient = new AtomicBoolean(false);

        Single<org.elasticsearch.action.get.MultiGetResponse> action =
                validateAccessAndInitialize(indexType, VECTOR_GET_WHITELIST_APPS, isRetryWithNewESClient)
                .toSingle(() -> {
                    var idToContentMap = validateKeysAndAccessControl(restHighLevelClient, indexType, keys);
                    // if any of the key is not found, use the first index of the alias as the default value for index
                    // param in MultiGetRequest
                    var defaultIndexName = getIndexNamesForReadAlias(restHighLevelClient, indexType).iterator().next();
                    MultiGetRequest request = new MultiGetRequest();
                    keys.stream()
                            .map(key -> new MultiGetRequest.Item(
                                    idToContentMap.getOrDefault(key, idToContentMap.getOrDefault(key,
                                            defaultIndexName)), key)
                                    .fetchSourceContext(new FetchSourceContext(
                                            true,
                                            new String[]{},
                                            new String[]{APP_NAME, DATASPACE,
                                                    TIEBREAKER_ID,
                                                    EXTRACTED_TERMS,
                                                    COMPLEX_RFT_PROPERTIES_PATTERN,
                                                    VECTORS, VECTORS_ARRAY})))
                            .forEach(request::add);
                    return request;
                })
                .flatMap(request -> Single.fromCallable(() -> restHighLevelClient.mget(request, RequestOptions.DEFAULT))
                        .observeOn(Schedulers.io()))
                .map(multiGetResponse -> {
                    var filtered = Arrays.stream(multiGetResponse.getResponses())
                            .filter(multiGetItemResponse -> multiGetItemResponse.getResponse().isExists())
                            .toArray(MultiGetItemResponse[]::new);
                    return new MultiGetResponse(filtered);
                })
                .map(multiGetResponse -> {
                    List<MultiGetItemResponse> multiGetItemResponseList = Arrays.stream(multiGetResponse.getResponses())
                            .map(response -> {
                                String newSourceAsString = ElasticsearchUtils
                                        .revertCustomAttributeSubstitution(response.getResponse().getSourceAsString());
                                XContentBuilder xcontentBuilder = stringToXContentBuilder(newSourceAsString);
                                GetResult getResult = new GetResult(response.getIndex(),
                                        response.getId(),
                                        response.getResponse().getSeqNo(),
                                        response.getResponse().getPrimaryTerm(),
                                        response.getResponse().getVersion(),
                                        response.getResponse().isExists(),
                                        BytesReference.bytes(xcontentBuilder),
                                        response.getResponse().getFields(),
                                        response.getResponse().getFields());
                                GetResponse getResponse = new GetResponse(getResult);
                                MultiGetItemResponse multiGetItemResponse = new MultiGetItemResponse(getResponse,
                                        response.getFailure());
                                return multiGetItemResponse;
                            }).collect(Collectors.toList());
                    MultiGetItemResponse[] getItemResponses = new MultiGetItemResponse[multiGetItemResponseList.size()];
                    for (int i = 0; i < multiGetItemResponseList.size(); i++) {
                        getItemResponses[i] = multiGetItemResponseList.get(i);
                    }

                    return new MultiGetResponse(getItemResponses);
                })
                .retry(err -> isTokenExpiryError(err, isRetryWithNewESClient))
                .map(resp -> OS2ESResponseConverter.convertMultiGetResponse(resp, contextLogger));

        return wrapInMetricsSingle(action, ElasticsearchMetricsEnum.GET);
    }

    /**
     * {@inheritDoc}
     */
    public Single<org.elasticsearch.action.bulk.BulkResponse> delete(ESIndexTypeEnum indexType, List<String> keys) {
        // Use a flag to determine whether to retry with a new OpenSearch client if the token is expired.
        AtomicBoolean isRetryWithNewESClient = new AtomicBoolean(false);

        Single<org.elasticsearch.action.bulk.BulkResponse> action =
                validateAccessAndInitialize(indexType, VECTOR_DELETE_WHITELIST_APPS, isRetryWithNewESClient)
                .toSingle(() -> {
                    var idToContentMap = validateKeysAndAccessControl(restHighLevelClient, indexType, keys);
                    // if any of the key is not found, use the first index of the alias as the default value for index
                    // param in BulkRequest
                    var defaultIndexName = getIndexNamesForReadAlias(restHighLevelClient, indexType).iterator().next();
                    BulkRequest request = new BulkRequest();
                    var opensearchPayloads = new ArrayList<OpensearchPayload>();
                    keys.stream()
                            .map(key -> {
                                var req = new DeleteRequest(idToContentMap.getOrDefault(key, defaultIndexName), key);
                                var docMap = new HashMap<String, Object>();
                                docMap.put(LAST_UPDATED_DATE_TIME, String.valueOf(DnpUtils.utcNow()));
                                OpensearchPayload opensearchPayload;
                                try {
                                    opensearchPayload = new OpensearchPayload()
                                            .withDocId(key)
                                            .withPayload(Json.IMPL.getMapper().writeValueAsString(docMap))
                                            .withTargetIndex(idToContentMap.getOrDefault(key, defaultIndexName))
                                            .withOperationType(DocWriteRequest.OpType.DELETE.toString());
                                    return Pair.of(req, opensearchPayload);
                                } catch (JsonProcessingException e) {
                                    throw new InternalException("Invalid JSON format for ES Document in request", e);
                                }
                            }).forEachOrdered(pair -> {
                                request.add(pair.getLeft());
                                opensearchPayloads.add(pair.getRight());
                            });
                    return Pair.of(request, opensearchPayloads);
                })
                .flatMap(pair -> sendBulkRequests(pair.getLeft(), pair.getRight(), DocWriteRequest.OpType.DELETE))
                .retry(err -> isTokenExpiryError(err, isRetryWithNewESClient))
                .map(resp -> OS2ESResponseConverter.convertBulkResponse(resp, contextLogger));

        return wrapInMetricsSingle(action, ElasticsearchMetricsEnum.DELETE);
    }

    /**
     * {@inheritDoc}
     */
    @Override
    public Single<org.elasticsearch.action.search.SearchResponse> search(ESIndexTypeEnum indexType,
                                                                         QueryObject queryObject) {
        if (indexType == ESIndexTypeEnum.WRITE_ONCE) {
            if (FeatureToggleClient.check(TL_67844_DISABLE_UNBOUNDED_QUERIES_FOR_WRITE_ONCE, false, dnpContextRx)) {
                return Single.error(new BadRequestException("Unbounded search queries "
                        + "against WRITE_ONCE are now disabled, "
                        + "please use the searchWithinDateRange API instead."));
            } else {
                // Set from and to dates as latest 1 week
                Long defaultToDate = ZonedDateTime
                        .now(TimeZone.getTimeZone("UTC").toZoneId())
                        .toInstant()
                        .toEpochMilli();
                Long defaultFromDate = ZonedDateTime
                        .now(TimeZone.getTimeZone("UTC").toZoneId())
                        .minusDays(7)
                        .toInstant()
                        .toEpochMilli();
                dnpContextRx.log().debug("Opensearch WRITE_ONCE: No date range was supplied, "
                        + "executing search against default date range "
                        + "with from {} and to {}", defaultFromDate, defaultToDate);
                return search(indexType, queryObject, defaultFromDate, defaultToDate);
            }
        } else {
            return search(indexType, queryObject, 0L, 0L);
        }
    }

    /**
     * Performs a search operation in OpenSearch based on the specified index type, query object, and date range.
     *
     * @param indexType   The type of index to search.
     * @param queryObject The query object containing search parameters.
     * @param fromDate    The start date of the date range for the search.
     * @param toDate      The end date of the date range for the search.
     * @return A {@link Single} emitting the {@link SearchResponse} result of the search operation.
     */
    protected Single<org.elasticsearch.action.search.SearchResponse> search(ESIndexTypeEnum indexType,
                                                                            QueryObject queryObject,
                                                                            long fromDate,
                                                                            long toDate) {
        // Use a flag to determine whether to retry with a new OpenSearch client if the token is expired.
        AtomicBoolean isRetryWithNewESClient = new AtomicBoolean(false);

        Single<org.elasticsearch.action.search.SearchResponse> action =
                validateAccessAndInitialize(indexType, VECTOR_SEARCH_WHITELIST_APPS, isRetryWithNewESClient)
                .andThen(defer(() -> buildSearchSourceBuilder(indexType,
                        queryObject, fromDate, toDate)))
                .map((searchSourceBuilder) -> {
                    contextLogger.debug("Search : Final ES Query : " + searchSourceBuilder);
                    return buildSearchRequest(indexType, searchSourceBuilder, fromDate, toDate);
                })
                .flatMap(searchRequest -> executeSearchRequest(searchRequest))
                .retry(err -> isTokenExpiryError(err, isRetryWithNewESClient))
                .map(resp -> OS2ESResponseConverter.convertSearchResponse(resp, contextLogger));

        return wrapInMetricsSingle(action, ElasticsearchMetricsEnum.SEARCH);
    }

    @Override
    public Single<org.elasticsearch.action.search.SearchResponse> searchWithinDateRange(ESIndexTypeEnum indexType,
                                                                        QueryObject queryObject,
                                                                        Long fromDocumentCreationUTCTimestampInMS,
                                                                        Long toDocumentCreationUTCTimestampInMS) {
        if (indexType != ESIndexTypeEnum.WRITE_ONCE) {
            return Single.error(new BadRequestException("searchWithinDateRange API is only "
                    + "supported for WRITE_ONCE index type."));
        }
        return WvUtils.validateIfDateRangeIsNotNull(fromDocumentCreationUTCTimestampInMS,
                        toDocumentCreationUTCTimestampInMS)
                .toSingle(() -> {
                    ZonedDateTime fromDateTime = WvUtils
                            .convertUTCTimestampToDateTime(fromDocumentCreationUTCTimestampInMS);
                    ZonedDateTime toDateTime = WvUtils
                            .convertUTCTimestampToDateTime(toDocumentCreationUTCTimestampInMS);
                    //Get today's date
                    ZonedDateTime today = ZonedDateTime.now(TimeZone.getTimeZone("UTC").toZoneId())
                            .withHour(23).withMinute(59).withSecond(59).withNano(999_999_999);
                    if (fromDateTime.isAfter(toDateTime)) {
                        throw new BadRequestException("fromDocumentCreationUTCTimestampInMS "
                                + "cannot be greater than toDocumentCreationUTCTimestampInMS.");
                    }
                    if (toDateTime.isAfter(today)) {
                        throw new BadRequestException("toDocumentCreationUTCTimestampInMS "
                                + "cannot be greater than today's date.");
                    }
                    return Pair.of(fromDocumentCreationUTCTimestampInMS, toDocumentCreationUTCTimestampInMS);
                }).flatMap(PairOfFromToDate -> {
                    // TODO: 31/10/23 Make use of From & To date as a part TL-20023
                    return this.search(indexType, queryObject, fromDocumentCreationUTCTimestampInMS,
                            toDocumentCreationUTCTimestampInMS);
                })
                .onErrorResumeNext(error ->
                        Single.error(new BadRequestException("Search failed: " + error.getMessage())));
    }

    @Override
    public Single<QueryObject> translate(Query query) {
        return Single.fromCallable(() -> {
            try {
                return getSolutionId();
            } catch (WvClientException e) {
                throw new InternalServerErrorException("Failed to get solution ID", e);
            }
        })
        .flatMap(solutionId ->
                LuceneToOpenSearchQueryConverter.convertToOpenSearchQuery(
                        query,
                        clientSchemaManager,
                        tlCustomizationCache,
                        solutionId,
                        this.redisClient.init().blockingGet()
                )
        );
    }

    private String[] determineAndValidateSchemaIdForSubtype(String[] arrOfSchemaIds)
            throws BadRequestException {
        if (arrOfSchemaIds != null
                && Arrays.stream(arrOfSchemaIds)
                .distinct()
                .collect(Collectors.toList())
                .size() > 1) {
            throw new BadRequestException("Multiple schemaIds are not allowed "
                    + "when a subtype is specified in the query");
        }
        return arrOfSchemaIds;
    }

    /**
     * Performs vector similarity search for documents using the given query
     *
     * @param indexType type of index. In this case VECTOR for vector specific search
     * @param query     object that contains query details to search for documents
     * @return ES response object {@code Single<{@link SearchResponse}>}
     */
    @Override
    public Single<org.elasticsearch.action.search.SearchResponse> semanticSearch(ESIndexTypeEnum indexType,
                                                                                 SemanticSearchQuery query) {
        ClientSchemaManager schemaManager = SCHEMA_MANAGERS.getOrDefault(indexType, clientSchemaManager);
        String schemaId = query.getSchemaId();
        contextLogger.debug("semanticSearch indexType: " + indexType.name());

        return Single.fromCallable(() -> getSolutionId())
                .flatMap(solutionId ->
                        ElasticsearchUtils.getElasticsearchCustomizationCacheEntry(
                                        application, schemaId, 0,
                                        null, solutionId,
                                        contextLogger, this.redisClient.init(), indexType, restHighLevelClient,
                                        dnpContextRx, schemaManager)
                                .flatMapSingle(cacheEntry ->
                                        translateVectorQuery(query, schemaManager)
                                                .flatMap(queryObject -> {
                                                    SemanticSearchQuery.Rerank rerank = queryObject.getRerank();
                                                    return search(indexType, queryObject)
                                                            .flatMap(response -> {
                                                                int hits = response.getHits().getHits().length;
                                                                contextLogger.debug("Search response: {}", hits);

                                                                if (hits <= 0 || rerank == null
                                                                        || isEmpty(rerank.getQuery())) {
                                                                    dnpContextRx.log().debug("Not calling rerank api "
                                                                            + "returning original response.");
                                                                    return Single.just(response);
                                                                }

                                                                contextLogger.debug("Applying rerank");
                                                                return callRerank(dnpContextRx, queryObject, response);
                                                            });
                                                })
                                )
                );
    }

    private Single<org.elasticsearch.action.search.SearchResponse> applyRerankAndUpdateResponse(
            org.elasticsearch.action.search.SearchResponse searchResponse,
            JsonNode rerankResponse
    ) {
        return Single.fromCallable(() -> {
            contextLogger.debug("Reranking response: {}", rerankResponse.toString());

            org.elasticsearch.search.SearchHit[] originalHits = searchResponse.getHits().getHits();
            JsonNode resultsNode = rerankResponse.path("results");

            if (!resultsNode.isArray() || resultsNode.isEmpty()) {
                return searchResponse;
            }

            org.elasticsearch.search.SearchHit[] reorderedSearchHits =
                    new org.elasticsearch.search.SearchHit[resultsNode.size()];
            int position = 0;
            for (JsonNode resultNode : resultsNode) {
                int index = resultNode.path("index").asInt(-1);
                double rerankScore = resultNode.path("relevance_score").asDouble(0);

                org.elasticsearch.search.SearchHit hit = originalHits[index];
                hit.score((float) rerankScore);

                Map<String, Object> sourceMap = hit.getSourceAsMap();

                String updatedSource = OBJECT_MAPPER.writeValueAsString(sourceMap);
                org.elasticsearch.xcontent.XContentBuilder builder =
                        stringToXContentBuilderES(updatedSource);

                hit.sourceRef(org.elasticsearch.common.bytes.BytesReference.bytes(builder));

                reorderedSearchHits[position++] = hit;
            }

            final TotalHits totalHits = new TotalHits(
                    resultsNode.size(),
                    TotalHits.Relation.EQUAL_TO
            );

            final org.elasticsearch.search.SearchHits searchHits =
                    new org.elasticsearch.search.SearchHits(
                            reorderedSearchHits,
                            totalHits,
                            searchResponse.getHits().getMaxScore()
                    );

            final SearchResponseSections sections = new SearchResponseSections(
                    searchHits,
                    searchResponse.getAggregations(),
                    searchResponse.getSuggest(),
                    searchResponse.isTimedOut(),
                    searchResponse.isTerminatedEarly(),
                    null,
                    searchResponse.getNumReducePhases()
            );

            return new org.elasticsearch.action.search.SearchResponse(
                    sections,
                    searchResponse.getScrollId(),
                    searchResponse.getTotalShards(),
                    searchResponse.getSuccessfulShards(),
                    searchResponse.getSkippedShards(),
                    searchResponse.getTook().millis(),
                    searchResponse.getShardFailures(),
                    searchResponse.getClusters()
            );
        });
    }

    private List<String> getDocuments(org.elasticsearch.action.search.SearchResponse searchResponse,
                                     String fieldPath) {

        fieldPath = fieldPath.replace("\\", "");
        List<String> documents = new ArrayList<>();
        org.elasticsearch.search.SearchHits hits = searchResponse.getHits();

        for (org.elasticsearch.search.SearchHit hit : hits.getHits()) {
            Map<String, Object> source = hit.getSourceAsMap();
            String value = getNestedFieldValue(source, fieldPath);
            documents.add(value);
        }
        return documents;
    }

    private static String getNestedFieldValue(Object current, String fieldPath) {
        String[] fields = fieldPath.split("\\.");
        List<String> results = new ArrayList<>();

        traverse(current, fields, 0, results);

        if (results.isEmpty()) {
            return "";
        }

        // Concatenate with comma (you can change delimiter)
        return String.join(". ", results);
    }

    private static void traverse(Object current, String[] fields, int index, List<String> results) {

        if (current == null) {
            return;
        }

        // If we reached end of path, collect value
        if (index == fields.length) {
            results.add(current.toString());
            return;
        }

        String field = fields[index];

        if (current instanceof Map) {
            Object next = ((Map<?, ?>) current).get(field);
            traverse(next, fields, index + 1, results);

        } else if (current instanceof List) {
            for (Object item : (List<?>) current) {
                traverse(item, fields, index, results);
            }
        }
    }

    /**
     * Call and apply the reranking model on the primary semantic search response to improve relevance ordering.
     *
     * This method parses the rerank query to extract the field name and prompt, retrieves documents
     * from the search response, calls the reranking API, and then reorders the search results based
     * on the rerank scores.
     *
     * Reranking is skipped and the original search response is returned if:
     *   The rerankQuery is empty or null
     *   The retrieval size (resultSize) is 1 or less
     *   No documents are found in the search response
     *   Only a single document is returned from the search response
     *
     * @param dnpContextRx the DNP reactive context for logging and configuration
     * @param query the query object containing rerank configuration including query prompt and rerank K value
     * @param searchResponse the original search response containing documents to be reranked
     * @return a {@link Single} emitting the search response with reranked results, or the original
     *         response if reranking conditions are not met
     */
    public Single<org.elasticsearch.action.search.SearchResponse> callRerank(DnpContextRx dnpContextRx,
                                                                             QueryObject query,
                                                                             org.elasticsearch.action.search
                                                                                     .SearchResponse searchResponse) {

        String rerankQuery = query.getRerank().getQuery();
        int rerankK = query.getRerank().getRerankK();
        int retrievalK = query.getResultSize();

        int firstColonIndex = rerankQuery.indexOf(':');
        int secondColonIndex = firstColonIndex != -1
                ? rerankQuery.indexOf(':', firstColonIndex + 1)
                : -1;

        String fieldName = (secondColonIndex != -1)
                ? rerankQuery.substring(0, secondColonIndex)
                : rerankQuery;

        String prompt = (secondColonIndex != -1 && secondColonIndex < rerankQuery.length() - 1)
                ? rerankQuery.substring(secondColonIndex + 1)
                : "";

        if (StringUtils.isEmpty(prompt) || retrievalK <= 1) {
            dnpContextRx.log().debug("Not calling rerank api returning original response for rerank query: {}",
                    rerankQuery);
            return Single.just(searchResponse);
        }
        List<String> documents = getDocuments(
                searchResponse,
                fieldName
        );

        if (hasOnlyEmptyDocuments(documents)) {
            dnpContextRx.log().debug("Not calling rerank api returning original response as the document array "
                    + "is empty for rerank query: {}", rerankQuery);
            return Single.just(searchResponse);
        }

        dnpContextRx.log().debug("Calling rerank api with input: documents: {}, rerankK: {}, rerankQuery: {}",
                documents, rerankK, rerankQuery);

        return RerankingUtils.getRerankResult(dnpContextRx, rerankQuery, rerankK, documents,
                        dnpContextRx.configuration().getValue(REGION, "us-east-1", String.class))
                .doOnError(err -> dnpContextRx.log().error(
                        "Error calling rerank model: {}", err.getCause()))
                .flatMap(rerankResponse ->
                        applyRerankAndUpdateResponse(searchResponse, rerankResponse));
    }

    private boolean hasOnlyEmptyDocuments(List<String> documents) {
        if (documents == null || documents.isEmpty()) {
            return true;
        }

        return documents.stream()
                .allMatch(doc -> doc == null || doc.trim().isEmpty());
    }

    /**
     * Translates the given lucene query into QueryObject that opensearch understands
     *
     * @param query object that contains lucene query
     * @param vdbClientSchemaManager vdbClientSchemaManager
     * @return QueryObject that is in the format that opensearch understands
     */
    private Single<QueryObject> translateVectorQuery(SemanticSearchQuery query,
                                                     ClientSchemaManager vdbClientSchemaManager) {
        return Single.fromCallable(() -> {
            try {
                return getSolutionId();
            } catch (WvClientException e) {
                throw new InternalServerErrorException("Failed to get solution ID", e);
            }
        }).flatMap(solutionId -> {
            contextLogger.debug("SchemaManager: vdbClientSchemaManager:schemaInfoMap size: {}, keys: {}",
                    vdbClientSchemaManager.schemaInfoMap.size(),
                    vdbClientSchemaManager.schemaInfoMap.keySet());

            return SemanticSearchToOpenSearchQueryConverter.convertToQueryObject(
                    query,
                    vdbClientSchemaManager,
                    tlCustomizationCache,
                    solutionId,
                    this.redisClient.init().blockingGet(),
                    dnpContextRx,
                    contextLogger
            );
        });
    }


    private Single<SearchSourceBuilder> buildSearchSourceBuilder(ESIndexTypeEnum indexType,
                                                                 QueryObject queryObject,
                                                                 long fromDate,
                                                                 long toDate) {

        return getElasticsearchCustomizationCacheDetails(indexType, queryObject).flatMap(triple -> {
            var subTypeNameToSubstitute = triple.getLeft();
            var cacheEntries = triple.getMiddle();
            var esOrVdbMappings = cacheEntries.entrySet().stream()
                    .collect(Collectors.toMap(
                            Map.Entry::getKey,
                            entry -> entry.getValue().getEsMapping()
                            ));
            var fieldDataTypesProviders = cacheEntries.values().stream()
                    .map(ElasticsearchCustomizationCache.ElasticSearchCacheEntry::getFieldDataTypesProvider)
                    .collect(Collectors.toList());
            var isProviderNameSet = triple.getRight();

            boolean isDslBasedQueryStringParsingEnabled = FeatureToggleClient.check(
                    TL_89156_WV_ES_ENABLE_DSL_BASED_QUERY_STRING_PARSING, false, dnpContextRx)
                    || FeatureToggleClient.check(TL_89156_WV_ES_ENABLE_DSL_BASED_QUERY_STRING_PARSING
                            + "_" + dnpHeaderData.getAppName(), false, dnpContextRx);
            contextLogger.debug("Feature flag TL_89156_WV_ES_ENABLE_DSL_BASED_QUERY_STRING_PARSING is set to: {}",
                    isDslBasedQueryStringParsingEnabled);

            // Build acl query builder
            Single<QueryBuilder> singleAclQueryBuilder = buildAclQueryBuilder(queryObject,
                    fieldDataTypesProviders, isDslBasedQueryStringParsingEnabled, SCHEMA_MANAGERS.get(indexType));

            // Build range query for creationDateTime standard top-level field
            Single<RangeQueryBuilder> singleDateRangeQueryBuilder = buildCreationDateTimeRangeQueryBuilder(fromDate,
                    toDate);

            // Build inner boolean query builder
            Single<QueryBuilder> singleInnerQueryBuilder = buildInnerBoolQueryBuilder(
                    queryObject, subTypeNameToSubstitute, isProviderNameSet,
                    fieldDataTypesProviders, isDslBasedQueryStringParsingEnabled);

            Single<BoolQueryBuilder> singleTypeAheadQueryBuilder = buildTypeAheadQueryBuilder(
                    queryObject);

            return Single.zip(singleAclQueryBuilder, singleInnerQueryBuilder,
                    singleTypeAheadQueryBuilder, singleDateRangeQueryBuilder,
                    (aclQueryBuilder, innerBoolQueryBuilder, typeAheadQueryBuilder, dateRangeQueryBuilder) -> {
                        // apply vector or normal query
                        contextLogger.debug("buildSearchSourceBuilder inside Single.zip");
                        QueryBuilder finalQuery = buildHybridVectorQuery(
                                aclQueryBuilder,
                                innerBoolQueryBuilder,
                                typeAheadQueryBuilder,
                                dateRangeQueryBuilder,
                                indexType,
                                fromDate,
                                queryObject,
                                esOrVdbMappings
                        );

                        return finalQuery;
                    }).map((boolQueryBuilder) -> {
                /***
                 * Regex Explanation for include/exclude fields:
                 *            a. Capture the attribute name till end of the string(signified by $).
                 *            b. Custom attr are never top level: Ensure it starts with a .(Dot).
                 *            c. To protect against customtypedef: Ensure the regex ends with a $
                 *                                              since custom type defs have leaf attribute
                 *                                              it won't match.
                 *
                 *
                 * In Addition to above, when isProviderNameSet=true:
                 *            We allow the regex to match a Dot (.) so that we can guard the standard attribute
                 *            within a custom typedef use-case.
                 */
                        String includeExcludeCustomAttrRegex;
                        if (isProviderNameSet) {
                            //Gen2 subtype:
                            includeExcludeCustomAttrRegex = "\\.{1}(ext_){1}[\\w\\d\\.]+[\\s]*$";
                        } else {
                            //Gen1 subtype:
                            includeExcludeCustomAttrRegex = "\\.{1}(ext_){1}[\\w\\d]+[\\s]*$";
                        }
                        // Escaped Regex (\\*) is not allowed in include/exclude. * is required.
                        String subTypeNameForIncludeExcludeFields = subTypeNameToSubstitute.equals(QUERY_ALL_REGEX)
                                ? "*" : subTypeNameToSubstitute;
                        var includeFields = Optional.ofNullable(queryObject.getIncludeFields())
                                .orElse(new String[]{});
                        var includeFieldsWithSubstitution = new ArrayList<String>(includeFields.length);
                        for (int index = 0; index < includeFields.length; index++) {
                            String transformedIncludeField = performCommonCustomAttributeSubstitution(contextLogger,
                                    includeExcludeCustomAttrRegex,
                                    dnpHeaderData.getProcessNetworkId(),
                                    subTypeNameForIncludeExcludeFields,
                                    includeFields[index], true, isProviderNameSet);
                            if (!transformedIncludeField.equals(includeFields[index])) {
                                includeFieldsWithSubstitution.add(transformedIncludeField);
                            }
                            /***
                             * Custom Type Def: base.ext_custTypeDef in request gets transformed to
                             * base.PN_ext_sub_ext_custTypeDef - which doesnt hold effective on ES.
                             * So we hold both values(transformed and non transformed) in excludeFieldsWithSubstitution.
                             */
                            includeFieldsWithSubstitution.add(includeFields[index]);
                        }
                        var defaultExcludeFields = new String[]{APP_NAME,
                                DATASPACE, TIEBREAKER_ID, EXTRACTED_TERMS, COMPLEX_RFT_PROPERTIES_PATTERN,
                                VECTORS, VECTORS_ARRAY};
                        var userExcludeFields = Optional.ofNullable(queryObject.getExcludeFields())
                                .orElse(new String[]{});
                        var excludeFields = ArrayUtils.addAll(defaultExcludeFields, userExcludeFields);
                        var excludeFieldsWithSubstitution = new ArrayList<String>(excludeFields.length);
                        for (int index = 0; index < excludeFields.length; index++) {
                            String transformedExcludeField = performCommonCustomAttributeSubstitution(contextLogger,
                                    includeExcludeCustomAttrRegex,
                                    dnpHeaderData.getProcessNetworkId(),
                                    subTypeNameForIncludeExcludeFields,
                                    excludeFields[index], true, isProviderNameSet);
                            if (!transformedExcludeField.equals(excludeFields[index])) {
                                excludeFieldsWithSubstitution.add(transformedExcludeField);
                            }
                            /***
                             * Custom Type Def: base.ext_custTypeDef in request gets transformed to
                             * base.PN_ext_sub_ext_custTypeDef - which doesnt hold effective on ES.
                             * So we hold both values(transformed and non transformed) in excludeFieldsWithSubstitution.
                             */
                            excludeFieldsWithSubstitution.add(excludeFields[index]);
                        }
                        SearchSourceBuilder searchSourceBuilder = new SearchSourceBuilder()
                                .query(boolQueryBuilder)
                                .from(queryObject.getResultFrom())
                                .size(queryObject.getResultSize())
                                .fetchSource(includeFieldsWithSubstitution.toArray(String[]::new),
                                        excludeFieldsWithSubstitution.toArray(String[]::new));
                        return searchSourceBuilder;
                    }).map((searchSourceBuilder) -> {
                        var sortingQuery = queryObject.getSortingQuery();
                        if (sortingQuery != null) {
                            parseSortAggregationQuery(searchSourceBuilder, sortingQuery,
                                    subTypeNameToSubstitute, true, isProviderNameSet);
                        }

                        // Add aggregation query
                        var aggregationQuery = queryObject.getAggregationQuery();
                        if (aggregationQuery != null) {
                            parseSortAggregationQuery(searchSourceBuilder, aggregationQuery,
                                    subTypeNameToSubstitute, false, isProviderNameSet);
                        }

                        // Add search after
                        Object[] searchAfter = queryObject.getSearchAfter();
                        if (searchAfter != null) {
                            searchSourceBuilder.searchAfter(searchAfter);
                        }
                        return searchSourceBuilder;
                    });
        });
    }

    /**
     * Builds a query with optional KNN vector search.
     * Falls back to normal DSL search when vectorQuery is absent.
     * For vector search, applies ACL and inner queries as filters and KNN as must.
     */
    protected QueryBuilder buildHybridVectorQuery(
            QueryBuilder aclQueryBuilder,
            QueryBuilder innerBoolQueryBuilder,
            QueryBuilder typeAheadQueryBuilder,
            RangeQueryBuilder dateRangeQueryBuilder,
            ESIndexTypeEnum indexType,
            long fromDate,
            QueryObject queryObject,
            Map<String, String> esOrVdbMappings
    ) throws BadRequestException, JsonProcessingException {

        String vectorQuery = queryObject.getVectorQuery();
        boolean isVectorSearch = vectorQuery != null && !vectorQuery.isEmpty();

        contextLogger.debug("buildHybridVectorQuery invoked. isVectorSearch={}, indexType={}, fromDate={}",
                isVectorSearch, indexType, fromDate);

        // NORMAL QUERY (NO VECTOR SEARCH)
        if (!isVectorSearch) {
            contextLogger.debug("Building normal (non-vector) query");

            BoolQueryBuilder boolQuery = QueryBuilders.boolQuery().must(aclQueryBuilder);

            if (indexType == ESIndexTypeEnum.WRITE_ONCE && fromDate != 0L) {
                contextLogger.debug("Applying date range filter for WRITE_ONCE index. fromDate={}", fromDate);
                boolQuery.must(dateRangeQueryBuilder);
            }

            boolQuery.must(innerBoolQueryBuilder)
                    .must(typeAheadQueryBuilder);

            contextLogger.debug("Normal query built successfully");
            return boolQuery;
        }

        // VECTOR QUERY (KNN + FILTERS)
        contextLogger.debug("Building vector (KNN) query. Raw vectorQuery={}", vectorQuery);

        String raw = vectorQuery.trim();
        if (raw.isEmpty()) {
            contextLogger.debug("vectorQuery is empty after trimming");
            throw new BadRequestException("vectorQuery must not be empty");
        }

        // Expected format: <vectorField>:[[...],[...]]
        int splitIdx = raw.lastIndexOf(":");
        if (splitIdx <= 0) {
            contextLogger.debug("Invalid vectorQuery format. raw={}", raw);
            throw new BadRequestException("Invalid vectorQuery format. Expected fieldName:[[vector]]");
        }

        String vectorField = raw.substring(0, splitIdx).trim();
        // Unescape field name (colon is escaped in vectorQuery format)
        vectorField = vectorField.replace("\\:", ":");
        String vectorArray = raw.substring(splitIdx + 1).trim();

        contextLogger.debug("Parsed vectorField={}, vectorArray={}", vectorField, vectorArray);

        JsonNode vectorValues;
        try {
            vectorValues = JsonUtils.fromString(vectorArray);
            contextLogger.debug("Vector array parsed successfully");
        } catch (Exception e) {
            contextLogger.debug("Failed to parse vector array. vectorArray={}", vectorArray, e);
            throw new BadRequestException("Invalid vector array format: " + vectorArray);
        }

        // Mean-pool multiple vector chunks
        float[] pooledVector = meanPoolVector(vectorValues);
        contextLogger.debug("Mean pooling completed. vectorDim={}", pooledVector.length);

        ArrayNode pooledJson = Json.IMPL.getMapper().createArrayNode();
        for (float v : pooledVector) {
            pooledJson.add(v);
        }

        int resultSize = queryObject.getResultSize();
        contextLogger.debug("Result size (k) for KNN query={}", resultSize);

        // extract leaf field name (after last dot)
        int lastDot = vectorField.lastIndexOf('.');
        if (lastDot <= 0) {
            throw new BadRequestException("Invalid vector field format: " + vectorField);
        }

        String leafField = vectorField.substring(lastDot + 1);

        JsonNode rootNode = Json.IMPL.getMapper().readTree(esOrVdbMappings.get(queryObject.getSchemaId()));
        boolean isArray = rootNode.findValue(leafField + VECTORS_ARRAY_SUFFIX) != null;

        String nestedPath = isArray
                ? vectorField + VECTORS_ARRAY_SUFFIX + "." + leafField + VECTORS_SUFFIX
                : vectorField + VECTORS_SUFFIX;


        String vectorFieldName = nestedPath + "." + leafField + "_vector";

        contextLogger.debug("Using nestedPath={}, vectorFieldName={}", nestedPath, vectorFieldName);

        // Build KNN query
        ObjectNode root = Json.IMPL.getMapper().createObjectNode();
        ObjectNode knnNode = root.putObject("knn");
        ObjectNode knnField = knnNode.putObject(vectorFieldName);
        knnField.set("vector", pooledJson);
        knnField.put("k", resultSize);

        QueryBuilder knnWrapperQuery = QueryBuilders.wrapperQuery(root.toString());
        QueryBuilder nestedKnnQuery =
                QueryBuilders.nestedQuery(nestedPath, knnWrapperQuery, ScoreMode.Max);

        contextLogger.debug("KNN nested query built successfully");

        // Final hybrid query:
        // filter → ACL + inner
        // must   → KNN
        contextLogger.debug("Building final hybrid query with ACL, inner filters and KNN must clause");

        return QueryBuilders.boolQuery()
                .filter(aclQueryBuilder)
                .filter(innerBoolQueryBuilder)
                .must(nestedKnnQuery);
    }

    /**
     * Converts multi-dimensional vector array into a single-dimension vector
     * using mean pooling. Supports:
     *   [[x,y,z]]  → [x,y,z]
     *   [[x1,y1,z1], [x2,y2,z2]] → mean pooled 1-D vector
     */
    private float[] meanPoolVector(JsonNode vectorNode) throws BadRequestException {

        contextLogger.debug("meanPoolVector invoked");

        if (vectorNode == null || !vectorNode.isArray() || vectorNode.isEmpty()) {
            contextLogger.debug("Invalid vectorNode. node={}", vectorNode);
            throw new BadRequestException("Vector array must be non-empty.");
        }

        // Must be 2D (outer array of chunk arrays)
        JsonNode first = vectorNode.get(0);
        if (!first.isArray()) {
            contextLogger.debug("Vector is not 2D. firstElement={}", first);
            throw new BadRequestException("Vector must be a 2D array: [[...],[...]]");
        }

        int chunks = vectorNode.size();
        int dim = first.size();
        float[] mean = new float[dim];

        contextLogger.debug("Starting mean pooling. chunks={}, dimension={}", chunks, dim);

        // Sum across chunks
        for (int c = 0; c < chunks; c++) {
            JsonNode chunk = vectorNode.get(c);

            if (!chunk.isArray() || chunk.size() != dim) {
                contextLogger.debug("Invalid vector chunk at index {}. chunk={}", c, chunk);
                throw new BadRequestException("All vector chunks must have the same dimension.");
            }

            for (int i = 0; i < dim; i++) {
                mean[i] += (float) chunk.get(i).asDouble();
            }
        }

        // Average (mean pooling)
        for (int i = 0; i < dim; i++) {
            mean[i] /= chunks;
        }

        contextLogger.debug("Mean pooling completed successfully");
        return mean;
    }

    private Single<Triple<String, Map<String, ElasticsearchCustomizationCache
            .ElasticSearchCacheEntry>, Boolean>> getElasticsearchCustomizationCacheDetails(
                    ESIndexTypeEnum indexType,
                    QueryObject queryObject) {

        return Single.fromCallable(() -> ElasticsearchUtils.getSubTypeNameFromQueryStringQuery(queryObject))
                .flatMap(subTypeNameToSubstitute -> {
                    boolean indeterministicSubtype = false;
                    String[] baseSchemaIds = queryObject.getSchemaIds();
                    if (StringUtils
                            .isNotEmpty(subTypeNameToSubstitute)
                            && !(subTypeNameToSubstitute.equals(QUERY_ALL_REGEX)
                            || subTypeNameToSubstitute.matches(NULL_VALUE_REGEX))) {

                        baseSchemaIds = determineAndValidateSchemaIdForSubtype(queryObject.getSchemaIds());

                        /***
                         * Do nothing to the subtype value if it's a proper single subtype value
                         */

                    } else {
                        /***
                         * For Gen 2 subtype(ext_TLID_subTypeA): If the subtype value is indeterministic,
                         * we do not expect custom attributes
                         * to be part of the query (this is expected to be blocked from the UI itself).
                         * In this case we expect only base attributes to be part of the query.
                         *
                         * If we get a Gen 2 query with indeterministic subtype value -
                         * we will try to find the Traditional custom attributes(eg: ext_customAttr) in it -
                         * but because we only expect base attributes here -
                         * we will allow the query to fire against OS as is.
                         *
                         *
                         * For Traditional subtype(ext_subTypeA): we will allow the same behaviour
                         * we did back in Traditional  -
                         * allow regex to be substituted in the custom attribute -
                         * but throw an error for sorting and aggregation.
                         */
                        indeterministicSubtype = true;
                        contextLogger.debug("OS_SUBTYPE: Provider name can't be decided with "
                                + "no/multiple subtype, "
                                + "defaulting to false");
                    }

                    var subtypeValueForCustomizationCache = indeterministicSubtype ? null : subTypeNameToSubstitute;
                    return Observable.fromArray(baseSchemaIds).flatMapMaybe(baseSchemaId ->
                                    ElasticsearchUtils.getElasticsearchCustomizationCacheEntry(application,
                                            baseSchemaId, null, subtypeValueForCustomizationCache,
                                            getSolutionId(), contextLogger, this.redisClient.init(), indexType,
                                            restHighLevelClient, dnpContextRx, clientSchemaManager)
                                            .map(bundledEntry -> Pair.of(baseSchemaId, bundledEntry))
                            )
                            .toMap(Pair::getLeft, Pair::getRight)
                            .map(bundledEntries -> {
                                var firstEntry = bundledEntries.entrySet().iterator().next();
                                Boolean isProviderNameSet = firstEntry.getValue().isProviderNameSetForSubtype();

                                var cacheEntries = bundledEntries.entrySet().stream()
                                        .collect(Collectors.toMap(
                                                Map.Entry::getKey,
                                                entry -> entry.getValue().getCacheEntry()
                                        ));

                                contextLogger.debug("OS_SUBTYPE: isProviderNameSet value to be used for "
                                                + "the query is: {}",
                                        isProviderNameSet);
                                return Triple.of(subTypeNameToSubstitute, cacheEntries, isProviderNameSet);
                            });
                });
    }


    private Single<RangeQueryBuilder> buildCreationDateTimeRangeQueryBuilder(long fromDate, long toDate) {
        RangeQueryBuilder rangeQuery = QueryBuilders.rangeQuery("creationDateTime")
                .gte(fromDate)
                .lte(toDate);
        return Single.just(rangeQuery);
    }

    /**
     * Constructs and returns an ACL QueryStringQueryBuilder based on the provided {@link QueryObject}.
     *
     * @param queryObject The QueryObject containing the parameters for the search query.
     * @return The constructed {@link QueryStringQueryBuilder} for the ACL query.
     * @throws BadRequestException if schemaId is empty or if a schema for the schemaId is not found.
     * @throws Exception           if there is an error in constructing the ACL query.
     */
    private Single<QueryBuilder> buildAclQueryBuilder(QueryObject queryObject,
                                                      List<QueryStringQueryToDSLConverter.FieldDataTypeProvider>
                                                              fieldDataTypeProviders,
                                                      boolean isDslBasedQueryStringParsingEnabled,
                                                      ClientSchemaManager clientSchemaManager) {

        return createSchemaQuery(queryObject.getSchemaIds(), clientSchemaManager)
                .map((schemaIdsQuery) -> {
                    contextLogger.debug("Elasticsearch ACL Query string query: " + schemaIdsQuery);
                    if (isDslBasedQueryStringParsingEnabled) {
                        var qsqConverter = new QueryStringQueryToDSLConverter(fieldDataTypeProviders);
                        var dsl = qsqConverter.parse(schemaIdsQuery);
                        return QueryStringQueryToDSLConverter.buildQueryBuilder(dsl);
                    } else {
                        return constructQueryStringParams(
                                QueryBuilders.queryStringQuery(" (" + schemaIdsQuery + ")"), queryObject);
                    }
                });
    }

    /**
     * Constructs the Inner Boolean Query and returns a {@link BoolQueryBuilder} for the given {@link QueryObject}.
     *
     * @param queryObject The {@link QueryObject} for which the {@link BoolQueryBuilder} needs to be constructed
     * @return The constructed Inner Boolean Query {@link BoolQueryBuilder}
     */
    private Single<QueryBuilder> buildInnerBoolQueryBuilder(QueryObject queryObject,
                                                            String subTypeNameToSubstitute,
                                                            Boolean isProviderNameSet,
                                                            List<QueryStringQueryToDSLConverter
                                                                    .FieldDataTypeProvider>
                                                                    fieldDataTypeProviders,
                                                            boolean isDslBasedQueryStringParsingEnabled) {
        return Single.fromCallable(() -> {
            /***
             Regex Explanation:
             * The regex is kept strict because we operate directly on customer data,
             * and risk modifying that data if we loosen this regex up.
             * a. For QsQ:
             *            To Avoid matching subType value: Regex starts with a .(Dot).
             *            And custom attributes are never top level - so always have a .(Dot) at prefix.
             *            Example: It shouldn't match subType: ext_aValidSubtype.
             * b. For QsQ/Nested:
             *            To Avoid matching custom type def name: Regex ends with :(Colon).
             *            (A slight exception for this is point c below).
             *            Example:
             *            It shouldn't match .ext_customTypeDef in baseType.ext_customTypeDef.baseAttribute.
             *            But should match .ext_custAttr in baseType.ext_customTypeDef.ext_custAttr.
             * c. For keyword/normalized:
             *            Allow for an optional keyword/normalized to follow custom attribute name.
             *            Example: It should match baseType.ext_cust.keyword and baseType.ext_cust.normalized
             *            But not .ext_cust.someAttr in baseType.ext_cust.someAttr
             *
             * In Addition to above, when isProviderNameSet=true:
             *            We allow the regex to match a Dot (.) so that we can guard the standard attribute
             *            within a custom typedef use-case.
             */
            String customAttributeRegex;
            if (isProviderNameSet) {
                //Gen 2 subtype:
                customAttributeRegex = "\\.{1}(ext_){1}[\\w\\d\\.]+([.]{1}(keyword|normalized){1})*[\\s]*[:\"]{1}";
            } else {
                //Traditional subtype:
                customAttributeRegex = "\\.{1}(ext_){1}[\\w\\d]+([.]{1}(keyword|normalized){1})*[\\s]*[:\"]{1}";
            }

            var innerBoolQueryBuilder = QueryBuilders.boolQuery();
            var qsqConverter = new QueryStringQueryToDSLConverter(fieldDataTypeProviders);
            if (queryObject.getQuery() != null) {
                var logicalOperator = queryObject.getQuery().getLogicalOperator();
                var nestedQueryString = queryObject.getQuery().getNestedQuery();
                var queryStringQuery = queryObject.getQuery().getQueryStringQuery();

                boolean hasQueryStringQuery = !isEmpty(queryStringQuery);
                boolean hasNestedQueryString = (null != nestedQueryString && !nestedQueryString.isEmpty());

                // If both are present, use innerBoolQueryBuilder
                if (hasQueryStringQuery && hasNestedQueryString) {
                    String updatedQueryStringQuery = performCommonCustomAttributeSubstitution(contextLogger,
                            customAttributeRegex,
                            getProcessNetworkIdToSubstitute(contextLogger),
                            subTypeNameToSubstitute,
                            queryStringQuery,
                            true,
                            isProviderNameSet);
                    QueryBuilder innerQueryStringBuilder;
                    if (isDslBasedQueryStringParsingEnabled) {
                        contextLogger.debug("Elasticsearch original query string query:" + updatedQueryStringQuery);
                        innerQueryStringBuilder = QueryStringQueryToDSLConverter.buildQueryBuilder(qsqConverter
                                .parse(updatedQueryStringQuery));
                    } else {
                        updatedQueryStringQuery = handleExplicitNullInQuery(updatedQueryStringQuery);
                        innerQueryStringBuilder = constructQueryStringParams(
                                QueryBuilders.queryStringQuery(" (" + updatedQueryStringQuery + ")"), queryObject);
                    }

                    if (logicalOperator == ESLogicalOperatorEnum.OR) {
                        innerBoolQueryBuilder.should(innerQueryStringBuilder);
                    } else {
                        innerBoolQueryBuilder.must(innerQueryStringBuilder);
                    }

                    String updatedNestedQuery = performCommonCustomAttributeSubstitution(contextLogger,
                            customAttributeRegex,
                            getProcessNetworkIdToSubstitute(contextLogger),
                            subTypeNameToSubstitute,
                            nestedQueryString,
                            true,
                            isProviderNameSet);
                    return buildNestedQuery(updatedNestedQuery)
                            .flatMap(nestedQueryBuilder -> {
                                if (logicalOperator == ESLogicalOperatorEnum.OR) {
                                    innerBoolQueryBuilder.should(nestedQueryBuilder);
                                } else {
                                    innerBoolQueryBuilder.must(nestedQueryBuilder);
                                }
                                contextLogger.debug("Elasticsearch inner bool query after translation : "
                                        + innerBoolQueryBuilder.toString());
                                return Single.just(innerBoolQueryBuilder);
                            });
                } else if (hasNestedQueryString) {
                    // If only nestedQueryString is present, return nestedQueryBuilder
                    String updatedNestedQuery = performCommonCustomAttributeSubstitution(contextLogger,
                            customAttributeRegex,
                            getProcessNetworkIdToSubstitute(contextLogger),
                            subTypeNameToSubstitute,
                            nestedQueryString,
                            true,
                            isProviderNameSet);
                    return buildNestedQuery(updatedNestedQuery)
                            .doOnSuccess(nestedQueryBuilder ->
                                    contextLogger.debug("Elasticsearch nested query : "
                                            + nestedQueryBuilder.toString()));
                } else if (hasQueryStringQuery) {
                    // If only queryStringQuery is present, return innerQueryStringBuilder
                    String updatedQueryStringQuery = performCommonCustomAttributeSubstitution(contextLogger,
                            customAttributeRegex,
                            getProcessNetworkIdToSubstitute(contextLogger),
                            subTypeNameToSubstitute,
                            queryStringQuery,
                            true,
                            isProviderNameSet);
                    QueryBuilder innerQueryStringBuilder;
                    if (isDslBasedQueryStringParsingEnabled) {
                        contextLogger.debug("Elasticsearch original query string query:" + updatedQueryStringQuery);
                        innerQueryStringBuilder = QueryStringQueryToDSLConverter.buildQueryBuilder(qsqConverter
                                .parse(updatedQueryStringQuery));
                    } else {
                        updatedQueryStringQuery = handleExplicitNullInQuery(updatedQueryStringQuery);
                        innerQueryStringBuilder = constructQueryStringParams(
                                QueryBuilders.queryStringQuery(" (" + updatedQueryStringQuery + ")"), queryObject);
                    }
                    contextLogger.debug("Elasticsearch query string query after translation : "
                            + innerQueryStringBuilder.toString());
                    return Single.just(innerQueryStringBuilder);
                }
            } else {
                if (!isEmpty(queryObject.getQueryStringQuery())) {
                    String updatedQueryStringQuery = performCommonCustomAttributeSubstitution(contextLogger,
                            customAttributeRegex,
                            getProcessNetworkIdToSubstitute(contextLogger),
                            subTypeNameToSubstitute,
                            queryObject.getQueryStringQuery(),
                            true,
                            isProviderNameSet);
                    QueryBuilder innerQueryStringBuilder;
                    if (isDslBasedQueryStringParsingEnabled) {
                        contextLogger.debug("Elasticsearch original query string query:" + updatedQueryStringQuery);
                        innerQueryStringBuilder = QueryStringQueryToDSLConverter.buildQueryBuilder(qsqConverter
                                .parse(updatedQueryStringQuery));
                    } else {
                        updatedQueryStringQuery = handleExplicitNullInQuery(updatedQueryStringQuery);
                        innerQueryStringBuilder = constructQueryStringParams(
                                QueryBuilders.queryStringQuery(" (" + updatedQueryStringQuery + ")"), queryObject);
                    }
                    innerBoolQueryBuilder.must(innerQueryStringBuilder);
                }
                var nestedQueries = queryObject.getNestedQueries();
                var nestedQueriesPresent = (null != nestedQueries && !nestedQueries.isEmpty());
                if (nestedQueriesPresent) {
                    for (var nestedQuery : nestedQueries.entrySet()) {
                        var nestedQueryBuilder = QueryBuilders.nestedQuery(nestedQuery.getKey(),
                                QueryBuilders.queryStringQuery(performCommonCustomAttributeSubstitution(contextLogger,
                                                customAttributeRegex,
                                                getProcessNetworkIdToSubstitute(contextLogger),
                                                subTypeNameToSubstitute,
                                                nestedQuery.getValue(),
                                                true,
                                                isProviderNameSet)),
                                ScoreMode.Avg);
                        innerBoolQueryBuilder.must(nestedQueryBuilder);
                    }
                }
            }
            contextLogger.debug("Elasticsearch inner bool query : " + innerBoolQueryBuilder.toString());
            return Single.just(innerBoolQueryBuilder);
        }).flatMap(builder -> builder);
    }

    private String handleExplicitNullInQuery(String queryStringQuery) {
        String regex = "(subType){1}[\\s]*(:){1}[\\s]*(null){1}";
        Pattern pattern = Pattern.compile(regex, Pattern.CASE_INSENSITIVE);
        Matcher matcher = pattern.matcher(queryStringQuery);
        //Its a conscious decision to do replace on the first match,
        //it incurs us additional costs to traverse the entire string if we use a while loop here.
        if (matcher.find()) {
            queryStringQuery = queryStringQuery.replace(matcher.group(),
                    "(!_exists_:subType)");
        }
        return queryStringQuery;
    }


    /**
     * Builds the Type Ahead Query Builder
     *
     * @param queryObject : Request Payload
     * @return BoolQueryBuilder : Type Ahead Query Builder
     */
    private Single<BoolQueryBuilder> buildTypeAheadQueryBuilder(QueryObject queryObject) {

        return Single.fromCallable(() -> {
            BoolQueryBuilder boolQueryBuilderForTypeAhead = QueryBuilders.boolQuery();

            // If request doesn't contain type ahead meta then return empty BoolQueryBuilder
            if (queryObject.getTypeAheadQuery() == null) {
                return boolQueryBuilderForTypeAhead;
            }

            // To segregate the fields based on regular field (E.g. dnpUser.college)
            // & nested field (dnpUser.phones.phoneNumberType)
            Map<Boolean, List<String>> isNestedVsFieldListMap = Arrays
                    .stream(queryObject.getTypeAheadQuery().getFields())
                    .collect(Collectors.groupingBy(this::isNestedField));
            for (var entry : isNestedVsFieldListMap.entrySet()) {
                // To process the nested fields
                if (entry.getKey()) {
                    // To segregate the nested fields based on nested path
                    Map<String, List<String>> pathVsFieldListMap = entry.getValue().stream()
                            .collect(Collectors
                                    .groupingBy(ElasticsearchClientRxImpl::getNestedFieldPath));
                    for (var pathEntry : pathVsFieldListMap.entrySet()) {
                        MultiMatchQueryBuilder multiMatchQueryBuilder = QueryBuilders
                                .multiMatchQuery(
                                        queryObject.getTypeAheadQuery().getQuery(),
                                        pathEntry.getValue().toArray(new String[0]))
                                .type(MultiMatchQueryBuilder.Type.BOOL_PREFIX)
                                .operator(Operator.AND);
                        NestedQueryBuilder nestedQuery = QueryBuilders
                                .nestedQuery(pathEntry.getKey(),
                                        multiMatchQueryBuilder, ScoreMode.Max);
                        boolQueryBuilderForTypeAhead.should(nestedQuery);
                    }
                    contextLogger.debug("buildTypeAheadQuery : nested query : {}",
                            boolQueryBuilderForTypeAhead);
                } else {
                    // To process the regular fields
                    MultiMatchQueryBuilder multiMatchQueryBuilder = QueryBuilders.multiMatchQuery(
                            queryObject.getTypeAheadQuery().getQuery(),
                            entry.getValue().toArray(new String[0]))
                            .type(MultiMatchQueryBuilder.Type.BOOL_PREFIX)
                            .operator(Operator.AND);
                    boolQueryBuilderForTypeAhead.should(multiMatchQueryBuilder);
                    contextLogger.debug("buildTypeAheadQuery : regular query : {}",
                            boolQueryBuilderForTypeAhead);
                }
            }

            contextLogger
                    .debug("Elasticsearch Type ahead query : {}", boolQueryBuilderForTypeAhead);
            return boolQueryBuilderForTypeAhead;
        });
    }

    /**
     * Builds a {@link SearchRequest} based on the specified  {@link ESIndexTypeEnum} and {@link SearchSourceBuilder}.
     *
     * @param indexType           The ESIndexTypeEnum used to determine which index alias to search.
     * @param searchSourceBuilder The SearchSourceBuilder used to specify the search criteria.
     * @return A SearchRequest object with the specified index alias and search criteria.
     */
    private SearchRequest buildSearchRequest(ESIndexTypeEnum indexType, SearchSourceBuilder searchSourceBuilder,
                                             long fromDate, long toDate) {
        SearchRequest searchRequest;
        String alias = BaseElasticsearchClient.getIndexByType(indexType) + "_read";
        if (indexType == ESIndexTypeEnum.WRITE_ONCE && fromDate != 0L) {
            String[] indicesToBeScanned = getIndexNameArrayBasedOnRange(fromDate, toDate, alias);
            // Logging all index name
            contextLogger.debug("Total no of Indexes : {}, to be scanned for searchWithinDateRange API : {}",
                    indicesToBeScanned.length, Arrays.asList(indicesToBeScanned));
            searchRequest = new SearchRequest(indicesToBeScanned);
            // Set ignore_unavailable -  OpenSearch will not return an error if any of the specified indexes
            // are not available.
            searchRequest.indicesOptions().ignoreUnavailable();
        } else {
            searchRequest = new SearchRequest(getIndexAliasByTypeAndAction(indexType,
                    ElasticsearchActionType.READ));
        }
        searchRequest.source(searchSourceBuilder);

        return searchRequest;
    }

    /**
     * This converts a stringified json  to an XContentBuilder
     *
     * @param sourceString stringified json to be converted
     * @return XContentBuilder
     */
    private XContentBuilder stringToXContentBuilder(String sourceString) {
        try (XContentBuilder builder = XContentFactory.jsonBuilder()) {
            JsonObject jsonObject = JsonObject.fromJson(sourceString).get();

            builder.map(jsonObject.getMap());
            return builder;
        } catch (IOException e) {
            contextLogger.error("OS_SubType: Error while parsing source returned from opensearch response,",
                    e.getMessage());
            throw new OpenSearchException(e);
        }
    }

    /**
     * This converts a stringified json  to an org.elasticsearch.common.xcontent.XContentBuilder
     *
     * @param sourceString stringified json to be converted
     * @return org.elasticsearch.common.xcontent.XContentBuilder
     */
    private org.elasticsearch.xcontent.XContentBuilder stringToXContentBuilderES(String sourceString) {
        try (org.elasticsearch.xcontent.XContentBuilder builder = org.elasticsearch.xcontent.XContentFactory
                .jsonBuilder()) {
            JsonObject jsonObject = JsonObject.fromJson(sourceString).get();

            builder.map(jsonObject.getMap());
            return builder;
        } catch (IOException e) {
            contextLogger.error("OS_SubType: Error while parsing source returned from opensearch response,",
                    e.getMessage());
            throw new InternalException(e);
        }
    }

    /**
     * Executes a {@link SearchRequest} asynchronously using the RestHighLevelClientRx and returns a Single
     * of {@link SearchResponse}.
     *
     * @param searchRequest The SearchRequest object containing the search criteria.
     * @return A Single of SearchResponse representing the results of the search.
     */
    private Single<SearchResponse> executeSearchRequest(SearchRequest searchRequest) {
        return Single.fromCallable(() -> restHighLevelClient.search(searchRequest, RequestOptions.DEFAULT))
                .observeOn(Schedulers.io())
                .doOnError(error -> contextLogger.error("Error executing search request: {}",
                        error.getMessage(), error))
                .map(searchResponse -> {
                    Arrays.stream(searchResponse.getHits().getHits())
                            .forEach(hit -> {
                                String newSourceAsString = ElasticsearchUtils
                                        .revertCustomAttributeSubstitution(hit
                                        .getSourceAsString());
                                XContentBuilder xcontentBuilder = stringToXContentBuilder(newSourceAsString);
                                hit.sourceRef(BytesReference.bytes(xcontentBuilder));
                            });
                    return searchResponse;
                });

    }

    /**
     * Generates an array of index names within {@code fromDate} - 2 days to {@code toDate} + 3 days,
     * plus the seed index (the oldest index pointed to by the write_once_read alias).
     *
     * @param fromDate The start date of the range (inclusive) in milliseconds since the epoch.
     * @param toDate   The end date of the range (inclusive) in milliseconds since the epoch.
     * @param alias    The alias for the seed index.
     * @return An array of index names within the adjusted date range.
     */
    private String[] getIndexNameArrayBasedOnRange(long fromDate, long toDate, String alias) {
        // Adjust fromDate by subtracting 2 days (2 * 86400000 milliseconds) to cover missing index case
        // due to rollover edge case.
        fromDate -= (2 * 86400000L);
        // Adjust toDate by adding 3 days (3 * 86400000 milliseconds) to cover replayed error documents
        // on the next day / next to next day.
        toDate += (3 * 86400000L);

        // Generate indices within the adjusted date range.
        List<String> indicesInRange = ElasticsearchIndexGenerator.generateIndices(fromDate, toDate);
        // Include the seed index
        getSeedIndex(alias).ifPresent(indicesInRange::add);
        return indicesInRange.toArray(new String[0]);
    }

    /**
     * Retrieves the seed index associated with the given alias from OpenSearch.
     *
     * @param aliasName The alias name for which to retrieve the seed index.
     * @return An {@link Optional} containing the seed index if present in the cache or retrieved from OpenSearch,
     * @throws InternalException If an error occurs while fetching the seed index from OpenSearch.
     */
    private Optional<String> getSeedIndex(String aliasName) {
        // Check if the index is present in the cache
        String cachedIndex = INDEX_CACHE.get(aliasName);
        if (cachedIndex != null) {
            return Optional.of(cachedIndex);
        }

        try {
            GetAliasesRequest getReadAliasesRequest = new GetAliasesRequest(aliasName);
            GetAliasesResponse getIndexResponse = restHighLevelClient.indices().getAlias(getReadAliasesRequest,
                    RequestOptions.DEFAULT);

            Set<String> indices = getIndexResponse.getAliases().keySet();
            if (CollectionUtils.isEmpty(indices)) {
                Optional.empty(); // No date-based indices found
            }

            // Find the oldest index
            String oldestIndex = indices.stream()
                    .min(String::compareTo)
                    .orElse(null);

            // Cache the result with a 5-minute expiration
            INDEX_CACHE.put(aliasName, oldestIndex);
            SCHEDULER.schedule(() -> {
                INDEX_CACHE.remove(aliasName);
                contextLogger.debug("Seed index cache invalidated");
            }, 10, TimeUnit.MINUTES);
            contextLogger.debug("Seed index fetched from OpenSearch is {}", oldestIndex);
            return Optional.of(oldestIndex);
        } catch (IOException e) {
            contextLogger.error("Error while fetching seed index from OpenSearch", e);
            throw new InternalException("Error while fetching seed index from OpenSearch", e);
        }
    }

    /**
     * Builds a nested query based on the input string.
     *
     * @param input the input string containing clauses to be included in the query
     * @return the nested query builder
     */
    private static Single<QueryBuilder> buildNestedQuery(String input) {
        AtomicReference<Boolean> isCustomError = new AtomicReference<>(false);
        return Single.fromCallable(() -> getClauses(input))
                .flatMap(clauses -> {
                    if (clauses.length == 1) {
                        return Single.just(QueryBuilders.boolQuery().must(QueryBuilders.nestedQuery(
                                getNestedFieldPath(getAbsoluteFieldPath(clauses[0])),
                                QueryBuilders.queryStringQuery(clauses[0]),
                                ScoreMode.Avg)));
                    } else {
                        // To keep track of clause and its number of occurrence to handle the duplicates
                        ConcurrentHashMap<String, Integer> clauseVsNoOfOccurrenceMap = new ConcurrentHashMap<>();
                        return Flowable.fromArray(clauses)
                                .map(currentClause -> {
                                    QueryBuilder nestedQueryBuilder = QueryBuilders.nestedQuery(
                                            getNestedFieldPath(getAbsoluteFieldPath(currentClause)),
                                            QueryBuilders.queryStringQuery(currentClause),
                                            ScoreMode.Avg
                                    );
                                    return new NestedQueryBuilderWithClause(currentClause, nestedQueryBuilder);
                                })
                                .scan((previous, current) -> {
                                    String previousClause = previous.getClause();
                                    String currentClause = current.getClause();

                                    BoolQueryBuilder boolQuery = QueryBuilders.boolQuery();

                                    String previousClauseAsKey = previousClause.toLowerCase();
                                    int previousClauseOccurrence = clauseVsNoOfOccurrenceMap.getOrDefault(
                                            previousClauseAsKey, 0) + 1;
                                    clauseVsNoOfOccurrenceMap.put(previousClauseAsKey, previousClauseOccurrence);

                                    String currentClauseAsKey = currentClause.toLowerCase();
                                    int currentClauseOccurrence = clauseVsNoOfOccurrenceMap.getOrDefault(
                                            currentClauseAsKey, 0) + 1;

                                    String operator = input.substring(
                                            findNthOccurrence(input, previousClause, previousClauseOccurrence)
                                                    + previousClause.length() + 1,
                                            findNthOccurrence(input, currentClause, currentClauseOccurrence)
                                    ).trim().toUpperCase();

                                    switch (operator) {
                                        case "AND":
                                            boolQuery.must(previous.getQueryBuilder());
                                            boolQuery.must(current.getQueryBuilder());
                                            break;
                                        case "OR":
                                            boolQuery.should(previous.getQueryBuilder());
                                            boolQuery.should(current.getQueryBuilder());
                                            break;
                                        case "":
                                            isCustomError.set(true);
                                            throw new BadRequestException("Operator is missing after \""
                                                    + previousClause + "\" in nestedQuery parameter. "
                                                    + "Allowed values are "
                                                    + Arrays.toString(ESLogicalOperatorEnum.values()) + " only.");
                                        default:
                                            isCustomError.set(true);
                                            throw new BadRequestException("Invalid operator specified after \""
                                                    + previousClause + "\" in nestedQuery parameter. Allowed values "
                                                    + "are " + Arrays.toString(ESLogicalOperatorEnum.values())
                                                    + " only.");
                                    }
                                    return new NestedQueryBuilderWithClause(currentClause, boolQuery);
                                })
                                .map(NestedQueryBuilderWithClause::getQueryBuilder)
                                .lastOrError();
                    }
                })
                .onErrorResumeNext(throwable -> isCustomError.get()
                        ? Single.error(throwable)
                        : Single.error(new BadRequestException("Incorrect format of NestedQuery. "
                        + "Format should be: nestedFieldAbsolutePath:\"value\" logicalOperator "
                        + "nestedFieldAbsolutePath:\"value\" ...")));
    }

    /**
     * A helper class for storing a nested query clause and its corresponding QueryBuilder object.
     */
    private static class NestedQueryBuilderWithClause {
        private final String clause;
        private final QueryBuilder queryBuilder;

        public NestedQueryBuilderWithClause(String clause, QueryBuilder queryBuilder) {
            this.clause = clause;
            this.queryBuilder = queryBuilder;
        }

        public String getClause() {
            return clause;
        }

        public QueryBuilder getQueryBuilder() {
            return queryBuilder;
        }
    }

    /**
     * Extracts clauses from the input string.
     *
     * @param input the input string
     * @return an array of clauses
     */
    private static String[] getClauses(String input) {
        String regex = "(?<=\\s|^)(?:\"(?:\\\\\"|[^\"])+\"|[^\"\\s])+\\s*:\\s*(?:\"(?:\\\\\"|[^\"])+\"|[^\"\\s])+";
        Pattern pattern = Pattern.compile(regex);
        Matcher matcher = pattern.matcher(input);
        List<String> clauses = new ArrayList<>();
        while (matcher.find()) {
            clauses.add(matcher.group());
        }
        return clauses.toArray(String[]::new);
    }

    /**
     * Finds the index of the nth occurrence of a substring in a string.
     *
     * @param str    the string to search
     * @param substr the substring to search for
     * @param nth    the number of occurrences to find
     * @return the index of the nth occurrence of the substring, or -1 if not found
     */
    public static int findNthOccurrence(String str, String substr, int nth) {
        int index = str.indexOf(substr);
        while (index >= 0 && --nth > 0) {
            index = str.indexOf(substr, index + 1);
        }
        return index;
    }

    /**
     * Gets the absolute field path from the supplied clause
     *
     * @param clause : clause containing the field and path (e.g. dnpUser.phones.phoneNumberType)
     * @return String  absolute field path (e.g. dnpUser.phones)
     */
    private static String getAbsoluteFieldPath(String clause) {
        int index = clause.indexOf(':', clause.indexOf(':') + 1); // find index of second ':'
        return clause.substring(0, index); // extract first part of string
    }

    /**
     * To check whether supplied field is nested or not
     * @param absoluteFieldPath : Path to be checked (E.g. dnpUser.phones.phoneNumberType, dnpUser.college)
     * @return boolean : boolean result
     */
    private boolean isNestedField(String absoluteFieldPath) {
        if (absoluteFieldPath.split("[.]", 0).length > 2) {
            return isImmediateParentFieldNested(absoluteFieldPath);
        }
        return false;
    }

    /**
     * To get the path from the supplied field
     *
     * @param absoluteFieldPath : Field along with path (E.g. dnpUser.phones.phoneNumberType)
     * @return String : Path (E.g. dnpUser.phones)
     */
    private static String getNestedFieldPath(String absoluteFieldPath) {
        if (absoluteFieldPath.endsWith(".keyword") || absoluteFieldPath.endsWith(".normalized")) {
            return getNestedFieldPath(absoluteFieldPath.substring(0, absoluteFieldPath.lastIndexOf(".")));
        }
        var nestedFieldPath = absoluteFieldPath.substring(0, absoluteFieldPath.lastIndexOf("."));
        if (nestedFieldPath.contains("\\")) {
            return nestedFieldPath.replace("\\", "");
        }
        return nestedFieldPath;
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

        // Use a flag to determine whether to retry with a new OpenSearch client if the token is expired.
        AtomicBoolean isRetryWithNewESClient = new AtomicBoolean(false);

        return validateAccessAndInitialize(indexType, VECTOR_DELETE_WHITELIST_APPS, isRetryWithNewESClient)
                .andThen(defer(() ->
                        Single.fromCallable(() -> restHighLevelClient.deleteByQuery(deleteByQueryRequest,
                                        RequestOptions.DEFAULT))
                        .observeOn(Schedulers.io())))
                .retry(err -> isTokenExpiryError(err, isRetryWithNewESClient));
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

        // Use a flag to determine whether to retry with a new OpenSearch client if the token is expired.
        AtomicBoolean isRetryWithNewESClient = new AtomicBoolean(false);

        return validateAccessAndInitialize(indexType, VECTOR_DELETE_WHITELIST_APPS, isRetryWithNewESClient)
                .andThen(defer(() ->
                        Single.fromCallable(() -> restHighLevelClient.deleteByQuery(deleteByQueryRequest,
                                        RequestOptions.DEFAULT))
                        .observeOn(Schedulers.io())))
                .retry(err -> isTokenExpiryError(err, isRetryWithNewESClient));
    }

    /**
     * Internal method to index list of JSON payloads into the specified OpenSearch index.
     * @param indexType  type of ES index to write to
     * @param payload    list of json documents (each as String), to be indexed
     * @param opType     type of operation update or create
     * @param apiVersion The version of WV ES API
     * @param isTLS3Request    flag to identify if the request is coming from tls3 client
     * @return A Single {@link BulkResponse} object containing the information returned by Amazon elasticsearch for
     *      the index request.
     */
    private Single<BulkResponse> indexInternal(ESIndexTypeEnum indexType,
                                              List<String> payload,
                                              DocWriteRequest.OpType opType,
                                              ESApiVersionEnum apiVersion,
                                              Boolean isTLS3Request) {

        contextLogger.debug("received index request for {} with payload  {}", indexType, payload);
        AtomicReference<ElasticsearchCustomizationCache.ElasticsearchCustomizationCacheBundledEntry>
                elasticsearchCustomizationCacheBundledEntry = new AtomicReference<>();

        ClientSchemaManager schemaManager = SCHEMA_MANAGERS.getOrDefault(indexType, clientSchemaManager);
        return Observable.fromIterable(payload)
                .flatMapSingle(jsonObj -> {
                    JsonObject payloadJson = JsonObject.fromJson(jsonObj).get();
                    return ElasticsearchUtils
                            .getElasticsearchCustomizationCacheEntry(
                                    application, payloadJson.getString(SCHEMA_ID),
                                    payloadJson.getInteger(SCHEMA_VERSION),
                                    payloadJson.getString(SUBTYPE), getSolutionId(),
                                    contextLogger, this.redisClient.init(), indexType, restHighLevelClient,
                                    dnpContextRx, schemaManager)
                            .flatMapSingle(cacheEntry -> {
                                elasticsearchCustomizationCacheBundledEntry.set(cacheEntry);
                                return Single.just(jsonObj);
                            })
                            .toMaybe()
                            .flatMapSingle(currentPayload -> {
                                if (!indexType.equals(ESIndexTypeEnum.VECTOR)) {
                                    return SubTypeUtils
                                            .validateSubTypeFieldAgainstSchema(null, contextLogger,
                                                    schemaManager, currentPayload)
                                            .andThen(Single.just(currentPayload));
                                } else {
                                    contextLogger.info("Skipped validateSubTypeFieldAgainstSchema for vector "
                                            + "index request");
                                    return Single.just(currentPayload);
                                }
                            });
                })
                .flatMapSingle(currentPayload -> {
                    JsonNode payloadBeingModified = JsonUtils.fromString(currentPayload);
                    String schemaId = payloadBeingModified.get(SCHEMA_ID).textValue();
                    int schemaVersion = payloadBeingModified.get(SCHEMA_VERSION).intValue();
                    return validateDoc(payloadBeingModified, opType, schemaManager, indexType)
                            .flatMap(validationResult -> {
                                if (validationResult.getResult().isSuccess()) {
                                    contextLogger.debug("payload sent "
                                            + "to validatePayloadAgainstESMapping: {}", payloadBeingModified);
                                    return prepareFinalPayload(schemaId, schemaVersion, indexType, payloadBeingModified)
                                            .andThen(Single.defer(() ->
                                                    validatePayloadAgainstESMapping(Json.IMPL.getMapper()
                                                                    .writerWithDefaultPrettyPrinter()
                                                                    .writeValueAsString(payloadBeingModified),
                                                            indexType, apiVersion,
                                                            this.restHighLevelClient, dnpContextRx,
                                                            elasticsearchCustomizationCacheBundledEntry.get())
                                                            .map(mappingResult -> {
                                                                contextLogger.debug("payload after "
                                                                        + " validatePayloadAgainstESMapping: {}",
                                                                        mappingResult);
                                                                validationResult
                                                                        .setResult(JsonObject.fromJson(mappingResult));
                                                                return validationResult;
                                                            })
                                            ));
                                } else {
                                    return Single.just(validationResult);
                                }
                            });
                })
                .toList()
                .map(x -> x.stream().collect(Collectors.partitioningBy(vr -> vr.getResult().isSuccess())))
                .flatMap(schemaValidationResult -> {
                    List<ElasticsearchValidationResult> successes =
                            schemaValidationResult.getOrDefault(Boolean.TRUE, Collections.emptyList());

                    // filter for all the documents that have id field. For documents that have already existed
                    // this would be an update operation. We'd need to check for schema version and access control
                    var docsWithId = getDocMapWithLookupKey(successes);

                    var indexedDocMap = getInternal(restHighLevelClient, indexType, docsWithId.keySet());
                    var idToContentMap = indexedDocMap.entrySet().stream()
                            .collect(Collectors.toMap(Map.Entry::getKey, item -> item.getValue().getRight()));
                    var idToIndexMap = indexedDocMap.entrySet().stream()
                            .collect(Collectors.toMap(Map.Entry::getKey, item -> item.getValue().getLeft()));

                    // Validate existence of documents in OpenSearch based on opType and feature flags.
                    boolean isCreateValidationEnabled = FeatureToggleClient.check(
                            TL_73449_WV_ES_ENABLE_DOC_EXISTENCE_CHECK_ON_CREATE, false, dnpContextRx);
                    boolean isUpdateValidationEnabled = FeatureToggleClient.check(
                            TL_73449_WV_ES_ENABLE_DOC_EXISTENCE_CHECK_ON_UPDATE, false, dnpContextRx);

                    if (opType == DocWriteRequest.OpType.CREATE && isCreateValidationEnabled) {
                        List<String> existingDocIds = docsWithId.keySet().stream()
                                .filter(idToIndexMap::containsKey)
                                .collect(Collectors.toList());

                        if (!existingDocIds.isEmpty()) {
                            throw new BadRequestException(
                                    String.format("Documents with IDs %s already exist in AWS OpenSearch: create "
                                            + "operation cannot proceed", existingDocIds));
                        }
                    }

                    if (opType == DocWriteRequest.OpType.UPDATE && isUpdateValidationEnabled) {
                        List<String> missingDocIds = docsWithId.keySet().stream()
                                .filter(id -> !idToIndexMap.containsKey(id))
                                .collect(Collectors.toList());

                        if (!missingDocIds.isEmpty()) {
                            throw new NotFoundException(
                                    String.format("Documents with IDs %s are missing: update operation "
                                            + "cannot proceed", missingDocIds));
                        }
                    }

                    var createAccessControlCheckResult =
                            getCreateAccessControlValidationResult(successes, idToIndexMap);
                    var updateAccessControlCheckResult =
                            getUpdateAccessControlValidationResult(idToContentMap, docsWithId);

                    return Single.just(new ValidationLists(idToContentMap,
                            idToIndexMap,
                            schemaValidationResult,
                            createAccessControlCheckResult,
                            updateAccessControlCheckResult));

                }).flatMap(validationLists -> getContentValidationResult(
                                    validationLists.idToContentMap,
                                    getDocMapWithLookupKey(validationLists.updateAccessControlCheckResult.getOrDefault(
                                                    Boolean.TRUE, Collections.emptyList())), contextLogger,
                        schemaManager, indexType)
                            .map(result -> {
                                validationLists.contentValidationResult = result;
                                return validationLists;
                            }
                )).map(validationLists  -> {
                    var opensearchPayloads = new ArrayList<OpensearchPayload>();
                    BulkRequest request = new BulkRequest();
                    var contentValidationFailures = validationLists.contentValidationResult.getOrDefault(Boolean.FALSE,
                            Collections.emptyList());

                    List<ElasticsearchValidationResult> failures = Stream.concat(Stream.concat(Stream.concat(
                            validationLists.getSchemaValidationFailures().stream(),
                            contentValidationFailures.stream()),
                            validationLists.getUpdateAccessControlCheckFailures().stream()),
                            validationLists.getCreateAccessControlCheckFailures().stream())
                            .collect(Collectors.toList());

                    handleValidationFailures(failures);

                    var successes = validationLists.schemaValidationResult
                            .getOrDefault(Boolean.TRUE, Collections.emptyList());
                    successes.stream().map(s -> {
                        var docMap = s.getResult().get().getMap();
                        if (s.processNetworkIdExists() && dnpHeaderData.getProcessNetworkId() != null) {
                            ((Map<String, String>) docMap.get(docMap.get(SCHEMA_ID)))
                                    .put(PROCESS_NETWORK_ID, dnpHeaderData.getProcessNetworkId());
                        }

                        populateCurrentState(s, docMap);

                        docMap.put(APP_NAME, dnpHeaderData.getAppName());
                        docMap.put(DATASPACE, dnpHeaderData.getDataSpace());
                        docMap.put(OWNER_ID, dnpHeaderData.getOwnerId());
                        docMap.put(CONTEXTUAL_OWNER_ID, dnpHeaderData.getContextualOwner());
                        String targetIndex = getIndexAliasByTypeAndAction(indexType, ElasticsearchActionType.WRITE);

                        JsonObject payloadJson = JsonObject.fromJson(s.getInputToValidate()).get();
                        String requestedSubType = payloadJson.getString("subType");

                        String schemaId = payloadJson.getString("schemaId");
                        // For an existing data, instead of the write alias we need to know which index the they're from
                        // and write it back to the original location
                        if (s.getDocId() != null && validationLists.idToIndexMap.get(s.getDocId()) != null) {
                            targetIndex = validationLists.idToIndexMap.get(s.getDocId());

                            var oldDoc = validationLists.idToContentMap.get(s.getDocId());
                            if (isTLS3Request) {
                                docMap.put(LAST_UPDATED_DATE_TIME, payloadJson
                                        .getValue(LAST_UPDATED_DATE_TIME));
                                if (payloadJson.containsKey(CREATION_DATE_TIME)) {
                                    docMap.put(CREATION_DATE_TIME, payloadJson.getValue(CREATION_DATE_TIME));
                                } else if (oldDoc.containsKey(CREATION_DATE_TIME)) {
                                    docMap.put(CREATION_DATE_TIME, oldDoc.get(CREATION_DATE_TIME));
                                }
                            } else {
                                docMap.put(LAST_UPDATED_DATE_TIME, String.valueOf(DnpUtils.utcNow()));
                                // if the existing document already contains CREATION_DATE_TIME, use the same
                                if (oldDoc.containsKey(CREATION_DATE_TIME)) {
                                    docMap.put(CREATION_DATE_TIME, oldDoc.get(CREATION_DATE_TIME));
                                }
                            }
                            docMap.put(LAST_UPDATED_BY_USER_ID, getUserId());
                            // if the existing document already contains CREATED_BY_USER_ID, use the same
                            if (oldDoc.containsKey(CREATED_BY_USER_ID)) {
                                docMap.put(CREATED_BY_USER_ID, oldDoc.get(CREATED_BY_USER_ID));
                            }
                            docMap.put(LAST_UPDATED_BY_AGENT_ID, getAgentId());
                            // if the existing document already contains CREATED_BY_AGENT_ID, use the same
                            if (oldDoc.containsKey(CREATED_BY_AGENT_ID)) {
                                docMap.put(CREATED_BY_AGENT_ID, oldDoc.get(CREATED_BY_AGENT_ID));
                            }

                            String existingSubType = (String) oldDoc.get("subType");
                            if (!Objects.equals(existingSubType, requestedSubType)) {
                                throw new InternalException("Invalid subtype: \""
                                        + requestedSubType
                                        + "\" must be same as previous. For doc Id: "
                                        + payloadJson.getString("id"));
                            }
                        } else {
                            var creationTime = isTLS3Request
                                    ? payloadJson.getValue(CREATION_DATE_TIME) : String.valueOf(DnpUtils.utcNow());
                            var updatedDateTime = isTLS3Request
                                    ? payloadJson.getValue(LAST_UPDATED_DATE_TIME) : String.valueOf(DnpUtils.utcNow());
                            docMap.put(CREATION_DATE_TIME, creationTime);
                            docMap.put(CREATED_BY_USER_ID, getUserId());
                            docMap.put(CREATED_BY_AGENT_ID, getAgentId());
                            docMap.put(LAST_UPDATED_DATE_TIME, updatedDateTime);
                        }
                        // removal of 2 additional fields related to cache and podname, those were added for S3 and
                        // TLS3 only.
                        docMap.remove(CACHE_ENTRY_CREATION_DATE_TIME);
                        docMap.remove(POD_NAME);

                        var docId = new StringBuilder();
                        DocWriteRequest<?> req = (opType == DocWriteRequest.OpType.UPDATE)
                                ? toUpdateRequest(targetIndex, docMap, docId)
                                : toIndexRequest(targetIndex, docMap, opType, docId);

                        try {
                            OpensearchPayload opensearchPayload = new OpensearchPayload()
                                    .withDocId(docId.toString())
                                    .withPayload(Json.IMPL.getMapper().writeValueAsString(docMap))
                                    .withTargetIndex(targetIndex)
                                    .withOperationType(opType.name());
                            return Pair.of(req, opensearchPayload);
                        } catch (JsonProcessingException e) {
                            throw new InternalException("Invalid JSON format for ES Document in request", e);
                        }
                    }).forEachOrdered(pair -> {
                        request.add(pair.getLeft());
                        opensearchPayloads.add(pair.getRight());
                    });
                    return Pair.of(request, opensearchPayloads);
                }).flatMap(pair -> sendBulkRequests(pair.getLeft(), pair.getRight(), opType));
    }

    /**
     * Prepares the final payload by applying necessary transformations based on index type.
     * For VECTOR index types, applies vector embedding field transformations.
     *
     * @param schemaId the schema identifier
     * @param schemaVersion the schema version
     * @param indexType the Elasticsearch index type
     * @param payloadBeingModified the JSON payload to modify
     * @return Completable that completes when payload preparation is finished
     */
    private Completable prepareFinalPayload(String schemaId, int schemaVersion, ESIndexTypeEnum indexType,
                                            JsonNode payloadBeingModified) {
        if (indexType != ESIndexTypeEnum.VECTOR) {
            return Completable.complete();
        }

        // Step 1: Schema lookup
        return Single.fromCallable(() -> {
            contextLogger.debug("prepareFinalPayload called with schemaId: {}, schemaVersion: {}, "
                    + "indexType: {}", schemaId, schemaVersion, indexType);
            contextLogger.debug("vdbClientSchemaManager instance: {}", vdbClientSchemaManager);
            Optional<Schema> schemaOptional = vdbClientSchemaManager.getSchema(schemaId, schemaVersion);
            if (schemaOptional.isEmpty()) {
                contextLogger.warn("Schema not found for schemaId: {} and version: {}", schemaId, schemaVersion);
                throw new BadRequestException("Schema not found for schemaId: " + schemaId + " and version:"
                        + schemaVersion);
            }

            Schema schema = schemaOptional.get();
            Map<String, IndexDef> indexMap = schema.getIndexMap();

            // Collect vector embedding fields and process them
            List<String> vectorEmbeddingFields = indexMap.values().stream()
                    .filter(indexDef -> (indexDef.getIndexMode() == IndexMode.VECTORDB_EMBEDDING
                            && !indexDef.getFields().get(0).contains("/*/")))
                    .map(indexDef -> normalizeFieldPath(indexDef.getFields().get(0)))
                    .collect(Collectors.toList());

            if (vectorEmbeddingFields.isEmpty()) {
                contextLogger.debug("No vector embedding fields found for schema: {}", schemaId);
            }
            return vectorEmbeddingFields;
        })
        // Step 2: for each vector embedding field, call getEmbeddings then apply transformation
        .flatMapCompletable(vectorEmbeddingFields ->
                Observable.fromIterable(vectorEmbeddingFields)
                        .flatMapCompletable(fieldPath ->
                                transformVectorEmbeddedField(payloadBeingModified, fieldPath)
                                        .onErrorResumeNext(e -> {
                                            if (e instanceof BadRequestException) {
                                                return Completable.error(
                                                        new BadRequestException("Failed to transform "
                                                                + "vector field: " + fieldPath, e));
                                            }
                                            return Completable.error(e);
                                        })
                        )
                        .doOnComplete(() -> contextLogger.debug(
                                "Applied vector transformations to {} fields for schema: {}",
                                vectorEmbeddingFields.size(), schemaId))
        );
    }

    /**
     * Normalizes the field path by removing wildcard patterns.
     *
     * @param fieldPath the original field path
     * @return normalized field path
     */
    private String normalizeFieldPath(String fieldPath) {
//        return fieldPath.replace("/*/", "/");
        return fieldPath;
    }

    /**
     * Transforms a vector field by creating a new structure with _vectors suffix
     * containing an array of objects, each with a _vector field.
     *
     * @param payloadBeingModified the JSON payload to modify
     * @param fieldPath the path to the field that needs vector transformation
     * @throws BadRequestException if the vector data format is invalid
     */
    private Completable transformVectorEmbeddedField(JsonNode payloadBeingModified, String fieldPath)
            throws BadRequestException {
        if (!(payloadBeingModified instanceof ObjectNode)) {
            contextLogger.debug("Payload is not an ObjectNode, skipping transformation for path: {}", fieldPath);
            return Completable.complete();
        }

        ObjectNode rootNode = (ObjectNode) payloadBeingModified;
        String[] pathParts = fieldPath.split("/");

        if (pathParts.length < 2) {
            contextLogger.debug("Invalid field path format: {}", fieldPath);
            return Completable.complete();
        }

        // Navigate to the parent node of the target field
        ObjectNode currentNode = rootNode;
        for (int i = 1; i < pathParts.length - 1; i++) {
            JsonNode nextNode = currentNode.get(pathParts[i]);
            if (!(nextNode instanceof ObjectNode)) {
                contextLogger.debug("Cannot navigate to field path: {} at segment: {}", fieldPath, pathParts[i]);
                return Completable.complete();
            }
            currentNode = (ObjectNode) nextNode;
        }

        String fieldName = pathParts[pathParts.length - 1];
        JsonNode rawValue = currentNode.get(fieldName);

        if (rawValue == null || rawValue.isNull()) {
            contextLogger.debug("Field missing or null, skipping transformation: {}", fieldPath);
            return Completable.complete();
        }

        final ObjectNode parentNode = currentNode;

        // Handle array rawValue - call getEmbeddings for each element and combine
        if (rawValue.isArray()) {
            List<Single<ArrayNode>> embeddingCalls = new ArrayList<>();
            for (JsonNode element : rawValue) {
                // Json Null check
                if (element.isNull()) {
                    contextLogger.warn("Skipping blank value for array embedding at path: {}", fieldPath);
                    continue;
                }

                String textValue = element.isTextual() ? element.textValue()
                        : element.isValueNode() ? element.asText() : element.toString();

                // String null and empty check
                if (textValue == null || textValue.trim().isEmpty()) {
                    contextLogger.warn("Skipping blank value for array embedding at path: {}", fieldPath);
                    continue;
                }

                embeddingCalls.add(SemanticSearchToOpenSearchQueryConverter.getEmbeddings(dnpContextRx, textValue));
            }

            // Single.zip requires non-null and non-empty value for embeddingCalls, exception otherwise
            if (embeddingCalls.isEmpty()) {
                contextLogger.debug("No valid values found for array embedding at path: {}", fieldPath);
                return Completable.complete();
            }

            return Single.zip(embeddingCalls, results -> {
                ArrayNode combinedEmbeddings = OBJECT_MAPPER.createArrayNode();
                for (Object result : results) {
                    ArrayNode embeddingResult = (ArrayNode) result;
                    if (embeddingResult != null && !embeddingResult.isEmpty()) {
                        combinedEmbeddings.add(embeddingResult);
                    }
                }
                return combinedEmbeddings;
            })
            .flatMapCompletable(combinedEmbeddings -> {
                if (combinedEmbeddings.isEmpty()) {
                    contextLogger.debug("All embedding results are empty, skipping transformation: {}",
                            fieldPath);
                    return Completable.complete();
                }
                contextLogger.debug("Combined embedding result : {}", combinedEmbeddings);
                transformNestedVectorArray(parentNode, fieldName, combinedEmbeddings, fieldPath);
                return Completable.complete();
            });
        }

        final String textValueForEmbedding = rawValue.isTextual() ? rawValue.textValue()
                : rawValue.isValueNode() ? rawValue.asText() : rawValue.toString();

        if (textValueForEmbedding == null || textValueForEmbedding.trim().isEmpty()) {
            contextLogger.warn("Text value is blank, skipping non-array embedding transformation: {}", fieldPath);
            return Completable.complete();
        }

        return SemanticSearchToOpenSearchQueryConverter
                .getEmbeddings(dnpContextRx, textValueForEmbedding)
                .flatMapCompletable(embeddingResult -> {
                    if (embeddingResult == null || !embeddingResult.isArray() || embeddingResult.isEmpty()) {
                        contextLogger.debug("Embedding result is empty, skipping transformation: {}", fieldPath);
                        return Completable.complete();
                    }
                    contextLogger.debug("Embedding result : {}", embeddingResult);
                    transformFlatVectorArray(parentNode, fieldName, embeddingResult, fieldPath);
                    return Completable.complete();
                });
    }

    /**
     * Transforms a flat vector array into the embedding structure.
     * Input  : [[v1, V2, V3], [v11, v12]]
     * Output : fieldName_vectors -> fieldName_vector
     */
    private void transformFlatVectorArray(ObjectNode parentNode, String fieldName,
                                          JsonNode originalValue, String fieldPath)
            throws BadRequestException {

        int vectorCount = originalValue.size();
        String vectorsFieldName = fieldName + "_vectors";
        String vectorFieldName = fieldName + "_vector";

        contextLogger.debug(
                "Transforming flat vector field: {}, vectorCount={}",
                fieldPath, vectorCount
        );

        ArrayNode vectorsArray = parentNode.arrayNode();

        for (int i = 0; i < vectorCount; i++) {
            JsonNode vectorNode = originalValue.get(i);

            if (!vectorNode.isArray()) {
                contextLogger.debug(
                        "Invalid flat vector at {}[{}], foundType={}",
                        fieldPath, i, vectorNode.getNodeType()
                );
                throw new BadRequestException(
                        "Invalid vector data at " + fieldPath + "[" + i + "]"
                );
            }

            // Create an object for each vector
            ObjectNode vectorObject = parentNode.objectNode();
            vectorObject.set(vectorFieldName, vectorNode);
            vectorsArray.add(vectorObject);
        }

        parentNode.set(vectorsFieldName, vectorsArray);

        contextLogger.debug(
                "Completed flat vector transformation: {} -> {}, vectors={}",
                fieldPath, vectorsFieldName, vectorCount
        );
    }


    /**
     * Transforms a nested (array-of-arrays) vector field into the embedding structure.
     *
     * Input  : [[[v1, V2, V3], [v11, V12]], [[v21, V22, V23]]]
     * Output : fieldName_vectors_array -> fieldName_vectors -> fieldName_vector
     */
    private void transformNestedVectorArray(ObjectNode parentNode,
                                            String fieldName,
                                            JsonNode originalValue,
                                            String fieldPath)
            throws BadRequestException {

        int groupCount = originalValue.size();
        String outerFieldName = fieldName + "_vectors_array";
        String innerFieldName = fieldName + "_vectors";
        String vectorFieldName = fieldName + "_vector";

        contextLogger.debug(
                "Transforming nested vector field: {}, groupCount={}",
                fieldPath, groupCount
        );

        ArrayNode outerArray = parentNode.arrayNode();

        for (int i = 0; i < groupCount; i++) {
            JsonNode groupNode = originalValue.get(i);

            if (!groupNode.isArray()) {
                contextLogger.debug(
                        "Invalid nested vector group at {}[{}], foundType={}",
                        fieldPath, i, groupNode.getNodeType()
                );
                throw new BadRequestException(
                        "Invalid nested vector structure at " + fieldPath + "[" + i + "]"
                );
            }

            int innerCount = groupNode.size();
            ObjectNode outerObj = parentNode.objectNode();
            ArrayNode innerArray = parentNode.arrayNode();

            contextLogger.debug(
                    "Processing vector group {} at {}, vectorCount={}",
                    i, fieldPath, innerCount
            );

            for (int j = 0; j < innerCount; j++) {
                JsonNode vectorNode = groupNode.get(j);

                if (!vectorNode.isArray()) {
                    contextLogger.debug(
                            "Invalid nested vector at {}[{}][{}], foundType={}",
                            fieldPath, i, j, vectorNode.getNodeType()
                    );
                    throw new BadRequestException(
                            "Invalid vector at " + fieldPath + "[" + i + "][" + j + "]"
                    );
                }

                ObjectNode vectorObject = parentNode.objectNode();
                vectorObject.set(vectorFieldName, vectorNode);
                innerArray.add(vectorObject);
            }

            outerObj.set(innerFieldName, innerArray);
            outerArray.add(outerObj);
        }

        parentNode.set(outerFieldName, outerArray);

        contextLogger.debug(
                "Completed nested vector transformation: {} -> {}, groups={}",
                fieldPath, outerFieldName, groupCount
        );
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

    protected Completable initialize(AtomicBoolean createNewClient) {
        return Completable.fromAction(() -> {
                    restHighLevelClient = factory.getElasticsearchClient(createNewClient.get());
                }
        );
    }

    /**
     * Validates access for index type and initializes OpenSearch client.
     */
    protected Completable validateAccessAndInitialize(ESIndexTypeEnum indexType,
                                                      Set<String> whitelistedApplications,
                                                      AtomicBoolean createNewClient) {

        return validateIndexAccessForApp(indexType, application, whitelistedApplications)
                .andThen(initialize(createNewClient));
    }

    /**
     * Validates whether the given application is allowed to use VECTOR index type.
     *
     * This method is a no-op for non-VECTOR index types.
     *
     * @param indexType the Elasticsearch index type
     * @param application the calling application name
     * @param whitelistedApplications applications allowed to use VECTOR index
     * @return Completable that errors if access is denied, otherwise completes
     */
    public static Completable validateIndexAccessForApp(ESIndexTypeEnum indexType,
                                                        String application,
                                                        Set<String> whitelistedApplications) {

        if (indexType == ESIndexTypeEnum.VECTOR
                && (whitelistedApplications == null
                || !whitelistedApplications.contains(application))) {

            return Completable.error(
                    new AccessDeniedException(
                            "Your application is not authorized to access VECTOR index type"
                    )
            );
        }

        return Completable.complete();
    }

    protected Single<BulkResponse> sendBulkRequests(BulkRequest bulkRequest,
                                                    List<OpensearchPayload> opensearchPayloads,
                                                    DocWriteRequest.OpType opType) {
        if (FeatureToggleClient.check(TL_4717_OPENSEARCH_BATCH_PROCESSING, false, dnpContextRx)) {

            var bulkItemResponses = new BulkItemResponse[opensearchPayloads.size()];
            if (opType == DocWriteRequest.OpType.DELETE) {
                IntStream.range(0, opensearchPayloads.size())
                        .forEach(idx -> {
                            var docWriteResponse = new DeleteResponse(new ShardId("noOpsIndex", "noOpsUUID", 0),
                                    opensearchPayloads.get(idx).getDocId(), 0, 0, 0, true);
                            bulkItemResponses[idx] = new BulkItemResponse(idx, opType, docWriteResponse);
                        });
            } else {
                IntStream.range(0, opensearchPayloads.size())
                        .forEach(idx -> {
                            boolean isCreatedOp = (opType == DocWriteRequest.OpType.CREATE
                                    || opType == DocWriteRequest.OpType.INDEX);
                            var docWriteResponse = new IndexResponse(new ShardId("noOpsIndex", "noOpsUUID", 0),
                                    opensearchPayloads.get(idx).getDocId(), 0, 0, 0, isCreatedOp);
                            bulkItemResponses[idx] = new BulkItemResponse(idx, opType, docWriteResponse);
                        });
            }

            return Observable.fromIterable(opensearchPayloads)
                    .concatMapCompletable(doc -> {
                        OpensearchManagerOpensearchBulkRequestV2 opensearchBulkRequest =
                                new OpensearchManagerOpensearchBulkRequestV2();
                        opensearchBulkRequest.setId(Guid.type1());

                        var data = new Data();
                        data.setOpensearchPayload(Collections.singletonList(doc));
                        opensearchBulkRequest.setData(data);

                        return dnpContextRx.transport().messages()
                                .publishFact("opensearch-manager:opensearchBulkRequest:v1",
                                        opensearchBulkRequest,
                                        new MessageOptions().withPartitionGroupConfiguration(
                                                new PartitionGroupConfiguration().withPartitionKey(doc.getDocId())));
                    })
                    .andThen(Single.just(new BulkResponse(bulkItemResponses, 0)));
        } else {
            return Single.fromCallable(() -> restHighLevelClient.bulk(bulkRequest, RequestOptions.DEFAULT))
                    .observeOn(Schedulers.io());
        }
    }

    /**
     * Populate the value for currentState based on the value of currentBaseState
     * and/or currentSubState
     *
     * @param elasticsearchValidationResult Elasticsearch validation result
     * @param docMap payload
     */
    protected void populateCurrentState(ElasticsearchValidationResult elasticsearchValidationResult,
                                        Map<String, Object> docMap) {
        if (elasticsearchValidationResult.currentStateExists()) {
            String currentState = null;
            if (docMap.get(CURRENT_BASE_STATE) != null
                    && StringUtils.isNotEmpty(docMap.get(CURRENT_BASE_STATE).toString())) {
                currentState = docMap.get(CURRENT_BASE_STATE).toString();
            }

            if (docMap.get(CURRENT_SUB_STATE) != null
                    && StringUtils.isNotEmpty(docMap.get(CURRENT_SUB_STATE).toString())) {
                currentState = docMap.get(CURRENT_SUB_STATE).toString();
            }

            if (currentState != null) {
                ((Map<String, String>) docMap.get(docMap.get(SCHEMA_ID)))
                        .put(CURRENT_STATE, currentState);
            }
        }
    }

    /*
     * class that validation lists through the validation phase of indexInternal method.
     */
    private static class ValidationLists {
        Map<String, Map<String, Object>> idToContentMap;
        Map<String, String> idToIndexMap;
        Map<Boolean, List<ElasticsearchValidationResult>> schemaValidationResult;
        Map<Boolean, List<ElasticsearchValidationResult>> createAccessControlCheckResult;
        Map<Boolean, List<ElasticsearchValidationResult>> updateAccessControlCheckResult;
        Map<Boolean, List<ElasticsearchValidationResult>> contentValidationResult;


        ValidationLists(Map<String, Map<String, Object>> idToContentMap,
                        Map<String, String> idToIndexMap,
                        Map<Boolean, List<ElasticsearchValidationResult>> schemaValidationResult,
                        Map<Boolean, List<ElasticsearchValidationResult>> createAccessControlCheckResult,
                        Map<Boolean, List<ElasticsearchValidationResult>> updateAccessControlCheckResult) {
            this.idToContentMap = idToContentMap;
            this.idToIndexMap = idToIndexMap;
            this.schemaValidationResult = schemaValidationResult;
            this.createAccessControlCheckResult = createAccessControlCheckResult;
            this.updateAccessControlCheckResult = updateAccessControlCheckResult;
        }

        List<ElasticsearchValidationResult> getSchemaValidationFailures() {
            return schemaValidationResult.getOrDefault(Boolean.FALSE, Collections.emptyList());
        }

        List<ElasticsearchValidationResult> getCreateAccessControlCheckFailures() {
            return createAccessControlCheckResult.getOrDefault(Boolean.FALSE, Collections.emptyList());
        }

        List<ElasticsearchValidationResult> getUpdateAccessControlCheckFailures() {
            return updateAccessControlCheckResult.getOrDefault(Boolean.FALSE, Collections.emptyList());
        }

    }
}
