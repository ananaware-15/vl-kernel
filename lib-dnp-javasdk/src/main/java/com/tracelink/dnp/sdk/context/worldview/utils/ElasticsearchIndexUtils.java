package com.tracelink.dnp.sdk.context.worldview.utils;

import com.tracelink.dnp.adminutils.redis.exception.KeyNotFoundException;
import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.api.context.rx.DnpContextRx;
import com.tracelink.dnp.api.context.worldview.elasticsearch.ESIndexTypeEnum;
import com.tracelink.dnp.api.exceptions.InternalServerErrorException;
import com.tracelink.dnp.sdk.context.rx.DnpContextRxImpl;
import com.tracelink.dnp.sdk.context.worldview.BaseElasticsearchClient;
import com.tracelink.dnp.sdk.context.worldview.ElasticsearchActionType;
import com.tracelink.dnp.sdk.exceptions.ElasticsearchInitializationException;
import com.tracelink.dnp.sdk.logging.DnpLoggerFactory;
import com.tracelink.dnp.sdk.models.GenericTLObject;
import com.tracelink.dnp.sdk.redis.RedisClient;
import com.tracelink.dnp.utils.functional.Try;
import com.tracelink.dnp.utils.parser.Json;
import com.tracelink.dnp.utils.parser.JsonArray;
import com.tracelink.dnp.utils.parser.JsonObject;
import com.tracelink.redisclient.lock.LockRegistry;
import io.reactivex.Completable;
import io.reactivex.Single;
import org.apache.commons.lang3.tuple.Pair;
import org.opensearch.OpenSearchStatusException;
import org.opensearch.action.admin.cluster.health.ClusterHealthRequest;
import org.opensearch.action.admin.indices.alias.Alias;
import org.opensearch.action.admin.indices.alias.IndicesAliasesRequest;
import org.opensearch.action.admin.indices.alias.get.GetAliasesRequest;
import org.opensearch.action.admin.indices.delete.DeleteIndexRequest;
import org.opensearch.action.support.master.AcknowledgedResponse;
import org.opensearch.client.RequestOptions;
import org.opensearch.client.RestHighLevelClient;
import org.opensearch.client.indices.CreateIndexRequest;
import org.opensearch.client.indices.GetIndexRequest;
import org.opensearch.client.indices.GetIndexTemplatesResponse;
import org.opensearch.client.indices.CreateIndexResponse;
import org.opensearch.common.settings.Settings;
import software.amazon.awssdk.services.elasticsearch.ElasticsearchAsyncClient;
import software.amazon.awssdk.services.elasticsearch.model.DescribeElasticsearchDomainConfigRequest;
import software.amazon.awssdk.services.elasticsearch.model.ElasticsearchDomainConfig;

import java.io.IOException;
import java.net.URI;
import java.net.URISyntaxException;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.util.HashMap;
import java.util.Map;
import java.util.Optional;
import java.util.Properties;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeoutException;

import static com.tracelink.dnp.sdk.context.worldview.utils.ElasticsearchUtils.updateTemplate;

public class ElasticsearchIndexUtils {

    private static final Map<String, String> WRITE_ALIAS_VS_CUR_INDEX_CACHE = new ConcurrentHashMap<>();
    private static final Integer DEFAULT_NUMBER_OF_PRI_SHARDS = 1;
    private static final String DEFAULT_HOT_TO_WARM_TRANSITION_PERIOD = "30d";
    private static final String HOT_TO_WARM_TRANSITION_PERIOD_KEY =
            "policy.write_once.hot_to_warm.transitions.min_index_age";
    private static final String ISM_POLICY_AUTO_MANAGE = "plugins.index_state_management.auto_manage";
    protected static ContextLogger staticLogger = DnpLoggerFactory
            .builder().createLogger(ElasticsearchIndexUtils.class);

    /**
     * Create index and corresponding read and write alias for a given index type
     *
     * @param restHighLevelClient Elasticsearch restHighLevelClient
     * @param esIndexType         Elasticsearch index type
     * @param elasticsearchEndpoint ES endpoint
     * @param shouldPushISMPolicyAndUltrawarmEnabled A pair indicating whether ISM policy should be pushed and
     *                                               whether ultrawarm is available.
     */
    public static void createIndexAndAliases(RestHighLevelClient restHighLevelClient,
                                             ESIndexTypeEnum esIndexType,
                                             String elasticsearchEndpoint,
                                             Pair<Boolean, Boolean> shouldPushISMPolicyAndUltrawarmEnabled) {

        createIndexAndAliases(restHighLevelClient, esIndexType, false, elasticsearchEndpoint,
                shouldPushISMPolicyAndUltrawarmEnabled);
    }

    /**
     * Create index and corresponding read and write alias for a given index type
     *
     * @param restHighLevelClient Elasticsearch restHighLevelClient
     * @param esIndexType         Elasticsearch index type
     * @param isInitialIndex      Does this index use rollover
     * @param elasticsearchEndpoint ES endpoint
     * @param shouldPushISMPolicyAndUltrawarmEnabled A pair indicating whether ISM policy should be pushed and
     *                                               whether ultrawarm is available.
     */
    public static void createIndexAndAliases(RestHighLevelClient restHighLevelClient,
                                             ESIndexTypeEnum esIndexType,
                                             boolean isInitialIndex,
                                             String elasticsearchEndpoint,
                                             Pair<Boolean, Boolean> shouldPushISMPolicyAndUltrawarmEnabled) {
        String indexName;

        if (isInitialIndex) {
            if (esIndexType == ESIndexTypeEnum.WRITE_ONCE) {
                indexName = BaseElasticsearchClient.getIndexByType(esIndexType)
                        + "-{now/s{YYYY.MM.dd}}-000001";
            } else {
                indexName = BaseElasticsearchClient.getIndexByType(esIndexType) + "-000001";
            }
        } else {
            indexName = BaseElasticsearchClient.getIndexByType(esIndexType);
        }

        String componentType;
        if (!shouldPushISMPolicyAndUltrawarmEnabled.getRight()) {
            componentType = "policy_no_uw";
        } else {
            componentType = "policy";
        }

        // If date-based index doesn't exist then create it and also map that newly create time-based index
        // to write_once_write alias.
        String alias = BaseElasticsearchClient.getIndexByType(esIndexType) + "_write";
        String currentIndexName = getCurrentWriteIndexName(alias, elasticsearchEndpoint).orElse("");
        boolean isValidIndexNotExists;
        String finalIndexName;
        if (esIndexType == ESIndexTypeEnum.WRITE_ONCE) {
            isValidIndexNotExists = currentIndexName.trim().isBlank() || !currentIndexName.contains(".");
            finalIndexName = (isValidIndexNotExists && currentIndexName.startsWith("alt")) ? "alt_" + indexName
                    : indexName;
        } else {
            isValidIndexNotExists = currentIndexName.trim().isBlank();
            finalIndexName = indexName;
        }

        staticLogger.info("isValidIndexNotExists: {} for alias {} and finalIndexName : {}",
                isValidIndexNotExists, alias, finalIndexName);
        skipWhenExists(() -> {
            if (isValidIndexNotExists) {
                // Create a new index using date math index name
                String dateMathIndexName = "<" + finalIndexName + ">";
                CreateIndexRequest indexCreateRequest = new CreateIndexRequest(dateMathIndexName)
                        .alias(new Alias(alias));

                // Add settings only for vector indices
                if (finalIndexName.contains("vector")) {
                    Settings settings = Settings.builder()
                            .put("index.number_of_shards", 3)
                            .put("index.number_of_replicas", 1)
                            .put("index.knn", true)
                            .build();
                    indexCreateRequest.settings(settings);
                }

                CreateIndexResponse createIndexResponse = restHighLevelClient.indices()
                        .create(indexCreateRequest, RequestOptions.DEFAULT);
                // Reset the alias vs index mapping to the newly created index
                resetAliasVsIndexMapping(restHighLevelClient, alias, createIndexResponse.index());
            } else {
                if (shouldPushISMPolicyAndUltrawarmEnabled.getLeft()) {
                    // This will need to be refactored to use Strategy pattern based on the presence of policy file
                    // in the jar (instead of checking esIndexType), but for now this should be sufficient.
                    if (esIndexType == ESIndexTypeEnum.WRITE_ONCE) {
                        String deletePolicyUrl = elasticsearchEndpoint + "/_plugins/_ism/remove/" + alias;
                        var request = HttpRequest.newBuilder()
                                .uri(new URI(deletePolicyUrl))
                                .POST(HttpRequest.BodyPublishers.noBody())
                                .build();

                        var httpResponse = HttpClient.newBuilder()
                                .build()
                                .send(request, HttpResponse.BodyHandlers.ofString());

                        if (httpResponse.statusCode() / 100 == 2) {
                            staticLogger.debug("Successfully deleted the policy from index  {}",
                                    alias);
                            applyPolicyOnIndex(elasticsearchEndpoint, esIndexType, componentType);
                        } else {
                            throw new ElasticsearchInitializationException(String.format(
                                    "Cannot delete Policy from index type %s: Http Code %s: %s",
                                    alias,
                                    httpResponse.statusCode(),
                                    httpResponse.body()));
                        }
                    }
                }
            }
        }, indexName);

        skipWhenExists(() -> {
            String writeIndexAlias = BaseElasticsearchClient.getIndexAliasByTypeAndAction(esIndexType,
                    ElasticsearchActionType.WRITE);

            IndicesAliasesRequest indicesAliasesRequest = new IndicesAliasesRequest();

            GetAliasesRequest getWriteAliasesRequest = new GetAliasesRequest(writeIndexAlias);
            boolean writeIndexAliasExists = restHighLevelClient.indices().existsAlias(getWriteAliasesRequest,
                    RequestOptions.DEFAULT);

            if (!writeIndexAliasExists) {
                IndicesAliasesRequest.AliasActions addWriteAliasAction = new IndicesAliasesRequest
                        .AliasActions(IndicesAliasesRequest.AliasActions.Type.ADD)
                        .index(indexName)
                        .alias(writeIndexAlias);
                indicesAliasesRequest.addAliasAction(addWriteAliasAction);
            }
            if (!indicesAliasesRequest.getAliasActions().isEmpty()) {
                restHighLevelClient.indices().updateAliases(indicesAliasesRequest, RequestOptions.DEFAULT);
            }
        }, indexName);

        skipWhenExists(() -> {
            String readIndexAlias = BaseElasticsearchClient.getIndexAliasByTypeAndAction(esIndexType,
                    ElasticsearchActionType.READ);

            IndicesAliasesRequest indicesAliasesRequest = new IndicesAliasesRequest();

            GetAliasesRequest getReadAliasesRequest = new GetAliasesRequest(readIndexAlias);
            boolean readIndexAliasExists = restHighLevelClient.indices().existsAlias(getReadAliasesRequest,
                    RequestOptions.DEFAULT);

            if (!readIndexAliasExists) {
                IndicesAliasesRequest.AliasActions addReadAliasAction = new IndicesAliasesRequest
                        .AliasActions(IndicesAliasesRequest.AliasActions.Type.ADD)
                        .index(indexName)
                        .alias(readIndexAlias);
                indicesAliasesRequest.addAliasAction(addReadAliasAction);
            }

            if (!indicesAliasesRequest.getAliasActions().isEmpty()) {
                restHighLevelClient.indices().updateAliases(indicesAliasesRequest, RequestOptions.DEFAULT);
            }
        }, indexName);
    }

    /**
     * Resets the index vs write alias mapping and points to the latest write index for the specified alias.
     * <p>
     * This method removes the specified alias from all previous indices and adds the provided index to the alias.
     *
     * @param restHighLevelClient The RestHighLevelClient to interact with Elasticsearch.
     * @param alias               The alias for which the index mapping needs to be reset.
     * @param indexName           The name of the new index to be associated with the alias.
     * @throws IOException If there is an issue with the communication with Elasticsearch.
     */
    private static void resetAliasVsIndexMapping(RestHighLevelClient restHighLevelClient,
                                                 String alias, String indexName) throws IOException {
        IndicesAliasesRequest request = new IndicesAliasesRequest();

        // Create an action to remove the alias from previous indices
        IndicesAliasesRequest.AliasActions removeAction = new IndicesAliasesRequest
                .AliasActions(IndicesAliasesRequest.AliasActions.Type.REMOVE)
                .index("*")
                .alias(alias);

        request.addAliasAction(removeAction);

        // Create an action to add the new index to the alias
        IndicesAliasesRequest.AliasActions addAction = new IndicesAliasesRequest
                .AliasActions(IndicesAliasesRequest.AliasActions.Type.ADD)
                .index(indexName)
                .alias(alias);
        request.addAliasAction(addAction);

        // Execute the request to update aliases
        AcknowledgedResponse updateAliasesResponse = restHighLevelClient.indices()
                .updateAliases(request, RequestOptions.DEFAULT);

        if (updateAliasesResponse.isAcknowledged()) {
            staticLogger.debug("Reset the index vs write alias mapping is successful for index name:  {}",
                    indexName);
        } else {
            staticLogger.error("Failed to reset the index vs write alias mapping for index name:  {}", indexName);
            throw new ElasticsearchInitializationException("Failed to reset the index vs write alias mapping "
                    + "for index name: " + indexName);
        }
    }

    private static void skipWhenExists(Try.CheckedRunnable runnable, String indexName) {
        Try.run(runnable).getOrElseGet(ex -> {
            if (ex instanceof OpenSearchStatusException) {
                var detailedMessage = ((OpenSearchStatusException) ex).getDetailedMessage();
                if (detailedMessage.contains("resource_already_exists_exception")) {
                    // Just print to the log as a warning
                    staticLogger.warn(detailedMessage, ex);
                    return null;
                } else {
                    throw new ElasticsearchInitializationException("Cannot create Elasticsearch index and aliases: "
                            + indexName, ex);
                }
            } else {
                throw new ElasticsearchInitializationException("Cannot create Elasticsearch index and aliases: "
                        + indexName, ex);
            }
        });
    }

    private static void skipDueToVersionConflict(Try.CheckedRunnable runnable, String policyName) {
        Try.run(runnable).getOrElseGet(ex -> {
            if (ex instanceof ElasticsearchInitializationException) {
                var detailedMessage = ex.getCause().getMessage();
                if (detailedMessage.contains("version_conflict_engine_exception")) {
                    // Just print to the log as a warning
                    staticLogger.warn(detailedMessage, ex);
                    return null;
                } else {
                    throw new ElasticsearchInitializationException("Cannot create Elasticsearch policy: "
                            + policyName, ex);
                }
            } else {
                throw new ElasticsearchInitializationException("Cannot create Elasticsearch policy: "
                        + policyName, ex);
            }
        });
    }

    private static void deleteIndex(RestHighLevelClient restHighLevelClient,
                                    String indexName) {
        Try.run(() -> {
            GetIndexRequest indexGetRequest = new GetIndexRequest(indexName);
            boolean indexExists = restHighLevelClient.indices().exists(indexGetRequest, RequestOptions.DEFAULT);

            GetAliasesRequest indexAliasGetRequest = new GetAliasesRequest(indexName);
            boolean indexAliasExists = restHighLevelClient.indices().existsAlias(indexAliasGetRequest,
                    RequestOptions.DEFAULT);

            // if index exists but not an alias, we delete it
            if (indexExists && !indexAliasExists) {
                DeleteIndexRequest indexDeleteRequest = new DeleteIndexRequest(indexName);
                restHighLevelClient.indices().delete(indexDeleteRequest, RequestOptions.DEFAULT);
            }
        }).orElseThrow(ex -> new ElasticsearchInitializationException(
                "Cannot delete Elasticsearch index: " + indexName, ex));
    }

    /**
     * Create index and aliases for mutable and index template, initial index, policy and aliases for write_once
     * @param restHighLevelClient   Elasticsearch REST High Level Client
     * @param elasticsearchEndpoint Elasticsearch Http Endpoint
     * @param shouldPushISMPolicyAndUltrawarmEnabled A pair indicating whether ISM policy should be pushed and
     *                                               whether ultrawarm is available.
     * @param redisClient           Redis client
     */
    public static void createIndices(RestHighLevelClient restHighLevelClient,
                                     String elasticsearchEndpoint,
                                     Pair<Boolean, Boolean> shouldPushISMPolicyAndUltrawarmEnabled,
                                     RedisClient redisClient) {
        Try.run(() -> {
            createIndicesWithComponents(restHighLevelClient,
                    ESIndexTypeEnum.WRITE_ONCE,
                    elasticsearchEndpoint,
                    shouldPushISMPolicyAndUltrawarmEnabled,
                    redisClient);

            // create mutable index
            createIndexAndAliases(restHighLevelClient, ESIndexTypeEnum.MUTABLE, elasticsearchEndpoint,
                    shouldPushISMPolicyAndUltrawarmEnabled);

            // create vector index
            createIndexAndAliases(restHighLevelClient, ESIndexTypeEnum.VECTOR, elasticsearchEndpoint,
                    shouldPushISMPolicyAndUltrawarmEnabled);

        }).andFinally(() -> {
            final Properties props = System.getProperties();
            props.setProperty("jdk.internal.httpclient.disableHostnameVerification", Boolean.FALSE.toString());
        }).orElseThrow(ex -> new ElasticsearchInitializationException(
                "Cannot create Elasticsearch indices", ex));
    }

    private static void createIndicesWithComponents(
            RestHighLevelClient restHighLevelClient,
            ESIndexTypeEnum indexType,
            String elasticsearchEndpoint,
            Pair<Boolean, Boolean> shouldPushISMPolicyAndUltrawarmEnabled,
            RedisClient redisClient)
            throws IOException, InterruptedException, URISyntaxException {

        final Properties props = System.getProperties();
        props.setProperty("jdk.internal.httpclient.disableHostnameVerification", Boolean.TRUE.toString());

        String indexName = BaseElasticsearchClient.getIndexByType(indexType);

        // Create ISM Policy component
        if (shouldPushISMPolicyAndUltrawarmEnabled.getLeft()) {
            String componentType;
            String indexPolicy;
            String policyUrl;

            // Let's do clean up i.e. delete ultrawarm policy for non-ultrawarm cluster and
            // delete non-ultrawarm policy for ultrawarm cluster
            if (!shouldPushISMPolicyAndUltrawarmEnabled.getRight()) {
                //To delete the ultrawarm policy if exists
                componentType = "policy";
                indexPolicy = indexName + "_" + componentType;
                policyUrl = elasticsearchEndpoint + "/_plugins/_ism/policies/" + indexPolicy;
                deleteElasticsearchISMComponent(componentType, policyUrl);

                //Set parameter related to no ultrawarm policy to use it in further flow
                componentType = "policy_no_uw";

            } else {
                //To delete the no ultrawarm policy if exists
                componentType = "policy_no_uw";
                indexPolicy = indexName + "_" + componentType;
                policyUrl = elasticsearchEndpoint + "/_plugins/_ism/policies/" + indexPolicy;
                deleteElasticsearchISMComponent(componentType, policyUrl);

                //Set parameter related to regular ultrawarm policy to use it in further flow
                componentType = "policy";
            }
            indexPolicy = indexName + "_" + componentType; //updated based on uw
            policyUrl = elasticsearchEndpoint + "/_plugins/_ism/policies/" + indexPolicy;
            String policyUpdateUrl = policyUrl + "?if_seq_no=%s&if_primary_term=%s";

            HttpRequest policyGetRequest = HttpRequest.newBuilder()
                    .uri(new URI(policyUrl))
                    .GET()
                    .build();

            HttpResponse<String> policyGetResponse = HttpClient.newBuilder()
                    .build()
                    .send(policyGetRequest, HttpResponse.BodyHandlers.ofString());
            //making these effectively final for their use in lambda below
            String finalComponentType = componentType;
            String finalPolicyUrl = policyUrl;
            skipDueToVersionConflict(() -> {
                if (policyGetResponse.statusCode() == 404) {
                    createElasticsearchISMComponent(indexType, finalComponentType, finalPolicyUrl,
                            elasticsearchEndpoint, redisClient);
                } else {
                    // if existed, always update with the latest version coming from the binary
                    Json.decodeValue(policyGetResponse.body(), GenericTLObject.class)
                            .filter(policy -> ((HashMap<String, Object>) policy
                                    .get("policy")).get("ism_template") != null)
                            .forEach(policy -> {
                                var seqNo = policy.get("_seq_no");
                                var primaryTerm = policy.get("_primary_term");
                                createElasticsearchISMComponent(indexType, finalComponentType,
                                        String.format(policyUpdateUrl, seqNo, primaryTerm),
                                        elasticsearchEndpoint,
                                        redisClient);
                            });

                }
            }, indexPolicy);
        }

        // delete index if exists to be replaced by index template
        deleteIndex(restHighLevelClient, indexName);

        String indexTemplate = indexName + "_template";
        String templateUrl = elasticsearchEndpoint + "/_template/" + indexTemplate;

        // create index template with alias & initial index
        staticLogger.debug("createIndicesWithComponents Checking template existence using GET template API "
                        + "for indexType: {}, template: {}", indexType, indexTemplate);
        GetIndexTemplatesResponse getTemplatesResponse = ElasticsearchUtils
                .getIndexTemplatesFromServer(restHighLevelClient, indexTemplate, staticLogger);

        if (getTemplatesResponse == null || getTemplatesResponse.getIndexTemplates().isEmpty()) {
            staticLogger.debug("createIndicesWithComponents Template: {} not found for indexType: {}. "
                            + "Creating template using url: {}", indexTemplate, indexType, templateUrl);
            //Create Template:
            createElasticsearchISMComponent(indexType, "template", templateUrl,
                    elasticsearchEndpoint, redisClient);
        } else {
            staticLogger.debug("createIndicesWithComponents Template: {} found for indexType: {} with template "
                            + "count: {}", indexTemplate, indexType, getTemplatesResponse.getIndexTemplates().size());
            //Update Template:
            if (getTemplatesResponse.getIndexTemplates().size() == 1) {
                var existingTemplateSettings = getTemplatesResponse.getIndexTemplates().get(0).settings();

                boolean isPolicyIdPresentWithinDeprecatedConfig = existingTemplateSettings
                        .get("index.opendistro.index_state_management.policy_id") != null;

                boolean isShardsMissingInServer = existingTemplateSettings.get("index.number_of_shards") == null;
                Integer numberOfShardsInSDK = getNumberOfShardsInSDK(indexType).orElse(DEFAULT_NUMBER_OF_PRI_SHARDS);
                boolean isShardsMismatch = !isShardsMissingInServer
                        && numberOfShardsInSDK
                        != existingTemplateSettings.getAsInt("index.number_of_shards", 5);

                staticLogger.debug("isPolicyIdPresentWithinDeprecatedConfig: {}, "
                                + "isShardsMissing: {}, isShardsMismatch: {}",
                        isPolicyIdPresentWithinDeprecatedConfig, isShardsMissingInServer, isShardsMismatch);

                if (isShardsMissingInServer || isShardsMismatch) {
                    staticLogger.debug("createIndicesWithComponents Updating template: {} for indexType: {} because "
                                    + "isShardsMissingInServer: {}, isShardsMismatch: {}",
                            indexTemplate, indexType, isShardsMissingInServer, isShardsMismatch);
                    Settings updatedSettings = Settings.builder()
                            .put(existingTemplateSettings)
                            .put("index.number_of_shards", numberOfShardsInSDK)
                            .build();
                    updateTemplate(indexType, restHighLevelClient, null,
                            updatedSettings,
                            getTemplatesResponse,
                            staticLogger);
                } else {
                    staticLogger.debug("createIndicesWithComponents Skipping template update for template: {} and "
                                    + "indexType: {} because shard settings already match expected configuration.",
                            indexTemplate, indexType);
                }
            } else {
                staticLogger.debug("createIndicesWithComponents Skipping template update for template: {} and "
                                + "indexType: {} because template count returned was: {}",
                        indexTemplate, indexType, getTemplatesResponse.getIndexTemplates().size());
            }
        }
        createIndexAndAliases(restHighLevelClient, indexType, true, elasticsearchEndpoint,
                shouldPushISMPolicyAndUltrawarmEnabled);
    }

    private static Optional<Integer> getNumberOfShardsInSDK(ESIndexTypeEnum indexTypeEnum) {
        return getElasticsearchFile(indexTypeEnum, "template")
                .map(componentDefFromSDK -> {
                    JsonObject templateFromSDK = JsonObject.fromJson(componentDefFromSDK).get();
                    return templateFromSDK.containsKey("settings")
                            && templateFromSDK.getJsonObject("settings")
                            .containsKey("number_of_shards")
                            ? templateFromSDK.getJsonObject("settings")
                                    .getInteger("number_of_shards") : null;
                });
    }

    protected static void createElasticsearchISMComponent(ESIndexTypeEnum indexType,
                                                          String componentType,
                                                          String componentUrl,
                                                          String elasticsearchEndpoint,
                                                          RedisClient redisClient) {
        // To determine which index pattern should be applied and then create / update policy in OS.
        getElasticsearchFile(indexType, componentType)
                .map(componentDef -> {
                    String alias = BaseElasticsearchClient.getIndexByType(indexType) + "_write";
                    String updatedComponentDef;
                    // To update the policy with latest index pattern. It's only applicable for write_once alias.
                    if (alias.equalsIgnoreCase("write_once_write") && componentType.startsWith("policy")) {
                        if (!componentType.equals("policy_no_uw")) {
                            componentDef = updateTransitionPeriod(componentDef, alias, redisClient);
                        }
                        updatedComponentDef = updateIndexPattern(componentDef, alias, elasticsearchEndpoint);
                    } else {
                        updatedComponentDef = componentDef;
                    }
                    return Try.of(() -> HttpRequest.newBuilder()
                                    .header("Content-Type", "application/json")
                                    .uri(new URI(componentUrl))
                                    .PUT(HttpRequest.BodyPublishers.ofString(updatedComponentDef))
                                    .build())
                            .orElseThrow(ex -> new ElasticsearchInitializationException(
                                    "Cannot load Elasticsearch " + componentType, ex));
                })
                .map(request -> Try.of(() -> HttpClient.newBuilder()
                        .build()
                        .send(request, HttpResponse.BodyHandlers.ofString()))
                        .map(httpResponse -> {
                            if (httpResponse.statusCode() / 100 == 2) {
                                staticLogger.debug("Request successful for {} component with url {}",
                                        componentType, componentUrl);
                                return httpResponse;
                            } else {
                                throw new ElasticsearchInitializationException(String.format(
                                        "Cannot create Elasticsearch %s: Http Code %s: %s",
                                        componentType,
                                        httpResponse.statusCode(),
                                        httpResponse.body()));
                            }
                        })
                        .orElseThrow(ex -> new ElasticsearchInitializationException(
                                "Cannot create Elasticsearch " + componentType, ex)));
    }

    protected static String updateTransitionPeriod(String componentDef,
                                                   String alias,
                                                   RedisClient redisClient) {
        try {
            // Parse the ISM policy JSON string into a JsonObject
            JsonObject policyJson = JsonObject.fromJson(componentDef).get();
            String transitionPeriod = getTransitionPeriod(redisClient);
            var indexStates = policyJson.getJsonObject("policy")
                    .getJsonArray("states").stream().iterator();
            while (indexStates.hasNext()) {
                var state = (JsonObject) indexStates.next();
                if (state.getString("name").equals("hot")
                        && state.getJsonArray("transitions") != null) {
                    var transition = (state.getJsonArray("transitions")).getJsonObject(0);
                    if (transition.getString("state_name").equals("warm")) {
                        var conditions = transition.getJsonObject("conditions");
                        conditions.put("min_index_age", transitionPeriod);
                    }
                }
            }
            return policyJson.toString();
        } catch (Exception e) {
            staticLogger.error(String.format(
                    "Error while updating hot to warm transition period in ISM Policy for %s alias", alias), e);
            throw new ElasticsearchInitializationException(String.format(
                    "Error while updating hot to warm transition period in ISM Policy for %s alias", alias), e);
        }
    }

    private static String getTransitionPeriod(RedisClient redisClient) {
        return redisClient.rxGetHashFieldValue("OPENSEARCH", HOT_TO_WARM_TRANSITION_PERIOD_KEY)
                .onErrorResumeNext(errorOnGet -> {
                    if (errorOnGet instanceof KeyNotFoundException) {
                        return redisClient.rxSetHashWithKeyValue("OPENSEARCH",
                                        HOT_TO_WARM_TRANSITION_PERIOD_KEY,
                                        DEFAULT_HOT_TO_WARM_TRANSITION_PERIOD)
                                .onErrorReturn(errorOnSet -> {
                                    staticLogger.error(String.format(
                                            "Error while setting table %s key %s value %s from Redis", "OPENSEARCH",
                                            HOT_TO_WARM_TRANSITION_PERIOD_KEY, DEFAULT_HOT_TO_WARM_TRANSITION_PERIOD),
                                            errorOnSet);
                                    return DEFAULT_HOT_TO_WARM_TRANSITION_PERIOD;
                                })
                                .map(returnValue -> DEFAULT_HOT_TO_WARM_TRANSITION_PERIOD);
                    }
                    staticLogger.error(String.format(
                            "Error while getting table %s key %s from Redis", "OPENSEARCH",
                            HOT_TO_WARM_TRANSITION_PERIOD_KEY), errorOnGet);
                    return Single.just(DEFAULT_HOT_TO_WARM_TRANSITION_PERIOD);
                }).blockingGet();
    }

    /**
     * Updates an index pattern in an ISM policy based on the provided component definition, alias.
     *
     * @param componentDef          The component definition as a JSON string.
     * @param alias                 The alias for which the index pattern should be updated.
     * @param elasticsearchEndpoint The Elasticsearch endpoint URL.
     * @return A JSON string representing the updated ISM policy.
     */
    private static String updateIndexPattern(String componentDef, String alias, String elasticsearchEndpoint) {
        try {
            // Parse the ISM policy JSON string into a JsonObject
            JsonObject policyJson = JsonObject.fromJson(componentDef).get();
            JsonArray indexPatternsArray = new JsonArray();
            String indexPattern = getIndexPattern(alias, elasticsearchEndpoint);
            indexPatternsArray.add(indexPattern);
            policyJson.getJsonObject("policy")
                    .getJsonObject("ism_template")
                    .put("index_patterns", indexPatternsArray);
            return policyJson.toString();
        } catch (Exception e) {
            staticLogger.error(String.format(
                    "Error while updating the index pattern for ISM Policy for %s alias", alias), e);
            throw new ElasticsearchInitializationException(String.format(
                    "Error while updating the index pattern for ISM Policy for %s alias", alias), e);
        }
    }

    /**
     * Retrieves the index pattern for a given alias from Elasticsearch.
     *
     * @param alias                 The alias for which the index pattern should be retrieved.
     * @param elasticsearchEndpoint The Elasticsearch endpoint URL.
     * @return The retrieved index pattern as a string.
     */
    private static String getIndexPattern(String alias, String elasticsearchEndpoint) {
        String defaultIndexPattern = "write_once*";
        String altIndexPattern = "alt_write_once*";

        Optional<String> firstOptionalValue = getCurrentWriteIndexName(alias, elasticsearchEndpoint);
        String result = firstOptionalValue
                .map(value -> value.startsWith("alt_") ? altIndexPattern : defaultIndexPattern)
                .orElse(defaultIndexPattern);
        return result;
    }

    /**
     * Retrieves the current write index name, caching it to reduce calls to the AWS OpenSearch service.
     * Returns an Optional containing the currently pointed write index name.
     *
     * @param alias                 : The write alias
     * @param elasticsearchEndpoint : The endpoint of the Elasticsearch client.
     * @return Optional of String containing the current write index name, or an empty Optional
     *          if the index is not found.
     * @throws ElasticsearchInitializationException If there is an issue with fetching indices or processing
     *                                              the response.
     */
    private static Optional<String> getCurrentWriteIndexName(String alias, String elasticsearchEndpoint) {

        // Check if the write index name is already in the local cache for alias
        String cachedValue = WRITE_ALIAS_VS_CUR_INDEX_CACHE.get(alias);
        if (cachedValue != null) {
            return Optional.of(cachedValue);
        }

        HttpClient httpClient = HttpClient.newHttpClient();
        String aliasUrl = elasticsearchEndpoint + "/_alias/" + alias;
        HttpRequest request = HttpRequest.newBuilder()
                .uri(URI.create(aliasUrl))
                .GET()
                .build();
        try {
            HttpResponse<String> response = httpClient.send(request, HttpResponse.BodyHandlers.ofString());
            if (response.statusCode() == 200) {
                String responseBody = response.body();
                JsonObject aliasInfo = JsonObject.fromJson(responseBody).get();
                Optional<String> writeIndexName = aliasInfo.getMap().keySet().stream().findFirst();
                staticLogger.info("getCurrentWriteIndexName : Index pointed by {} alias is {} ", alias, writeIndexName);
                // Add alias vs currently pointed index name in local cache
                writeIndexName.ifPresent(name -> WRITE_ALIAS_VS_CUR_INDEX_CACHE.putIfAbsent(alias, name));
                return writeIndexName;
            } else {
                staticLogger.info("getCurrentWriteIndexName : Index Vs Alias mapping is not found for {} alias", alias);
                return Optional.empty();
            }
        } catch (Exception e) {
            throw new ElasticsearchInitializationException(String.format(
                    "Error while fetching the indices for alias %s", alias), e);
        }
    }

    /**
     * Adds policy to existing indexes
     *
     * @param elasticsearchEndpoint OpenSearch endpoint
     * @param indexType             indexType - write_once/mutable
     * @param componentType         policy suffix e.g policy_no_uw
     */
    protected static void applyPolicyOnIndex(String elasticsearchEndpoint,
                                             ESIndexTypeEnum indexType,
                                             String componentType) {

        String policyId = BaseElasticsearchClient.getIndexByType(indexType) + "_" + componentType;
        String writeAlias = BaseElasticsearchClient.getIndexByType(indexType) + "_write";
        String addPolicyUrl = elasticsearchEndpoint + "/_plugins/_ism/add/" + writeAlias;
        String addPolicyPayload = "{ \"policy_id\": \"" + policyId + "\"}";
        Try.of(() -> {
            var applyPolicyRequest = HttpRequest.newBuilder()
                    .header("Content-Type", "application/json")
                    .uri(new URI(addPolicyUrl))
                    .POST(HttpRequest.BodyPublishers.ofString(addPolicyPayload))
                    .build();

            var applyPolicyResponse = HttpClient.newBuilder()
                    .build()
                    .send(applyPolicyRequest, HttpResponse.BodyHandlers.ofString());

            if (applyPolicyResponse.statusCode() / 100 == 2) {
                staticLogger.debug("Added policy {} to write alias {} with url {}",
                        policyId, writeAlias, addPolicyUrl);
            } else {
                throw new ElasticsearchInitializationException(String.format(
                        "Cannot apply policy %s to index %s : Http Code %s: %s",
                        policyId,
                        writeAlias,
                        applyPolicyResponse.statusCode(),
                        applyPolicyResponse.body()));
            }

            // Set auto_manage to null to get the index to be managed by policy
            String autoManageUrl = elasticsearchEndpoint + "/" + writeAlias + "/_settings";
            String autoManagePayload = "{ \"" + ISM_POLICY_AUTO_MANAGE + "\": null }";
            var autoManageRequest = HttpRequest.newBuilder()
                    .header("Content-Type", "application/json")
                    .uri(new URI(autoManageUrl))
                    .PUT(HttpRequest.BodyPublishers.ofString(autoManagePayload))
                    .build();

            var autoManageResponse = HttpClient.newBuilder()
                    .build()
                    .send(autoManageRequest, HttpResponse.BodyHandlers.ofString());

            if (autoManageResponse.statusCode() / 100 == 2) {
                staticLogger.debug("Set auto_manage for write alias {} with url {}", writeAlias, autoManageUrl);
                return Pair.of(applyPolicyResponse, autoManageResponse);
            } else {
                throw new ElasticsearchInitializationException(String.format(
                        "Cannot set auto_manage for %s : Http Code %s: %s",
                        writeAlias,
                        autoManageResponse.statusCode(),
                        autoManageResponse.body()));
            }
        }).get();
    }

    private static void deleteElasticsearchISMComponent(String componentType, String componentUrl) {
        Try.run(() -> {
            var request = HttpRequest.newBuilder()
                    .uri(new URI(componentUrl))
                    .DELETE()
                    .build();

            var httpResponse = HttpClient.newBuilder()
                    .build()
                    .send(request, HttpResponse.BodyHandlers.ofString());

            if (httpResponse.statusCode() / 100 == 2) {
                staticLogger.debug("Delete request successful for {} component with url {}",
                        componentType, componentUrl);
            } else if (httpResponse.statusCode() == 404) {
                staticLogger.debug("{} component with url {} not found with http status code {}. "
                                + "Continuing...",
                        componentType, componentUrl, httpResponse.statusCode());
            } else {
                throw new ElasticsearchInitializationException(String.format(
                        "Cannot delete Elasticsearch %s: Http Code %s: %s",
                        componentType,
                        httpResponse.statusCode(),
                        httpResponse.body()));
            }
        }).orElseThrow(ex -> new ElasticsearchInitializationException(
                "Cannot delete Elasticsearch " + componentType, ex));
    }

    protected static Optional<String> getElasticsearchFile(ESIndexTypeEnum esIndexTypeEnum, String fileType) {
        String filePath = fileType.contains("policy")
                ? "/elasticsearch/policies" : String.format("/elasticsearch/%ss", fileType);
        String policyFile = BaseElasticsearchClient
                .getIndexByType(esIndexTypeEnum) + "_" + fileType + ".json";
        return ElasticsearchUtils.loadFilesInDirectory(filePath, staticLogger)
                .map(pairList -> pairList
                        .stream()
                        .filter(policy -> policy.getLeft().equals(policyFile))
                        .findFirst()
                        .map(Pair::getRight)
                ).orElseThrow(ex -> new ElasticsearchInitializationException(
                        "Cannot load Elasticsearch " + fileType + " file", ex));
    }

    /**
     * Pushes the OpenSearch policy, ensuring proper locking
     * If the policy has already been pushed by another instance, it avoids redundant processing.
     *
     * @param dnpContextRx        The DnpContextRx instance for distributed locking and synchronization.
     * @param restHighLevelClient The OpenSearch client used to make the request.
     * @param redisClient         The Redis client used to check for pre-existing success entries.
     * @param elasticsearchEndpoint Elasticsearch Http Endpoint
     * @param contextLogger       The logger used to log execution details.
     */
    public static void pushESPolicyWithLock(
            DnpContextRx dnpContextRx,
            RestHighLevelClient restHighLevelClient,
            RedisClient redisClient,
            String elasticsearchEndpoint,
            ContextLogger contextLogger) {
        final String uuid = UUID.randomUUID().toString();
        pushESPolicyWithLock(dnpContextRx, restHighLevelClient,
                redisClient, elasticsearchEndpoint, uuid, contextLogger);
    }

    protected static void pushESPolicyWithLock(
            DnpContextRx dnpContextRx,
            RestHighLevelClient restHighLevelClient,
            RedisClient redisClient,
            String elasticsearchEndpoint,
            String uuid,
            ContextLogger contextLogger) {
        contextLogger.debug("TL-61167 push policy at startup");

        final String lockName = "push-es-policy-lock";
        contextLogger.debug("Attempting to push policy for UUID: {}", uuid);

        // Create a global lock-client
        final var esPolicyPushLockClient = LockRegistry.getProvider().getClient(lockName);

        String lockStatus = "push-aws-os-policy-status";
        contextLogger.debug("Generated lock status: {} for UUID: {}", lockStatus, uuid);

        ElasticsearchUtils.checkRedisForSuccessEntry(redisClient, lockStatus, contextLogger)
                .flatMapCompletable(redisResult -> {
                    if ("success".equals(redisResult)) {
                        contextLogger.debug("Policy already pushed by another pod, skipping further steps "
                                + "for lock:{} & UUID: {}", lockName, uuid);
                        return Completable.complete();
                    }
                    return ElasticsearchUtils.acquireLock(esPolicyPushLockClient, lockName, contextLogger, uuid,
                                    300000)
                            .flatMapCompletable(lockAcquired -> {
                                if (lockAcquired == null) {
                                    throw new InternalServerErrorException("lockAcquired is null for lock:"
                                            + lockName + " & UUID:{}" + uuid);
                                }
                                String domainName = getDomainName(restHighLevelClient);
                                boolean isUltrawarmAvailable = isUltrawarmAvailable(domainName);
                                Pair<Boolean, Boolean> shouldPushISMPolicyAndUltrawarmEnabled =
                                        Pair.of(true, isUltrawarmAvailable);
                                return Completable.fromAction(() ->
                                                createIndices(restHighLevelClient,
                                                        elasticsearchEndpoint,
                                                        shouldPushISMPolicyAndUltrawarmEnabled,
                                                        ((DnpContextRxImpl) dnpContextRx).getRedisClient()))
                                        .andThen(redisClient.setKeyWithExpiry(lockStatus,
                                                900,
                                                "success",
                                                contextLogger))
                                        .doOnSuccess(result -> contextLogger.debug(
                                                        "Stored success with lockName: {} UUID {}:", lockName, uuid))
                                        .doOnError(error ->
                                                        contextLogger.error(
                                                                "Failed to store success for "
                                                                        + "lockName: {} UUID {}, Error: {}",
                                                                lockName, uuid, error.getMessage()))
                                        .ignoreElement()
                                        .doFinally(() -> ElasticsearchUtils.releaseLock(lockAcquired, lockName,
                                                contextLogger, uuid)
                                        );

                            });
                }).onErrorResumeNext(e -> Completable.fromAction(() -> handleException(e,
                        dnpContextRx, restHighLevelClient,
                        redisClient, contextLogger, elasticsearchEndpoint, uuid,
                        lockName)))
                .blockingAwait();
    }

    protected static void handleException(
            Throwable exception,
            DnpContextRx dnpContextRx,
            RestHighLevelClient restHighLevelClient,
            RedisClient redisClient,
            ContextLogger contextLogger,
            String elasticsearchEndpoint,
            String uuid,
            String actualLockName) throws InterruptedException, InternalServerErrorException {
        if (exception instanceof TimeoutException) {
            Thread.sleep(5000);
            contextLogger.debug("Retry on TimeoutException while acquiring lock: {}, UUID: {}, Message: {}",
                    actualLockName, uuid, exception.getMessage());
            pushESPolicyWithLock(dnpContextRx, restHighLevelClient, redisClient, elasticsearchEndpoint,
                    uuid, contextLogger);
        } else {
            contextLogger.error("Error in pushing ES policy for UUID: {}, Message: {}", uuid,
                    exception.getMessage());
            throw new InternalServerErrorException("Error while pushing ES policy", exception);
        }
    }

    /**
     * method to get if Ultrawarm is available
     *
     * @param domainName of the es cluster
     * @return clusterGetSettingsResponse
     * @throws ExecutionException   if anything goes wrong
     * @throws InterruptedException if anything goes wrong
     */
    private static boolean isUltrawarmAvailable(String domainName) throws ExecutionException, InterruptedException {
        var client = ElasticsearchAsyncClient.builder().build();
        boolean warmEnabled;
        DescribeElasticsearchDomainConfigRequest request = DescribeElasticsearchDomainConfigRequest.builder()
                .domainName(domainName).build();
        var response =
                client.describeElasticsearchDomainConfig(request);
        ElasticsearchDomainConfig domainConfig = response.get().domainConfig();
        warmEnabled = domainConfig.elasticsearchClusterConfig().options().warmEnabled();
        staticLogger.debug("Ultrawarm storage Available:" + warmEnabled);
        return warmEnabled;
    }

    /**
     * method to get domain name from health api
     * @param restHighLevelClient RestHighLevelClient
     * @return String domain name
     * @throws IOException if anything goes wrong
     *
     */
    public static String getDomainName(org.opensearch.client.RestHighLevelClient restHighLevelClient)
            throws IOException {
        var response = restHighLevelClient.cluster()
                .health(new ClusterHealthRequest(), RequestOptions.DEFAULT);
        var clusterName = response.getClusterName();
        var domainName = clusterName.contains(":") ? clusterName.split(":")[1] : clusterName;
        staticLogger.debug("Elasticsearch domain name for cluster name:{} is :{}", clusterName, domainName);
        return domainName;
    }
}
