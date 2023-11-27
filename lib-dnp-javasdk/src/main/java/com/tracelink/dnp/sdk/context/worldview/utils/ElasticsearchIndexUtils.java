package com.tracelink.dnp.sdk.context.worldview.utils;

import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.api.context.worldview.elasticsearch.ESIndexTypeEnum;
import com.tracelink.dnp.api.exceptions.BadRequestException;
import com.tracelink.dnp.sdk.context.worldview.BaseElasticsearchClient;
import com.tracelink.dnp.sdk.context.worldview.ElasticsearchActionType;
import com.tracelink.dnp.sdk.context.worldview.rx.ElasticsearchClientRxImpl;
import com.tracelink.dnp.sdk.exceptions.ElasticsearchInitializationException;
import com.tracelink.dnp.sdk.logging.DnpLoggerFactory;
import com.tracelink.dnp.sdk.models.GenericTLObject;
import com.tracelink.dnp.utils.functional.Try;
import com.tracelink.dnp.utils.parser.Json;
import com.tracelink.dnp.utils.parser.JsonArray;
import com.tracelink.dnp.utils.parser.JsonObject;
import io.reactivex.Single;
import org.apache.commons.lang3.tuple.Pair;
import org.elasticsearch.ElasticsearchStatusException;
import org.elasticsearch.action.admin.indices.alias.IndicesAliasesRequest;
import org.elasticsearch.action.admin.indices.alias.get.GetAliasesRequest;
import org.elasticsearch.action.admin.indices.delete.DeleteIndexRequest;
import org.elasticsearch.client.RequestOptions;
import org.elasticsearch.client.RestHighLevelClient;
import org.elasticsearch.client.indices.CreateIndexRequest;
import org.elasticsearch.client.indices.GetIndexRequest;
import org.elasticsearch.client.indices.GetIndexTemplatesRequest;
import org.elasticsearch.client.indices.GetIndexTemplatesResponse;
import org.elasticsearch.client.indices.IndexTemplatesExistRequest;

import java.io.IOException;
import java.net.URI;
import java.net.URISyntaxException;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.time.Instant;
import java.time.ZoneId;
import java.time.ZonedDateTime;
import java.util.HashMap;
import java.util.Optional;
import java.util.Properties;

public class ElasticsearchIndexUtils {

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
        String indexAltName;

        if (isInitialIndex) {
            indexName = BaseElasticsearchClient.getIndexByType(esIndexType) + "-000001";
        } else {
            indexName = BaseElasticsearchClient.getIndexByType(esIndexType);
        }
        indexAltName = "alt_" + indexName;

        String writeIndexAlias = BaseElasticsearchClient.getIndexAliasByTypeAndAction(esIndexType,
                ElasticsearchActionType.WRITE);
        String readIndexAlias = BaseElasticsearchClient.getIndexAliasByTypeAndAction(esIndexType,
                ElasticsearchActionType.READ);
        String componentType;
        if (!shouldPushISMPolicyAndUltrawarmEnabled.getRight()) {
            componentType = "policy_id_no_uw";
        } else {
            componentType = "policy_id";
        }
        skipWhenExists(() -> {
            GetIndexRequest indexGetRequest = new GetIndexRequest(indexName);
            boolean indexExists = restHighLevelClient.indices().exists(indexGetRequest, RequestOptions.DEFAULT);

            if (!indexExists) {
                CreateIndexRequest indexCreateRequest = new CreateIndexRequest(indexName);
                restHighLevelClient.indices().create(indexCreateRequest, RequestOptions.DEFAULT);
            } else {
                if (shouldPushISMPolicyAndUltrawarmEnabled.getLeft()) {
                    String alias = BaseElasticsearchClient.getIndexByType(esIndexType) + "_write";
                    String deletePolicyUrl = elasticsearchEndpoint + "/_opendistro/_ism/remove/" + alias;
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
                        String addPolicyUrl = elasticsearchEndpoint + "/_opendistro/_ism/add/" + alias;
                        applyPolicyOnIndex(esIndexType, componentType, addPolicyUrl);
                    } else {
                        throw new ElasticsearchInitializationException(String.format(
                                "Cannot delete Policy from index type %s: Http Code %s: %s",
                                alias,
                                httpResponse.statusCode(),
                                httpResponse.body()));
                    }
                }
            }
        }, indexName);

        skipWhenExists(() -> {
            GetIndexRequest indexAltGetRequest = new GetIndexRequest(indexAltName);
            boolean indexAltExists = restHighLevelClient.indices().exists(indexAltGetRequest, RequestOptions.DEFAULT);

            if (!indexAltExists) {
                CreateIndexRequest indexAltCreateRequest = new CreateIndexRequest(indexAltName);
                restHighLevelClient.indices().create(indexAltCreateRequest, RequestOptions.DEFAULT);
            } else {
                if (shouldPushISMPolicyAndUltrawarmEnabled.getLeft()) {
                    String alias = BaseElasticsearchClient.getIndexByType(esIndexType) + "_write";
                    String deletePolicyUrl = elasticsearchEndpoint + "/_opendistro/_ism/remove/" + alias;
                    var request = HttpRequest.newBuilder()
                            .uri(new URI(deletePolicyUrl))
                            .POST(HttpRequest.BodyPublishers.noBody())
                            .build();

                    var httpResponse = HttpClient.newBuilder()
                            .build()
                            .send(request, HttpResponse.BodyHandlers.ofString());

                    if (httpResponse.statusCode() / 100 == 2) {
                        staticLogger.debug("Successfully deleted the policy from index {}",
                                alias);
                        String addPolicyUrl = elasticsearchEndpoint + "/_opendistro/_ism/add/" + alias;
                        applyPolicyOnIndex(esIndexType, componentType, addPolicyUrl);
                    } else {
                        throw new ElasticsearchInitializationException(String.format(
                                "Cannot delete Policy from index type %s: Http Code %s: %s",
                                alias,
                                httpResponse.statusCode(),
                                httpResponse.body()));
                    }
                }
            }
        }, indexName);

        skipWhenExists(() -> {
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

    private static void skipWhenExists(Try.CheckedRunnable runnable, String indexName) {
        Try.run(runnable).getOrElseGet(ex -> {
            if (ex instanceof ElasticsearchStatusException) {
                var detailedMessage = ((ElasticsearchStatusException) ex).getDetailedMessage();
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
     */
    public static void createIndices(RestHighLevelClient restHighLevelClient,
                                     String elasticsearchEndpoint,
                                     Pair<Boolean, Boolean> shouldPushISMPolicyAndUltrawarmEnabled) {
        Try.run(() -> {
            createIndicesWithComponents(restHighLevelClient,
                    ESIndexTypeEnum.WRITE_ONCE,
                    elasticsearchEndpoint,
                    shouldPushISMPolicyAndUltrawarmEnabled);

            createIndicesWithComponents(restHighLevelClient,
                    ESIndexTypeEnum.MAT,
                    elasticsearchEndpoint,
                    shouldPushISMPolicyAndUltrawarmEnabled);

            // create mutable index
            createIndexAndAliases(restHighLevelClient, ESIndexTypeEnum.MUTABLE, elasticsearchEndpoint,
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
            Pair<Boolean, Boolean> shouldPushISMPolicyAndUltrawarmEnabled)
            throws IOException, InterruptedException, URISyntaxException {

        final Properties props = System.getProperties();
        props.setProperty("jdk.internal.httpclient.disableHostnameVerification", Boolean.TRUE.toString());

        String indexName = BaseElasticsearchClient.getIndexByType(indexType);

        // Create ISM Policy component
        if (shouldPushISMPolicyAndUltrawarmEnabled.getLeft()) {
            String componentType;
            String indexPolicy;
            String policyUrl;
            if (!shouldPushISMPolicyAndUltrawarmEnabled.getRight()) {
                //To delete the ultrawarm policy if exists
                componentType = "policy";
                indexPolicy = indexName + "_" + componentType;
                policyUrl = elasticsearchEndpoint + "/_opendistro/_ism/policies/" + indexPolicy;
                deleteElasticsearchISMComponent(componentType, policyUrl);

                //Set parameter related to no ultrawarm policy to use it in further flow
                componentType = "policy_no_uw";

            } else {
                //To delete the no ultrawarm policy if exists
                componentType = "policy_no_uw";
                indexPolicy = indexName + "_" + componentType;
                policyUrl = elasticsearchEndpoint + "/_opendistro/_ism/policies/" + indexPolicy;
                deleteElasticsearchISMComponent(componentType, policyUrl);

                //Set parameter related to regular ultrawarm policy to use it in further flow
                componentType = "policy";
            }
            indexPolicy = indexName + "_" + componentType; //updated based on uw
            policyUrl = elasticsearchEndpoint + "/_opendistro/_ism/policies/" + indexPolicy;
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
                            elasticsearchEndpoint);
                } else {
                    // if existed, always update with the latest version coming from the binary
                    Json.decodeValue(policyGetResponse.body(), GenericTLObject.class)
                            .filter(policy -> ((HashMap<String, Object>) policy
                                    .get("policy")).get("ism_template") != null)
                            .forEach(policy -> {
                                var seqNo = policy.get("_seq_no");
                                var primaryTerm = policy.get("_primary_term");
                                createElasticsearchISMComponent(indexType, finalComponentType,
                                        String.format(policyUpdateUrl, seqNo, primaryTerm), elasticsearchEndpoint);
                            });

                }
            }, indexPolicy);
        }

        // delete index if exists to be replaced by index template
        deleteIndex(restHighLevelClient, indexName);

        String indexTemplate = indexName + "_template";
        String templateUrl = elasticsearchEndpoint + "/_template/" + indexTemplate;

        // create index template with alias & initial index
        IndexTemplatesExistRequest indexTemplatesExistRequest =
                new IndexTemplatesExistRequest(indexTemplate);
        boolean indexTemplateExists = restHighLevelClient.indices().existsTemplate(indexTemplatesExistRequest,
                RequestOptions.DEFAULT);

        if (!indexTemplateExists) {
            createElasticsearchISMComponent(indexType, "template", templateUrl, elasticsearchEndpoint);
        } else {
            // This section is a temporary code to handle the deprecation of
            // index.opendistro.index_state_management.policy_id

            GetIndexTemplatesRequest request = new GetIndexTemplatesRequest(indexTemplate);
            GetIndexTemplatesResponse getTemplatesResponse = restHighLevelClient
                    .indices()
                    .getIndexTemplate(request, RequestOptions.DEFAULT);

            if (getTemplatesResponse.getIndexTemplates().size() == 1) {
                if (getTemplatesResponse.getIndexTemplates().get(0).settings()
                        .get("index.opendistro.index_state_management.policy_id") != null) {
                    createElasticsearchISMComponent(indexType, "template", templateUrl, elasticsearchEndpoint);
                }
            }
        }
        createIndexAndAliases(restHighLevelClient, indexType, true, elasticsearchEndpoint,
                shouldPushISMPolicyAndUltrawarmEnabled);
    }

    protected static void createElasticsearchISMComponent(ESIndexTypeEnum indexType,
                                                          String componentType,
                                                          String componentUrl,
                                                          String elasticsearchEndpoint) {
        // To determine which index pattern should be applied and then create / update policy in OS.
        getElasticsearchFile(indexType, componentType)
                .map(componentDef -> {
                    String alias = BaseElasticsearchClient.getIndexByType(indexType) + "_write";
                    String updatedcomponentDef;
                    // To update the policy with latest index pattern. It's only applicable for write_once alias.
                    if (alias.equalsIgnoreCase("write_once_write") && componentType.startsWith("policy")) {
                        updatedcomponentDef = updateIndexPattern(componentDef, alias, elasticsearchEndpoint);
                    } else {
                        updatedcomponentDef = componentDef;
                    }
                    return Try.of(() -> HttpRequest.newBuilder()
                                    .header("Content-Type", "application/json")
                                    .uri(new URI(componentUrl))
                                    .PUT(HttpRequest.BodyPublishers.ofString(updatedcomponentDef))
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
                Optional<String> firstOptionalValue = aliasInfo.getMap().keySet().stream().findFirst();
                String result = firstOptionalValue
                        .map(value -> value.startsWith("alt_") ? altIndexPattern : defaultIndexPattern)
                        .orElse(defaultIndexPattern);
                return result;
            } else {
                throw new ElasticsearchInitializationException(String.format(
                        "Cannot fetch indices for alias %s: Http Code %s: %s",
                        alias,
                        response.statusCode(),
                        response.body()));
            }
        } catch (Exception e) {
            throw new ElasticsearchInitializationException(String.format(
                    "Error while fetching the indices for alias %s", alias), e);
        }
    }

    /**
     * Adds policy to existing indexes
     * @param indexType indexType - write_once/mat/mutable
     * @param componentType file name which contains polic_id
     * @param componentUrl url to add policy to index
     */
    protected static void applyPolicyOnIndex(ESIndexTypeEnum indexType,
                                                          String componentType,
                                                          String componentUrl) {
        getElasticsearchFile(indexType, componentType)
                .map(componentDef ->
                        Try.of(() -> HttpRequest.newBuilder()
                                        .header("Content-Type", "application/json")
                                        .uri(new URI(componentUrl))
                                        .POST(HttpRequest.BodyPublishers.ofString(componentDef))
                                        .build())
                                .orElseThrow(ex -> new ElasticsearchInitializationException(
                                        "Cannot find policy Id " + componentType, ex)))
                .map(request -> Try.of(() -> HttpClient.newBuilder()
                                .build()
                                .send(request, HttpResponse.BodyHandlers.ofString()))
                        .map(httpResponse -> {
                            if (httpResponse.statusCode() / 100 == 2) {
                                staticLogger.debug("Added policy with url {}",
                                        componentUrl);
                                return httpResponse;
                            } else {
                                throw new ElasticsearchInitializationException(String.format(
                                        "Cannot add policy to index: Http Code %s: %s",
                                        componentType,
                                        httpResponse.statusCode(),
                                        httpResponse.body()));
                            }
                        })
                        .orElseThrow(ex -> new ElasticsearchInitializationException(
                                "Cannot update policy for " + componentType, ex)));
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

    private static Optional<String> getElasticsearchFile(ESIndexTypeEnum esIndexTypeEnum, String fileType) {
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
     * This method validates if the timestamp value is of Long type
     * @param timestamp  timestamp
     * @param fieldName fieldName
     * @return Long value
     */
    public static Long isTimestampLongValue(Object timestamp, String fieldName) {
        try {
            return Long.parseLong(String.valueOf(timestamp));
        } catch (Exception e) {
            throw new RuntimeException("Search failed: " + fieldName
                    + "must be passed with valid 'UTC timestamp' format of Long type");
        }
    }

    /**
     * Converts the timestamp to ZonedDateTime and validated it against format dd/MM/yyyy HH:mm:ss.SSS
     *
     * @param timestamp timestamp
     * @param fieldName date field name to display in case of error
     * @return ZonedDateTime zonedDateTime
     */
    public static Single<ZonedDateTime> convertAndValidateUTCTimestamp(Long timestamp, String fieldName) {
        return Single.fromCallable(() -> {
            Instant instant = Instant.ofEpochMilli(timestamp);
            return ZonedDateTime.ofInstant(instant, ZoneId.of("UTC"));
        }).onErrorResumeNext(error ->
                Single.error(new BadRequestException(fieldName + " must be "
                        + "passed with valid 'UTC timestamp' format in Long Type")));
    }
}
