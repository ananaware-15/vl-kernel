package com.tracelink.dnp.sdk.context.worldview.utils;

import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.api.context.worldview.elasticsearch.ESIndexTypeEnum;
import com.tracelink.dnp.sdk.context.worldview.BaseElasticsearchClient;
import com.tracelink.dnp.sdk.context.worldview.ElasticsearchActionType;
import com.tracelink.dnp.sdk.exceptions.ElasticsearchInitializationException;
import com.tracelink.dnp.sdk.logging.DnpLoggerFactory;
import com.tracelink.dnp.sdk.models.GenericTLObject;
import com.tracelink.dnp.utils.functional.Try;
import com.tracelink.dnp.utils.parser.Json;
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

import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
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
     */
    public static void createIndexAndAliases(org.elasticsearch.client.RestHighLevelClient restHighLevelClient,
                                              ESIndexTypeEnum esIndexType) {

        createIndexAndAliases(restHighLevelClient, esIndexType, false);
    }

    /**
     * Create index and corresponding read and write alias for a given index type
     *
     * @param restHighLevelClient Elasticsearch restHighLevelClient
     * @param esIndexType         Elasticsearch index type
     * @param isInitialIndex      Does this index use rollover
     */
    public static void createIndexAndAliases(org.elasticsearch.client.RestHighLevelClient restHighLevelClient,
                                              ESIndexTypeEnum esIndexType,
                                              boolean isInitialIndex) {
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

        skipWhenExists(() -> {
            GetIndexRequest indexGetRequest = new GetIndexRequest(indexName);
            boolean indexExists = restHighLevelClient.indices().exists(indexGetRequest, RequestOptions.DEFAULT);

            if (!indexExists) {
                CreateIndexRequest indexCreateRequest = new CreateIndexRequest(indexName);
                restHighLevelClient.indices().create(indexCreateRequest, RequestOptions.DEFAULT);
            }
        }, indexName);

        skipWhenExists(() -> {
            GetIndexRequest indexAltGetRequest = new GetIndexRequest(indexAltName);
            boolean indexAltExists = restHighLevelClient.indices().exists(indexAltGetRequest, RequestOptions.DEFAULT);

            if (!indexAltExists) {
                CreateIndexRequest indexAltCreateRequest = new CreateIndexRequest(indexAltName);
                restHighLevelClient.indices().create(indexAltCreateRequest, RequestOptions.DEFAULT);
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

    private static void deleteIndex(org.elasticsearch.client.RestHighLevelClient restHighLevelClient,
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
        }).orElseThrow(ex -> {
            throw new ElasticsearchInitializationException("Cannot delete Elasticsearch index: " + indexName, ex);
        });
    }

    /**
     * Create index and aliases for mutable and index template, initial index, policy and aliases for write_once
     *  @param restHighLevelClient   Elasticsearch REST High Level Client
     * @param elasticsearchEndpoint Elasticsearch Http Endpoint
     * @param ultrawarmAvailable ultrawarm Availability
     */
    public static void createIndices(RestHighLevelClient restHighLevelClient,
                                     String elasticsearchEndpoint, boolean ultrawarmAvailable) {
        Try.run(() -> {
            final Properties props = System.getProperties();
            props.setProperty("jdk.internal.httpclient.disableHostnameVerification", Boolean.TRUE.toString());

            String writeOnceIndex = BaseElasticsearchClient.getIndexByType(ESIndexTypeEnum.WRITE_ONCE);
            String writeOnceIndexTemplate = writeOnceIndex + "_template";

            String componentType = "policy";
            String writeOncePolicy = writeOnceIndex + "_" + componentType;
            String policyUrl = elasticsearchEndpoint + "/_opendistro/_ism/policies/" + writeOncePolicy;

            if (!ultrawarmAvailable) {

                // if ultrawarm not existed delete the old ultrawarm policy and
                // update the url to use the no ultrawarm policy
                deleteElasticsearchISMComponent(componentType, policyUrl);
                componentType = "policy_no_uw";
                writeOncePolicy = writeOnceIndex + "_" + componentType; //updated based on uw
                policyUrl = elasticsearchEndpoint + "/_opendistro/_ism/policies/" + writeOncePolicy;

            }

            String policyUpdateUrl = policyUrl + "?if_seq_no=%s&if_primary_term=%s" ;
            String templateUrl = elasticsearchEndpoint + "/_template/" + writeOnceIndexTemplate;

            // create mutable index
            createIndexAndAliases(restHighLevelClient, ESIndexTypeEnum.MUTABLE);

            // create policy for write_once
            HttpRequest policyGetRequest = HttpRequest.newBuilder()
                    .uri(new URI(policyUrl))
                    .GET()
                    .build();

            HttpResponse<String> policyGetResponse = HttpClient.newBuilder()
                    .build()
                    .send(policyGetRequest, HttpResponse.BodyHandlers.ofString());

            String finalComponentType = componentType;
            String finalPolicyUrl = policyUrl;
            skipDueToVersionConflict(() -> {
                if (policyGetResponse.statusCode() == 404) {
                    createElasticsearchISMComponent(finalComponentType, finalPolicyUrl);// update based on uw
                } else {
                    // if existed, always update with the latest version coming from the binary
                    Json.decodeValue(policyGetResponse.body(), GenericTLObject.class)
                            .filter(policy -> ((HashMap<String, Object>) policy
                                    .get("policy")).get("ism_template") == null)
                            .forEach(policy -> {
                                var seqNo = policy.get("_seq_no");
                                var primaryTerm = policy.get("_primary_term");
                                createElasticsearchISMComponent(finalComponentType,
                                        String.format(policyUpdateUrl, seqNo, primaryTerm));
                            });

                }
            }, writeOncePolicy);

            // delete write_once index if exists to be replaced by write_once index template
            deleteIndex(restHighLevelClient, writeOnceIndex);

            // create index template with alias & initial index for write_once
            IndexTemplatesExistRequest indexTemplatesExistRequest =
                    new IndexTemplatesExistRequest(writeOnceIndexTemplate);
            boolean writeOnceTemplateExists = restHighLevelClient.indices().existsTemplate(indexTemplatesExistRequest,
                    RequestOptions.DEFAULT);

            if (!writeOnceTemplateExists) {
                createElasticsearchISMComponent("template", templateUrl);
            } else {
                // This section is a temporary code to handle the deprecation of
                // index.opendistro.index_state_management.policy_id

                GetIndexTemplatesRequest request = new GetIndexTemplatesRequest(writeOnceIndexTemplate);
                GetIndexTemplatesResponse getTemplatesResponse = restHighLevelClient
                        .indices()
                        .getIndexTemplate(request, RequestOptions.DEFAULT);

                if (getTemplatesResponse.getIndexTemplates().size() == 1) {
                    if (getTemplatesResponse.getIndexTemplates().get(0).settings()
                            .get("index.opendistro.index_state_management.policy_id") != null) {
                        createElasticsearchISMComponent("template", templateUrl);
                    }
                }
            }
            createIndexAndAliases(restHighLevelClient, ESIndexTypeEnum.WRITE_ONCE, true);

        }).andFinally(() -> {
            final Properties props = System.getProperties();
            props.setProperty("jdk.internal.httpclient.disableHostnameVerification", Boolean.FALSE.toString());
        }).orElseThrow(ex -> {
            throw new ElasticsearchInitializationException(
                    "Cannot create Elasticsearch indices", ex);
        });
    }

    private static void createElasticsearchISMComponent(String componentType, String componentUrl) {
        getElasticsearchFile(componentType)
                .map(componentDef ->
                        Try.of(() -> HttpRequest.newBuilder()
                                .header("Content-Type", "application/json")
                                .uri(new URI(componentUrl))
                                .PUT(HttpRequest.BodyPublishers.ofString(componentDef))
                                .build())
                                .orElseThrow(ex -> {
                                    throw new ElasticsearchInitializationException(
                                            "Cannot load Elasticsearch " + componentType, ex);
                                }))
                .map(request -> Try.of(() -> HttpClient.newBuilder()
                        .build()
                        .send(request, HttpResponse.BodyHandlers.ofString()))
                        .map(httpResponse -> {
                            if (httpResponse.statusCode() / 100 == 2) {
                                staticLogger.info(String.format("Request successful for %s component with url %s",
                                        componentType,componentUrl));
                                return httpResponse;
                            } else {
                                throw new ElasticsearchInitializationException(String.format(
                                        "Cannot create Elasticsearch %s: Http Code %s: %s",
                                        componentType,
                                        httpResponse.statusCode(),
                                        httpResponse.body()));
                            }
                        })
                        .orElseThrow(ex -> {
                            throw new ElasticsearchInitializationException(
                                    "Cannot create Elasticsearch " + componentType, ex);
                        }));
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
                staticLogger.info(String.format("Delete request successful for %s component with url %s",
                        componentType, componentUrl));
            } else if (httpResponse.statusCode() == 404)    {
                staticLogger.info(String.format("%s component with url %s not found with http status code %d. "
                                + "Continuing...",
                        componentType, componentUrl, httpResponse.statusCode()));
            } else {
                throw new ElasticsearchInitializationException(String.format(
                        "Cannot delete Elasticsearch %s: Http Code %s: %s",
                        componentType,
                        httpResponse.statusCode(),
                        httpResponse.body()));
            }
        }).orElseThrow(ex -> {
            throw new ElasticsearchInitializationException(
                    "Cannot delete Elasticsearch " + componentType, ex);
        });
    }

    private static Optional<String> getElasticsearchFile(String fileType) {
        String filePath = fileType.contains("policy")
                ? "/elasticsearch/policies" : String.format("/elasticsearch/%ss", fileType);
        String policyFile = BaseElasticsearchClient
                .getIndexByType(ESIndexTypeEnum.WRITE_ONCE) + "_" + fileType + ".json";
        return ElasticsearchUtils.loadFilesInDirectory(filePath, staticLogger)
                .map(pairList -> pairList
                        .stream()
                        .filter(policy -> policy.getLeft().equals(policyFile))
                        .findFirst()
                        .map(Pair::getRight)
                ).orElseThrow(ex -> {
                    throw new ElasticsearchInitializationException("Cannot load Elasticsearch " + fileType + " file",
                            ex);
                });
    }
}
