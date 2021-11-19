package com.tracelink.dnp.sdk.context.worldview.factory;

import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.api.context.solution.SolutionClient;
import com.tracelink.dnp.api.context.worldview.AwsClient;
import com.tracelink.dnp.api.context.worldview.elasticsearch.ESIndexTypeEnum;
import com.tracelink.dnp.sdk.context.ModuleContext;
import com.tracelink.dnp.sdk.context.worldview.BaseClientBuilder;
import com.tracelink.dnp.sdk.context.worldview.BaseElasticsearchClient;
import com.tracelink.dnp.sdk.context.worldview.BaseS3ClientBuilder;
import com.tracelink.dnp.sdk.context.worldview.ElasticsearchActionType;
import com.tracelink.dnp.sdk.context.worldview.common.AwsHub;
import com.tracelink.dnp.sdk.context.worldview.common.DnpHeaderData;
import com.tracelink.dnp.sdk.context.worldview.utils.AwsClientConfigRegistry;
import com.tracelink.dnp.sdk.context.worldview.utils.AwsClientConfiguration;
import com.tracelink.dnp.sdk.context.worldview.utils.ElasticsearchUtils;
import com.tracelink.dnp.sdk.context.worldview.utils.WvAccessControls;
import com.tracelink.dnp.sdk.exceptions.ElasticsearchInitializationException;
import com.tracelink.dnp.sdk.logging.DnpLoggerFactory;
import com.tracelink.dnp.sdk.models.GenericTLObject;
import com.tracelink.dnp.sdk.redis.RedisClient;
import com.tracelink.dnp.sdk.utils.AWSRequestSigningInterceptor;
import com.tracelink.dnp.utils.functional.Try;
import com.tracelink.dnp.utils.parser.Json;
import io.vertx.reactivex.core.Vertx;
import org.apache.commons.lang3.StringUtils;
import org.apache.commons.lang3.tuple.Pair;
import org.elasticsearch.ElasticsearchStatusException;
import org.elasticsearch.action.admin.indices.alias.IndicesAliasesRequest;
import org.elasticsearch.action.admin.indices.alias.IndicesAliasesRequest.AliasActions;
import org.elasticsearch.action.admin.indices.alias.get.GetAliasesRequest;
import org.elasticsearch.action.admin.indices.delete.DeleteIndexRequest;
import org.elasticsearch.client.RequestOptions;
import org.elasticsearch.client.RestHighLevelClient;
import org.elasticsearch.client.indices.CreateIndexRequest;
import org.elasticsearch.client.indices.GetIndexRequest;
import org.elasticsearch.client.indices.GetIndexTemplatesRequest;
import org.elasticsearch.client.indices.GetIndexTemplatesResponse;
import org.elasticsearch.client.indices.IndexTemplatesExistRequest;
import software.amazon.awssdk.auth.signer.Aws4Signer;
import software.amazon.awssdk.auth.signer.params.Aws4PresignerParams;

import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Properties;

/**
 * Abstract class that specifies common method to create different
 * types of worldview client
 */
public abstract class ClientFactory {

    protected static final String ES_SERVICE_NAME = "es";
    protected static final String DEFAULT_ES_ENDPOINT = "https://general-worldview-es";
    protected static ContextLogger staticLogger = DnpLoggerFactory.builder().createLogger(ClientFactory.class);
    //externally provided
    protected final ContextLogger contextLogger;
    protected final DnpHeaderData dnpHeaderData;
    protected final ModuleContext moduleContext;
    protected final Vertx vertx;
    protected final WvAccessControls wvAccessControls;
    protected final RedisClient redisClient;
    protected final SolutionClient solutionClient;
    //internally constructed
    protected static AwsClientConfiguration awsClientConfiguration;
    protected final AwsHub awsHub;
    protected final Map<Class<?>, Object> coreClients = new HashMap<>();
    protected List<Class<?>> clientClasses;


    protected ClientFactory(ContextLogger contextLogger,
                            DnpHeaderData dnpHeaderData,
                            ModuleContext moduleContext,
                            Vertx vertx,
                            WvAccessControls wvAccessControls,
                            RedisClient redisClient,
                            SolutionClient solutionClient) {
        this.contextLogger = contextLogger;
        this.dnpHeaderData = dnpHeaderData;
        this.moduleContext = moduleContext;
        this.vertx = vertx;
        this.wvAccessControls = wvAccessControls;
        this.redisClient = redisClient;
        this.solutionClient = solutionClient;
        this.awsClientConfiguration = AwsClientConfigRegistry.getConfig(contextLogger, moduleContext);
        this.awsHub = AwsHub.getInstance(vertx, moduleContext, contextLogger);
    }

    protected ClientFactory(BaseClientBuilder<? extends BaseS3ClientBuilder<?>> clientBuilder)    {
        this.contextLogger = clientBuilder.getContextLogger();
        this.dnpHeaderData = clientBuilder.getDnpHeaderData();
        this.moduleContext = clientBuilder.getModuleContext();
        this.vertx = clientBuilder.getVertx();
        this.wvAccessControls = clientBuilder.getWvAccessControls();
        this.redisClient = clientBuilder.getRedisClient();
        this.solutionClient = clientBuilder.getSolutionClient();
        this.awsClientConfiguration = AwsClientConfigRegistry.getConfig(contextLogger, moduleContext);
        this.awsHub = AwsHub.getInstance(vertx, moduleContext, contextLogger);
    }

    /**
     * Create worldview client
     *
     * @return {@link AwsClient}
     */
    public abstract AwsClient createClient();

    public abstract <T> T createCoreClient(Class<T> clientClass);

    /**
     * Load clients into local cache/map
     *
     * @param contextLogger logger
     * @param dataspace     dataspace
     */
    protected void loadClients(ContextLogger contextLogger, String dataspace) {
        clientClasses.forEach(clientClass -> {
            coreClients.put(
                    clientClass,
                    awsHub.getClient(dataspace, this, clientClass, contextLogger));
        });
    }

    protected RuntimeException createUnknownClassRuntimeException(Class<?> clientClass) {
        return new RuntimeException(String.format("Unknown class for worldview generic client: %s", clientClass));
    }

    protected AWSRequestSigningInterceptor getAwsSigningInterceptor() {
        Aws4PresignerParams params = Aws4PresignerParams.builder()
                .awsCredentials(awsClientConfiguration.getCredentialsProvider().resolveCredentials())
                .signingName(ES_SERVICE_NAME)
                .signingRegion(awsClientConfiguration.getRegion())
                .build();

        Aws4Signer signer = Aws4Signer.create();

        return new AWSRequestSigningInterceptor(signer, params);
    }

    /**
     * The default value of esEndpoint for running locally is "disabled"
     * To test with local elasticsearch, in default-s3-config.json
     * set the value of elasticsearchConfiguration.vpcEndpoint to "http://localhost:9200"
     *
     * @return elasticsearch endpoint URL
     */
    public static String getElasticsearchEndpoint() {
        String esEndpoint = DEFAULT_ES_ENDPOINT;
        if (awsClientConfiguration.getElasticsearchConfiguration() != null
                && StringUtils.isNotEmpty(awsClientConfiguration.getElasticsearchConfiguration().getVpcEndpoint())) {
            esEndpoint = awsClientConfiguration.getElasticsearchConfiguration().getVpcEndpoint();
        }
        return esEndpoint;
    }

    /**
     * Create index and corresponding read and write alias for a given index type
     *
     * @param restHighLevelClient Elasticsearch restHighLevelClient
     * @param esIndexType         Elasticsearch index type
     */
    public static void createIndexAndAliases(RestHighLevelClient restHighLevelClient,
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
    public static void createIndexAndAliases(RestHighLevelClient restHighLevelClient,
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
                AliasActions addWriteAliasAction = new AliasActions(AliasActions.Type.ADD)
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
                AliasActions addReadAliasAction = new AliasActions(AliasActions.Type.ADD)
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

    protected void deleteIndex(RestHighLevelClient restHighLevelClient, String indexName) {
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
     *
     * @param restHighLevelClient   Elasticsearch REST High Level Client
     */
    protected void createIndices(RestHighLevelClient restHighLevelClient) {
        Try.run(() -> {
            final Properties props = System.getProperties();
            props.setProperty("jdk.internal.httpclient.disableHostnameVerification", Boolean.TRUE.toString());

            String writeOnceIndex = BaseElasticsearchClient.getIndexByType(ESIndexTypeEnum.WRITE_ONCE);
            String writeOnceIndexTemplate = writeOnceIndex + "_template";
            String writeOncePolicy = writeOnceIndex + "_policy";

            String policyCreateUrl = getElasticsearchEndpoint() + "/_opendistro/_ism/policies/" + writeOncePolicy;
            String policyUpdateUrl = policyCreateUrl + "?if_seq_no=%s&if_primary_term=%s" ;
            String templateUrl = getElasticsearchEndpoint() + "/_template/" + writeOnceIndexTemplate;

            // create mutable index
            createIndexAndAliases(restHighLevelClient, ESIndexTypeEnum.MUTABLE);

            // create policy for write_once
            HttpRequest policyGetRequest = HttpRequest.newBuilder()
                    .uri(new URI(policyCreateUrl))
                    .GET()
                    .build();

            HttpResponse<String> policyGetResponse = HttpClient.newBuilder()
                    .build()
                    .send(policyGetRequest, HttpResponse.BodyHandlers.ofString());

            skipDueToVersionConflict(() -> {
                if (policyGetResponse.statusCode() == 404) {
                    createElasticsearchISMComponent("policy", policyCreateUrl);
                } else {
                    Json.decodeValue(policyGetResponse.body(), GenericTLObject.class)
                            .filter(policy -> ((HashMap<String, Object>) policy
                                    .get("policy")).get("ism_template") == null)
                            .forEach(policy -> {
                                var seqNo = policy.get("_seq_no");
                                var primaryTerm = policy.get("_primary_term");
                                createElasticsearchISMComponent("policy",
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

    private void createElasticsearchISMComponent(String componentType, String componentUrl) {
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

    private Optional<String> getElasticsearchFile(String fileType) {
        String filePath = fileType.equals("policy")
                ? "/elasticsearch/policies" : String.format("/elasticsearch/%ss", fileType);
        String policyFile = BaseElasticsearchClient
                .getIndexByType(ESIndexTypeEnum.WRITE_ONCE) + "_" + fileType + ".json";

        return ElasticsearchUtils.loadFilesInDirectory(filePath, contextLogger)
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
