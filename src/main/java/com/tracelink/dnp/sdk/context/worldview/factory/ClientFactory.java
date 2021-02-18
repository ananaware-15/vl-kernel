package com.tracelink.dnp.sdk.context.worldview.factory;

import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.api.context.worldview.AwsClient;
import com.tracelink.dnp.api.context.worldview.elasticsearch.ESIndexTypeEnum;
import com.tracelink.dnp.sdk.context.ModuleContext;
import com.tracelink.dnp.sdk.context.SchemasRepo;
import com.tracelink.dnp.sdk.context.worldview.BaseClientBuilder;
import com.tracelink.dnp.sdk.context.worldview.BaseElasticsearchClient;
import com.tracelink.dnp.sdk.context.worldview.BaseS3ClientBuilder;
import com.tracelink.dnp.sdk.context.worldview.common.AwsHub;
import com.tracelink.dnp.sdk.context.worldview.common.DnpHeaderData;
import com.tracelink.dnp.sdk.context.worldview.utils.AwsClientConfigRegistry;
import com.tracelink.dnp.sdk.context.worldview.utils.AwsClientConfiguration;
import com.tracelink.dnp.sdk.context.worldview.utils.WvAccessControls;
import com.tracelink.dnp.sdk.exceptions.ElasticsearchInitializationException;
import com.tracelink.dnp.sdk.utils.AWSRequestSigningInterceptor;
import com.tracelink.dnp.utils.functional.Try;
import com.tracelink.wv.utils.schema.SchemaType;
import com.tracelink.wv.utils.schema.SchemaValidator;
import io.vertx.reactivex.core.Vertx;
import org.apache.commons.io.IOUtils;
import org.apache.commons.lang3.StringUtils;
import org.apache.commons.lang3.tuple.Pair;
import org.elasticsearch.action.admin.indices.alias.get.GetAliasesRequest;
import org.elasticsearch.action.admin.indices.delete.DeleteIndexRequest;
import org.elasticsearch.action.support.master.AcknowledgedResponse;
import org.elasticsearch.client.RequestOptions;
import org.elasticsearch.client.RestHighLevelClient;
import org.elasticsearch.client.indices.CreateIndexRequest;
import org.elasticsearch.client.indices.GetIndexRequest;
import org.elasticsearch.client.indices.IndexTemplatesExistRequest;
import org.elasticsearch.client.indices.PutMappingRequest;
import org.elasticsearch.common.xcontent.XContentType;
import software.amazon.awssdk.auth.signer.Aws4Signer;
import software.amazon.awssdk.auth.signer.params.Aws4PresignerParams;

import java.io.File;
import java.io.InputStream;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.charset.Charset;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Enumeration;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Properties;
import java.util.concurrent.ConcurrentMap;
import java.util.jar.JarEntry;
import java.util.jar.JarFile;
import java.util.stream.Collectors;

/**
 * Abstract class that specifies common method to create different
 * types of worldview client
 */
public abstract class ClientFactory {

    protected static final String ES_SERVICE_NAME = "es";
    protected static final String DEFAULT_ES_ENDPOINT = "https://general-worldview-es";
    //externally provided
    protected final ContextLogger contextLogger;
    protected final DnpHeaderData dnpHeaderData;
    protected final ModuleContext moduleContext;
    protected final Vertx vertx;
    protected final WvAccessControls wvAccessControls;
    //internally constructed
    protected final AwsClientConfiguration awsClientConfiguration;
    protected final AwsHub awsHub;
    protected final Map<Class<?>, Object> coreClients = new HashMap<>();
    protected List<Class<?>> clientClasses;

    protected ClientFactory(ContextLogger contextLogger,
                            DnpHeaderData dnpHeaderData,
                            ModuleContext moduleContext,
                            Vertx vertx,
                            WvAccessControls wvAccessControls) {
        this.contextLogger = contextLogger;
        this.dnpHeaderData = dnpHeaderData;
        this.moduleContext = moduleContext;
        this.vertx = vertx;
        this.wvAccessControls = wvAccessControls;
        this.awsClientConfiguration = AwsClientConfigRegistry.getConfig(contextLogger, moduleContext);
        this.awsHub = AwsHub.getInstance(vertx, moduleContext, contextLogger);
    }

    protected ClientFactory(BaseClientBuilder<? extends BaseS3ClientBuilder<?>> clientBuilder)    {
        this.contextLogger = clientBuilder.getContextLogger();
        this.dnpHeaderData = clientBuilder.getDnpHeaderData();
        this.moduleContext = clientBuilder.getModuleContext();
        this.vertx = clientBuilder.getVertx();
        this.wvAccessControls = clientBuilder.getWvAccessControls();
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
     * @param dataspace dataspace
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
    protected String getElasticsearchEndpoint() {
        String esEndpoint = DEFAULT_ES_ENDPOINT;
        if (awsClientConfiguration.getElasticsearchConfiguration() != null
                && StringUtils.isNotEmpty(awsClientConfiguration.getElasticsearchConfiguration().getVpcEndpoint())) {
            esEndpoint = awsClientConfiguration.getElasticsearchConfiguration().getVpcEndpoint();
        }
        contextLogger.info("es endpoint configured to {}", esEndpoint);
        return esEndpoint;
    }

    /**
     * Load elasticsearch mapping from the cache into ES cluster
     *
     * @param restHighLevelClient The rest high level api client
     * @return Responses for mapping loading operations {@code Single<{@link AcknowledgedResponse}>}
     */
    protected List<AcknowledgedResponse> loadElasticsearchMapping(RestHighLevelClient restHighLevelClient) {
        return getElasticsearchMapping().stream()
                .flatMap(mapping ->
                        Arrays.stream(ESIndexTypeEnum.values()).distinct()
                        .map(type -> this.makeMappingRequest(type, mapping, restHighLevelClient)))
                .collect(Collectors.toList());

    }

    private AcknowledgedResponse makeMappingRequest(ESIndexTypeEnum type,
                                                    String mapping,
                                                    RestHighLevelClient restHighLevelClient) {
        return Try.of(() -> {
            PutMappingRequest request = new PutMappingRequest(BaseElasticsearchClient.getIndexByType(type));
            request.source(mapping, XContentType.JSON);
            return restHighLevelClient.indices().putMapping(request, RequestOptions.DEFAULT);
        }).getOrElseGet(ex -> {
            contextLogger.error("Exception thrown when writing Elasticsearch mapping " + mapping, ex);
            throw new ElasticsearchInitializationException("Cannot initialize Elasticsearch mappings");
        });
    }

    private List<String> getElasticsearchMapping() {
        List<String> esMapping = SchemasRepo.getInstance(vertx, contextLogger)
                .getESMappingsForApp(dnpHeaderData.getAppName());

        // disable indexing fields not yet specified in the mapping
        esMapping.add("{\"dynamic\": \"strict\"}");

        // TODO: remove the call to getTestElasticsearchMapping once actual mapping has been created
        esMapping.addAll(getTestElasticsearchMapping());
        return esMapping;
    }

    protected void createIndex(RestHighLevelClient restHighLevelClient, String indexName) {
        Try.run(() -> {
            GetIndexRequest indexGetRequest = new GetIndexRequest(indexName);
            boolean indexExists = restHighLevelClient.indices().exists(indexGetRequest, RequestOptions.DEFAULT);

            if (!indexExists) {
                CreateIndexRequest indexCreateRequest = new CreateIndexRequest(indexName);
                restHighLevelClient.indices().create(indexCreateRequest, RequestOptions.DEFAULT);
            }
        }).getOrElseGet(ex -> {
            contextLogger.error("Exception thrown when creating Elasticsearch index: " + indexName,
                    ex);
            throw new ElasticsearchInitializationException("Cannot create Elasticsearch index: " + indexName);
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
        }).getOrElseGet(ex -> {
            contextLogger.error("Exception thrown when deleting Elasticsearch index: " + indexName,
                    ex);
            throw new ElasticsearchInitializationException("Cannot delete Elasticsearch index: " + indexName);
        });
    }

    /**
     * Create index for mutable and index template for write_once
     *
     * @param restHighLevelClient   Elasticsearch REST High Level Client
     */
    protected void createIndices(RestHighLevelClient restHighLevelClient) {
        Try.run(() -> {
            final Properties props = System.getProperties();
            props.setProperty("jdk.internal.httpclient.disableHostnameVerification", Boolean.TRUE.toString());

            String writeOnceIndex = BaseElasticsearchClient.getIndexByType(ESIndexTypeEnum.WRITE_ONCE);
            String writeOnceInitialIndex = writeOnceIndex + "-000001";
            String writeOnceIndexTemplate = writeOnceIndex + "_template";
            String writeOncePolicy = writeOnceIndex + "_policy";
            String mutableIndex = BaseElasticsearchClient.getIndexByType(ESIndexTypeEnum.MUTABLE);

            String policyUrl = getElasticsearchEndpoint() + "/_opendistro/_ism/policies/" + writeOncePolicy;
            String templateUrl = getElasticsearchEndpoint() + "/_template/" + writeOnceIndexTemplate;

            // create mutable index
            createIndex(restHighLevelClient, mutableIndex);

            // create policy for write_once
            HttpRequest policyGetRequest = HttpRequest.newBuilder()
                    .uri(new URI(policyUrl))
                    .GET()
                    .build();

            HttpResponse<String> policyGetResponse = HttpClient.newBuilder()
                    .build()
                    .send(policyGetRequest, HttpResponse.BodyHandlers.ofString());

            if (policyGetResponse.statusCode() == 404) {
                createElasticsearchISMComponent("policy", policyUrl);
            }

            // delete write_once index if exists to be replaced by write_once index template
            deleteIndex(restHighLevelClient, writeOnceIndex);

            // create index template with alias & initial index for write_once
            IndexTemplatesExistRequest indexTemplatesExistRequest =
                    new IndexTemplatesExistRequest(writeOnceIndexTemplate);
            boolean writeOnceExists = restHighLevelClient.indices().existsTemplate(indexTemplatesExistRequest,
                    RequestOptions.DEFAULT);

            if (!writeOnceExists) {
                createElasticsearchISMComponent("template", templateUrl);

                CreateIndexRequest createIndexRequest = new CreateIndexRequest(writeOnceInitialIndex);
                restHighLevelClient.indices().create(createIndexRequest, RequestOptions.DEFAULT);

            }
        }).andFinally(() -> {
            final Properties props = System.getProperties();
            props.setProperty("jdk.internal.httpclient.disableHostnameVerification", Boolean.FALSE.toString());
        }).getOrElseGet(ex -> {
            contextLogger.error("Exception thrown when creating Elasticsearch indices",
                    ex);
            throw new ElasticsearchInitializationException(
                    "Cannot create Elasticsearch indices");
        });
    }

    protected void loadTestElasticsearchSchema() {

        SchemaValidator schemaValidator = awsHub.getSchemaValidator(SchemaType.ELASTICSEARCH);
        String filePath = "/elasticsearch/schemas";

        loadFilesInDirectory(filePath)
                .flatMap(pairList -> {
                            ConcurrentMap<String, String> testMapping = pairList
                                    .stream()
                                    .collect(Collectors.toConcurrentMap(
                                            pair -> SchemasRepo.ES_SCHEMAS_KEY + "/" + pair.getLeft(),
                                            pair -> pair.getRight())
                                    );

                            SchemasRepo schemasRepo = SchemasRepo.getInstance(vertx, contextLogger);
                            schemasRepo.appendSchemasForAppNonRx(dnpHeaderData.getAppName(), testMapping);

                            List<String> schemas = schemasRepo
                                    .getListOfESSchemasForAppNonRx(dnpHeaderData.getAppName());

                            return schemaValidator.toRegistryInfoList(schemas);
                        }
                )
                .flatMap(schemaRegistryInfo -> Try.run(() -> schemaValidator.loadSchema(schemaRegistryInfo)))
                .getOrElseGet(ex -> {
                    contextLogger.error("Exception thrown when loading Elasticsearch schemas", ex);
                    throw new ElasticsearchInitializationException("Cannot load Elasticsearch schemas");
                });
    }

    private List<String> getTestElasticsearchMapping() {
        String filePath = "/elasticsearch/mappings";

        return loadFilesInDirectory(filePath)
                .map(pairList -> pairList
                        .stream()
                        .map(Pair::getRight)
                        .collect(Collectors.toList())
                ).getOrElseGet(ex -> {
                    contextLogger.error("Exception thrown when loading Elasticsearch mapping", ex);
                    throw new ElasticsearchInitializationException("Cannot initialize Elasticsearch mappings");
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
                                .getOrElseGet(ex -> {
                                    contextLogger.error("Exception thrown when loading "
                                            + "Elasticsearch " + componentType, ex);
                                    throw new ElasticsearchInitializationException(
                                            "Cannot load Elasticsearch " + componentType);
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
                        .getOrElseGet(ex -> {
                            contextLogger.error("Exception thrown when creating "
                                    + "Elasticsearch " + componentType, ex);
                            throw new ElasticsearchInitializationException(
                                    "Cannot create Elasticsearch " + componentType);
                        }));

    }

    private Optional<String> getElasticsearchFile(String fileType) {
        String filePath = fileType.equals("policy")
                ? "/elasticsearch/policies" : String.format("/elasticsearch/%ss", fileType);
        String policyFile = BaseElasticsearchClient
                .getIndexByType(ESIndexTypeEnum.WRITE_ONCE) + "_" + fileType + ".json";

        return loadFilesInDirectory(filePath)
                .map(pairList -> pairList
                        .stream()
                        .filter(policy -> policy.getLeft().equals(policyFile))
                        .findFirst()
                        .map(Pair::getRight)
                ).getOrElseGet(ex -> {
                    contextLogger.error("Exception thrown when loading Elasticsearch " + fileType, ex);
                    throw new ElasticsearchInitializationException("Cannot load Elasticsearch " + fileType + " file");
                });
    }

    private Try<List<Pair<String, String>>> loadFilesInDirectory(String directoryPath) {

        return Try.of(() -> {
            File jarFile = new File(getClass()
                    .getProtectionDomain()
                    .getCodeSource()
                    .getLocation()
                    .getPath());

            List<String> fileNames = new ArrayList<>();
            if (jarFile.isFile()) {  // Run with JAR file
                JarFile jar = new JarFile(jarFile);
                Enumeration<JarEntry> entries = jar.entries(); //gives ALL entries in jar
                while (entries.hasMoreElements()) {
                    String name = entries.nextElement().getName();
                    if (name.startsWith(directoryPath.replaceAll("^/+", "") + "/")
                            && name.endsWith(".json")) { //filter according to the path
                        fileNames.add(name.substring(name.lastIndexOf("/") + 1));
                    }
                }
                jar.close();
            } else {
                try (InputStream resourceStream = this.getClass().getResourceAsStream(directoryPath)) {
                    fileNames = IOUtils.readLines(resourceStream, Charset.defaultCharset());
                }
            }

            return fileNames
                    .stream()
                    .map(fileName ->
                            Try.of(() -> {
                                String fileContent = IOUtils.toString(
                                        this.getClass().getResourceAsStream(directoryPath + "/" + fileName),
                                        Charset.defaultCharset());
                                return Pair.of(fileName, fileContent);
                            }).getOrElseGet(ex -> {
                                contextLogger.error("Exception thrown when loading file "
                                        + fileName, ex);
                                throw new ElasticsearchInitializationException(
                                        "Cannot load Elasticsearch schemas or mappings");
                            })
                    )
                    .collect(Collectors.toList());
        });

    }
}
