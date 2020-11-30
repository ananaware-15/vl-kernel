package com.tracelink.dnp.sdk.context.worldview.factory;

import com.google.common.collect.Lists;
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
import com.tracelink.dnp.sdk.exceptions.ElasticsearchMappingLoadingException;
import com.tracelink.dnp.sdk.utils.AWSRequestSigningInterceptor;
import com.tracelink.dnp.utils.functional.Try;
import com.tracelink.wv.utils.schema.SchemaValidator;
import io.reactivex.schedulers.Schedulers;
import io.vertx.reactivex.core.Vertx;
import org.apache.commons.io.IOUtils;
import org.apache.commons.lang3.StringUtils;
import org.apache.commons.lang3.tuple.Pair;
import org.elasticsearch.action.support.master.AcknowledgedResponse;
import org.elasticsearch.client.RequestOptions;
import org.elasticsearch.client.RestHighLevelClient;
import org.elasticsearch.client.indices.PutMappingRequest;
import org.elasticsearch.common.xcontent.XContentType;
import software.amazon.awssdk.auth.signer.Aws4Signer;
import software.amazon.awssdk.auth.signer.params.Aws4PresignerParams;

import java.io.InputStream;
import java.nio.charset.Charset;
import java.nio.file.Paths;
import java.util.Arrays;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentMap;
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
    //internally constructed
    protected final AwsClientConfiguration awsClientConfiguration;
    protected final AwsHub awsHub;
    protected final Map<Class<?>, Object> coreClients = new HashMap<>();
    protected List<Class<?>> clientClasses;

    protected ClientFactory(ContextLogger contextLogger,
                            DnpHeaderData dnpHeaderData,
                            ModuleContext moduleContext,
                            Vertx vertx) {
        this.contextLogger = contextLogger;
        this.dnpHeaderData = dnpHeaderData;
        this.moduleContext = moduleContext;
        this.vertx = vertx;
        this.awsClientConfiguration = AwsClientConfigRegistry.getConfig(contextLogger, moduleContext);
        this.awsHub = AwsHub.getInstance(vertx, moduleContext, contextLogger);
    }

    protected ClientFactory(BaseClientBuilder<? extends BaseS3ClientBuilder<?>> clientBuilder)    {
        this.contextLogger = clientBuilder.getContextLogger();
        this.dnpHeaderData = clientBuilder.getDnpHeaderData();
        this.moduleContext = clientBuilder.getModuleContext();
        this.vertx = clientBuilder.getVertx();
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
            throw new ElasticsearchMappingLoadingException("Cannot initialize Elasticsearch mappings");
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

    protected void loadTestElasticsearchSchema() {
        Try.run(() -> {
                    ConcurrentMap<String, String> testMapping = new ConcurrentHashMap<>();
                    String filePath = "/elasticsearch/schemas";
                    InputStream resourceStream = this.getClass().getResourceAsStream(filePath);
                    IOUtils.readLines(resourceStream, Charset.defaultCharset())
                            .stream()
                            .map(schemaFile ->
                                    Try.of(() -> {
                                        String schemaContent = IOUtils.toString(
                                                this.getClass().getResourceAsStream(filePath + "/" + schemaFile),
                                                Charset.defaultCharset());
                                        contextLogger.info(schemaFile);
                                        return Pair.of(schemaFile, schemaContent);
                                    }).getOrElseGet(ex -> {
                                        contextLogger.error("Exception thrown when loading Elasticsearch schemas "
                                                + schemaFile, ex);
                                        throw new ElasticsearchMappingLoadingException(
                                                "Cannot load Elasticsearch schemas");
                                    })
                            )
                            .map(pair -> testMapping.put("types/" + pair.getLeft(), pair.getRight()))
                            .collect(Collectors.toList());

                    SchemasRepo schemasRepo = SchemasRepo.getInstance(vertx, contextLogger);
                    SchemaValidator schemaValidator = awsHub.getSchemaValidator();

                    schemasRepo.appendSchemasForAppNonRx(dnpHeaderData.getAppName(), testMapping);
                    List<String> schemas = schemasRepo
                            .getListOfTypesAndRelationshipsSchemasForAppNonRx(dnpHeaderData.getAppName());
                    schemaValidator.loadSchema(schemaValidator.toRegistryInfoList(schemas)
                            .orElseThrow(e -> e));
                }
        ).getOrElseGet(ex -> {
            contextLogger.error("Exception thrown when loading Elasticsearch schemas", ex);
            throw new ElasticsearchMappingLoadingException("Cannot load Elasticsearch schemas");
        });
    }

    private List<String> getTestElasticsearchMapping() {
        return Try.of(() -> {
            String filePath = "/elasticsearch/mappings";
            InputStream resourceStream = this.getClass().getResourceAsStream(filePath);
            return IOUtils.readLines(resourceStream, Charset.defaultCharset())
                    .stream()
                    .map(mappingFile ->
                            Try.of(() -> {
                                String schemaContent = IOUtils.toString(
                                        this.getClass().getResourceAsStream(filePath + "/" + mappingFile),
                                        Charset.defaultCharset());
                                contextLogger.info(mappingFile);
                                return schemaContent;
                            }).getOrElseGet(ex -> {
                                contextLogger.error("Exception thrown when loading Elasticsearch mappings "
                                        + mappingFile, ex);
                                throw new ElasticsearchMappingLoadingException(
                                        "Cannot load Elasticsearch mappings");
                            })
                    )
                    .collect(Collectors.toList());
                }
        ).getOrElseGet(ex -> {
            contextLogger.error("Exception thrown when loading Elasticsearch mapping", ex);
            throw new ElasticsearchMappingLoadingException("Cannot initialize Elasticsearch mappings");
        });

    }
}
