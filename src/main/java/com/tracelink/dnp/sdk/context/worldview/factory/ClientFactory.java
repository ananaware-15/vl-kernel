package com.tracelink.dnp.sdk.context.worldview.factory;

import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.api.context.worldview.AwsClient;
import com.tracelink.dnp.api.context.worldview.elasticsearch.ESTypeEnum;
import com.tracelink.dnp.sdk.context.ModuleContext;
import com.tracelink.dnp.sdk.context.SchemasRepo;
import com.tracelink.dnp.sdk.context.worldview.BaseClientBuilder;
import com.tracelink.dnp.sdk.context.worldview.BaseElasticSearchClient;
import com.tracelink.dnp.sdk.context.worldview.BaseS3ClientBuilder;
import com.tracelink.dnp.sdk.context.worldview.common.AwsHub;
import com.tracelink.dnp.sdk.context.worldview.common.DnpHeaderData;
import com.tracelink.dnp.sdk.context.worldview.utils.AwsClientConfigRegistry;
import com.tracelink.dnp.sdk.context.worldview.utils.AwsClientConfiguration;
import com.tracelink.dnp.sdk.exceptions.ElasticSearchMappingLoadingException;
import com.tracelink.dnp.sdk.utils.AWSRequestSigningInterceptor;
import com.tracelink.dnp.utils.functional.Try;
import io.reactivex.Maybe;
import io.reactivex.Observable;
import io.reactivex.Single;
import io.vertx.reactivex.core.Vertx;
import org.apache.commons.io.IOUtils;
import org.apache.commons.lang3.StringUtils;
import org.elasticsearch.action.support.master.AcknowledgedResponse;
import org.elasticsearch.client.RequestOptions;
import org.elasticsearch.client.RestHighLevelClient;
import org.elasticsearch.client.indices.PutMappingRequest;
import org.elasticsearch.common.xcontent.XContentType;
import software.amazon.awssdk.auth.signer.Aws4Signer;
import software.amazon.awssdk.auth.signer.params.Aws4PresignerParams;

import java.nio.charset.Charset;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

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
    protected Single<List<AcknowledgedResponse>> loadElasticsearchMapping(RestHighLevelClient restHighLevelClient) {
        return getElasticsearchMapping().flattenAsObservable(items -> items)
                .flatMap(mapping ->
                        Observable.fromArray(ESTypeEnum.values())
                        .map(type -> this.makeMappingRequest(type, mapping, restHighLevelClient)))
                .toList();
    }

    private AcknowledgedResponse makeMappingRequest(ESTypeEnum type,
                                                    String mapping,
                                                    RestHighLevelClient restHighLevelClient) {
        return Try.of(() -> {
            PutMappingRequest request = new PutMappingRequest(BaseElasticSearchClient.getIndexByType(type));
            request.source(mapping, XContentType.JSON);
            return restHighLevelClient.indices().putMapping(request, RequestOptions.DEFAULT);
        }).getOrElseGet(ex -> {
            contextLogger.error("Exception thrown when writing elasticsearch mapping " + mapping, ex);
            throw new ElasticSearchMappingLoadingException("Cannot initialize elasticsearch mappings");
        });
    }

    private Maybe<List<String>> getElasticsearchMapping() {
        // TODO: remove the call to getTestElasticSearchMapping once actual mapping has been created
        return getTestElasticSearchMapping().flatMap(testList ->
            SchemasRepo
                    .getInstance(vertx, contextLogger)
                    .getESMappingsForApp(dnpHeaderData.getAppName())
                    .map(actualList -> {
                        actualList.addAll(testList);
                        return actualList;
                    })
                    .doOnError(err -> contextLogger.error("Failed to get mappings for elasticsearch", err))
        );

    }

    private Maybe<List<String>> getTestElasticSearchMapping() {
        return Maybe.fromCallable(() -> {
            String dnpHikeSchema = IOUtils.toString(
                    this.getClass().getResourceAsStream("/elasticsearch/mappings/dnpHike.mapping.json"),
                    Charset.defaultCharset());
            String dnpUserSchema = IOUtils.toString(
                    this.getClass().getResourceAsStream("/elasticsearch/mappings/dnpUser.mapping.json"),
                    Charset.defaultCharset());

            return List.of(dnpHikeSchema, dnpUserSchema);
        });


    }
}
