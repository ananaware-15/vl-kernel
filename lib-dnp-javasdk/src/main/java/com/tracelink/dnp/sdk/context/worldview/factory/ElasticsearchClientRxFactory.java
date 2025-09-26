package com.tracelink.dnp.sdk.context.worldview.factory;

import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.api.context.rx.DnpContextRx;
import com.tracelink.dnp.api.context.worldview.elasticsearch.ESIndexTypeEnum;
import com.tracelink.dnp.api.context.worldview.rx.ElasticsearchClientRx;
import com.tracelink.dnp.sdk.context.ModuleContext;
import com.tracelink.dnp.sdk.context.rx.DnpContextRxImpl;
import com.tracelink.dnp.sdk.context.worldview.common.AwsHub;
import com.tracelink.dnp.sdk.context.worldview.common.DnpHeaderData;
import com.tracelink.dnp.sdk.context.worldview.common.WorldviewMetricRegistry;
import com.tracelink.dnp.sdk.context.worldview.rx.ElasticsearchClientRxImpl;
import com.tracelink.dnp.sdk.context.worldview.utils.ElasticsearchIndexUtils;
import com.tracelink.dnp.sdk.context.worldview.utils.WvAccessControls;
import com.tracelink.dnp.sdk.exceptions.ElasticsearchInitializationException;
import com.tracelink.dnp.sdk.redis.RedisClient;
import com.tracelink.wv.utils.common.schema.SchemaType;
import io.reactiverse.elasticsearch.client.reactivex.RestHighLevelClient;
import io.vertx.reactivex.core.Vertx;
import org.apache.commons.lang.StringUtils;
import org.apache.commons.lang3.tuple.Pair;
import org.elasticsearch.action.admin.cluster.health.ClusterHealthRequest;
import org.elasticsearch.client.RequestOptions;
import software.amazon.awssdk.services.elasticsearch.ElasticsearchAsyncClient;
import software.amazon.awssdk.services.elasticsearch.model.DescribeElasticsearchDomainConfigRequest;
import software.amazon.awssdk.services.elasticsearch.model.ElasticsearchDomainConfig;

import java.io.IOException;
import java.util.Arrays;
import java.util.List;
import java.util.concurrent.ExecutionException;

/**
 * Factory class to create rx Elasticsearch client
 */
public class ElasticsearchClientRxFactory extends ClientFactory implements ElasticsearchCoreClientFactory {

    private final DnpContextRx dnpContextRx;

    /**
     * Constructor
     *
     * @param contextLogger    logger
     * @param dnpHeaderData    header data
     * @param moduleContext    The module context
     * @param vertx            Vertx instance
     * @param wvAccessControls access control wrapper object
     * @param redisClient      redisClient instance
     * @param dnpContextRx     DnpContextRx
     */
    public ElasticsearchClientRxFactory(ContextLogger contextLogger,
                                        DnpHeaderData dnpHeaderData,
                                        ModuleContext moduleContext,
                                        Vertx vertx,
                                        WvAccessControls wvAccessControls,
                                        RedisClient redisClient,
                                        DnpContextRx dnpContextRx) {
        super(contextLogger, dnpHeaderData, moduleContext, vertx, wvAccessControls, redisClient,
                dnpContextRx.solution());
        this.dnpContextRx = dnpContextRx;
    }

    /**
     * Get Elasticsearch rx client
     *
     * @return RestHighLevelClient
     */
    public RestHighLevelClient getElasticsearchRxClient() {
        return this.getElasticsearchRxClient(false);
    }

    /**
     * Get Elasticsearch rx client
     *
     * @param createNewClient Flag to determine whether a new client should be created or a cached one returned
     * @return RestHighLevelClient
     */
    public RestHighLevelClient getElasticsearchRxClient(Boolean createNewClient) {
        var coreClients = loadClients(this,
                awsHub,
                contextLogger,
                dnpHeaderData.getDataSpace(),
                awsClientConfiguration,
                Arrays.asList(RestHighLevelClient.class),
                createNewClient);
        return (RestHighLevelClient) coreClients.get(RestHighLevelClient.class);
    }

    /**
     * Get Elasticsearch non-rx client
     *
     * @return org.elasticsearch.client.RestHighLevelClient
     */
    public org.elasticsearch.client.RestHighLevelClient getElasticsearchClient() {
        return this.getElasticsearchClient(false);
    }

    /**
     * Get Elasticsearch non-rx client
     *
     * @param createNewClient Flag to determine whether a new client should be created or a cached one returned
     * @return org.elasticsearch.client.RestHighLevelClient
     */
    public org.elasticsearch.client.RestHighLevelClient getElasticsearchClient(Boolean createNewClient) {
        var coreClients = loadClients(this,
                awsHub,
                contextLogger,
                dnpHeaderData.getDataSpace(),
                awsClientConfiguration,
                Arrays.asList(org.elasticsearch.client.RestHighLevelClient.class),
                createNewClient);
        return (org.elasticsearch.client.RestHighLevelClient) coreClients
                .get(org.elasticsearch.client.RestHighLevelClient.class);
    }


    /**
     * {@inheritDoc}
     */
    @Override
    public ElasticsearchClientRx createClient() {

        var coreClients = loadClients(this,
                awsHub,
                contextLogger,
                dnpHeaderData.getDataSpace(),
                awsClientConfiguration,
                Arrays.asList(
                        org.elasticsearch.client.RestHighLevelClient.class,
                        RestHighLevelClient.class));

        var restHighLevelClient = (org.elasticsearch.client.RestHighLevelClient) coreClients
                .get(org.elasticsearch.client.RestHighLevelClient.class);
        var reactiveRestHighLevelClient = (RestHighLevelClient) coreClients.get(RestHighLevelClient.class);


        try {
            bootstrapElasticsearchIndex(restHighLevelClient);
        } catch (Exception e) {
            if (isTokenExpiryError(e)) {
                try {
                    // Reload clients with a new token and bootstrap Elasticsearch index
                    coreClients = loadClients(this, awsHub, contextLogger, dnpHeaderData.getDataSpace(),
                            awsClientConfiguration, List.of(org.elasticsearch.client.RestHighLevelClient.class,
                                    RestHighLevelClient.class), true);
                    restHighLevelClient = (org.elasticsearch.client.RestHighLevelClient) coreClients
                            .get(org.elasticsearch.client.RestHighLevelClient.class);
                    reactiveRestHighLevelClient = (RestHighLevelClient) coreClients.get(RestHighLevelClient.class);
                    bootstrapElasticsearchIndex(restHighLevelClient);
                } catch (Exception ex) {
                    contextLogger.error("Error while reloading ES clients with a new token "
                            + "and bootstrap Elasticsearch index", ex);
                    throw ex;
                }
            } else {
                // To throw an exception in case of other than token expiry.
                throw e;
            }
        }

        // init metric registry
        WorldviewMetricRegistry worldviewMetricRegistry =
                new WorldviewMetricRegistry(ElasticsearchClientRxImpl.class, moduleContext);

        return new ElasticsearchClientRxImpl(contextLogger,
                dnpHeaderData,
                awsHub.getSchemaValidator(SchemaType.ELASTICSEARCH),
                wvAccessControls,
                reactiveRestHighLevelClient,
                restHighLevelClient,
                worldviewMetricRegistry,
                redisClient,
                dnpContextRx,
                this);
    }

    /**
     * Checks whether a given error indicates a token expiry
     *
     * @param err The Throwable error to be checked.
     * @return True if the error indicates token expiry, otherwise false.
     */
    private boolean isTokenExpiryError(Throwable err) {
        if (err instanceof org.elasticsearch.ElasticsearchStatusException) {
            // Check if the error is due to an expired security token.
            if (err.getCause() != null && err.getCause().getMessage().contains("The security token included"
                    + " in the request is expired")) {
                contextLogger.debug("OPENSEARCH: The security token is expired. Handle the token"
                        + " refresh or re-authentication here.", err);
                return true;
            }
        }
        contextLogger.error("OPENSEARCH: Error other than token expiry", err);
        return false;
    }

    private void bootstrapElasticsearchIndex(org.elasticsearch.client.RestHighLevelClient restHighLevelClient) {
        if (AwsHub.getSkipBootstrapElasticsearchIndex()) {
            contextLogger.info("Bootstrap method getting called with flag value: " + AwsHub
                    .getSkipBootstrapElasticsearchIndex() + " for manifest: " + moduleContext.getManifestId()
                    + "SkipBootstrapElasticsearchIndex");
            return;
        }

        contextLogger.info("Bootstrap method getting called with flag value: " + AwsHub
                .getSkipBootstrapElasticsearchIndex() + " for manifest: " + moduleContext.getManifestId());
        String esEndpoint = ElasticsearchCoreClientFactory.getElasticsearchEndpoint(awsClientConfiguration);
        if (!esEndpoint.equals("disabled")) {
            if (esEndpoint.equals(DEFAULT_ES_ENDPOINT)) { // when running ES in the cloud
                try {
                    String domainName = getDomainName(restHighLevelClient);
                    boolean isUltrawarmAvailable = false;
                    String appName = moduleContext.getApplicationName();
                    // ISM Policy should be pushed by OSM application only to get rid of rate limit issue
                    // from AWS OS. (TL-20497)
                    String podName = System.getenv("POD_NAME");
                    contextLogger.info("bootstrapElasticsearchIndex podName {}", podName);

                    boolean isISMPolicyToBePushed =
                            podName != null && podName.toLowerCase().startsWith("messagebasedbundle");
                    contextLogger.info("bootstrapElasticsearchIndex podName {} & isISMPolicyToBePushed {} ",podName,
                            isISMPolicyToBePushed);
                    if (isISMPolicyToBePushed) {
                        isUltrawarmAvailable = isUltrawarmAvailable(domainName);
                    }
                    Pair<Boolean, Boolean> shouldPushISMPolicyAndUltrawarmEnabled = Pair.of(isISMPolicyToBePushed,
                            isUltrawarmAvailable);
                    contextLogger.info("Creating indices for domain name {} with "
                                    + "shouldPushISMPolicyAndUltrawarmEnabled {}",
                            domainName, shouldPushISMPolicyAndUltrawarmEnabled);
                    ElasticsearchIndexUtils.createIndices(restHighLevelClient, esEndpoint,
                            shouldPushISMPolicyAndUltrawarmEnabled,
                            ((DnpContextRxImpl) dnpContextRx).getRedisClient());
                } catch (ExecutionException | InterruptedException | IOException e) {
                    var errorMessage = "Error thrown when detecting ultrawarm or bootstrapping Elasticsearch indices";
                    contextLogger.error(errorMessage, e);
                    throw new ElasticsearchInitializationException(errorMessage, e);
                }
            } else { // when run Elasticsearch locally
                Pair<Boolean, Boolean> shouldPushISMPolicyAndUltrawarmEnabled = Pair.of(true, false);
                ElasticsearchIndexUtils.createIndexAndAliases(restHighLevelClient, ESIndexTypeEnum.MUTABLE, esEndpoint,
                        shouldPushISMPolicyAndUltrawarmEnabled);
                ElasticsearchIndexUtils.createIndexAndAliases(restHighLevelClient, ESIndexTypeEnum.VECTOR, esEndpoint,
                        shouldPushISMPolicyAndUltrawarmEnabled);
                ElasticsearchIndexUtils.createIndexAndAliases(restHighLevelClient, ESIndexTypeEnum.WRITE_ONCE,
                        esEndpoint, shouldPushISMPolicyAndUltrawarmEnabled);
            }
        }
        AwsHub.setSkipBootstrapElasticsearchIndex(true);
    }

    /**
     * method to get if Ultrawarm is a vailable
     *
     * @param domainName of the es cluster
     * @return clusterGetSettingsResponse
     * @throws ExecutionException   if anything goes wrong
     * @throws InterruptedException if anything goes wrong
     */
    private boolean isUltrawarmAvailable(String domainName) throws ExecutionException, InterruptedException {
        var client = ElasticsearchAsyncClient.builder().build();
        boolean warmEnabled;
        DescribeElasticsearchDomainConfigRequest request = DescribeElasticsearchDomainConfigRequest.builder()
                .domainName(domainName).build();
        var response =
                client.describeElasticsearchDomainConfig(request);
        ElasticsearchDomainConfig domainConfig = response.get().domainConfig();
        warmEnabled = domainConfig.elasticsearchClusterConfig().options().warmEnabled();
        contextLogger.debug("Ultrawarm storage Available:" + warmEnabled);
        return warmEnabled;
    }

    /**
     * method to get domain name from health api
     * @param restHighLevelClient RestHighLevelClient
     * @return String domain name@return String domain name
     * @throws IOException if anything goes wrong
     *
     */
    protected String getDomainName(org.elasticsearch.client.RestHighLevelClient restHighLevelClient)
            throws IOException {
        var response = restHighLevelClient.cluster()
                .health(new ClusterHealthRequest(), RequestOptions.DEFAULT);
        var clusterName = response.getClusterName();
        var domainName = clusterName.contains(":") ? clusterName.split(":")[1] : clusterName;
        contextLogger.debug("Elasticsearch domain name for cluster name:{} is :{}", clusterName, domainName);
        return domainName;
    }
}
