package com.tracelink.dnp.sdk.context.worldview.factory;

import com.google.gson.JsonObject;
import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.api.context.solution.SolutionClient;
import com.tracelink.dnp.api.context.worldview.elasticsearch.ESIndexTypeEnum;
import com.tracelink.dnp.api.context.worldview.rx.ElasticsearchClientRx;
import com.tracelink.dnp.sdk.context.ModuleContext;
import com.tracelink.dnp.sdk.context.worldview.BaseElasticsearchClient;
import com.tracelink.dnp.sdk.context.worldview.common.DnpHeaderData;
import com.tracelink.dnp.sdk.context.worldview.common.WorldviewMetricRegistry;
import com.tracelink.dnp.sdk.context.worldview.rx.ElasticsearchClientRxImpl;
import com.tracelink.dnp.sdk.context.worldview.utils.ElasticsearchUtils;
import com.tracelink.dnp.sdk.context.worldview.utils.WvAccessControls;
import com.tracelink.dnp.sdk.exceptions.ElasticsearchInitializationException;
import com.tracelink.dnp.sdk.redis.RedisClient;
import com.tracelink.dnp.utils.functional.Try;
import com.tracelink.wv.utils.schema.SchemaType;
import io.reactiverse.elasticsearch.client.reactivex.RestHighLevelClient;
import io.reactivex.Single;
import io.vertx.reactivex.core.Vertx;
import org.apache.commons.lang3.tuple.Pair;
import org.elasticsearch.action.admin.cluster.health.ClusterHealthRequest;
import org.elasticsearch.client.RequestOptions;
import software.amazon.awssdk.services.elasticsearch.ElasticsearchAsyncClient;
import software.amazon.awssdk.services.elasticsearch.model.DescribeElasticsearchDomainConfigRequest;
import software.amazon.awssdk.services.elasticsearch.model.ESWarmPartitionInstanceType;
import software.amazon.awssdk.services.elasticsearch.model.ElasticsearchDomainConfig;

import java.io.IOException;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.util.Arrays;
import java.util.concurrent.ExecutionException;

/**
 * Factory class to create rx Elasticsearch client
 */
public class ElasticsearchClientRxFactory extends ClientFactory implements ElasticsearchCoreClientFactory {

    /**
     * Constructor
     *
     * @param contextLogger    logger
     * @param dnpHeaderData    header data
     * @param moduleContext    The module context
     * @param vertx            Vertx instance
     * @param wvAccessControls access control wrapper object
     * @param redisClient      redisClient instance
     * @param solutionClient   solutionClient instance
     */
    public ElasticsearchClientRxFactory(ContextLogger contextLogger,
                                        DnpHeaderData dnpHeaderData,
                                        ModuleContext moduleContext,
                                        Vertx vertx,
                                        WvAccessControls wvAccessControls,
                                        RedisClient redisClient,
                                        SolutionClient solutionClient) {
        super(contextLogger, dnpHeaderData, moduleContext, vertx, wvAccessControls, redisClient, solutionClient);
    }

    /**
     * {@inheritDoc}
     */
    @Override
    public ElasticsearchClientRx createClient() {
        contextLogger.info("Creating es client");
        System.out.println("Sysout creating es client");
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
        String esEndpoint = ElasticsearchCoreClientFactory.getElasticsearchEndpoint(awsClientConfiguration);
        try {
            if (!esEndpoint.equals("disabled")) {
                String domainName = getDomainName(reactiveRestHighLevelClient).blockingGet();
                boolean isUltrawarmAvailable = isUltrawarmAvailable(domainName);
                bootstrapElasticsearchIndex(restHighLevelClient, isUltrawarmAvailable);
            }

        } catch (ExecutionException | InterruptedException | IOException e) {
            var errorMessage = "Error thrown when detecting ultrawarm or bootstrapping Elasticsearch indices";
            contextLogger.error(errorMessage, e);
            throw new ElasticsearchInitializationException(errorMessage, e);
        }

        // validateUltrawarm(reactiveRestHighLevelClient, esEndpoint);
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
                solutionClient);
    }

    /**
     * method to get if Ultrawarm is a vailable
     *
     * @param domainName of the es cluster
     * @return clusterGetSettingsResponse
     * @throws ExecutionException   if anything goes wrong
     * @throws InterruptedException if anything goes wrong
     */
    public boolean isUltrawarmAvailable(String domainName) throws ExecutionException, InterruptedException {
        var client = ElasticsearchAsyncClient.builder().build();
        boolean warmEnabled;
        boolean ultrawarmAvailable = false;
        DescribeElasticsearchDomainConfigRequest request = DescribeElasticsearchDomainConfigRequest.builder()
                .domainName(domainName).build();
        var response =
                client.describeElasticsearchDomainConfig(request);
        ElasticsearchDomainConfig domainConfig = response.get().domainConfig();
        warmEnabled = domainConfig.elasticsearchClusterConfig().options().warmEnabled();
        contextLogger.info("WarmEnabled=>" + warmEnabled);
        if (warmEnabled) {
            ESWarmPartitionInstanceType warmType = domainConfig.elasticsearchClusterConfig().options().warmType();
            if (warmType == ESWarmPartitionInstanceType.ULTRAWARM1_LARGE_ELASTICSEARCH
                    || warmType == ESWarmPartitionInstanceType.ULTRAWARM1_MEDIUM_ELASTICSEARCH) {
                ultrawarmAvailable = true;
            }
        }
        contextLogger.info("Ultrawarm Available:" + ultrawarmAvailable);
        return ultrawarmAvailable;
    }

    /**
     * method to get domain name from health api
     * @param restHighLevelClient RestHighLevelClient
     * @return String domain name@return String domain name
     * @throws IOException if anything goes wrong
     *
     */
    public Single<String> getDomainName(RestHighLevelClient restHighLevelClient) throws IOException {
        contextLogger.info("Getting domain name...");
        return restHighLevelClient.cluster()
                .rxHealthAsync(new ClusterHealthRequest(), RequestOptions.DEFAULT).map(clusterHealthResponse -> {
                    var clusterName = clusterHealthResponse.getClusterName();
                    contextLogger.info("Cluster name:" + clusterName);
                    var domainName = clusterName.contains(":") ? clusterName.split(":")[1] : clusterName;
                    contextLogger.info("Domain name:" + domainName);
                    return domainName;
                });
    }

/***
 * @param restHighLevelClient RestHighLevelClient
 * @param elasticsearchEndpoint String
 * @return true after validation is completed
 *
 */
    public boolean validateUltrawarm(RestHighLevelClient restHighLevelClient,
                                     String elasticsearchEndpoint) {
        contextLogger.info("Validating ultrawarm storage");
        if (elasticsearchEndpoint.equals("disabled")) {
            contextLogger.info("Disabled endpoint, returning false");
            return false;
        }
        boolean ultrawarmAvailable = true;
        boolean ultrawarmValidated = true;
        try {
            String domainName = this.getDomainName(restHighLevelClient).blockingGet();
            contextLogger.info("Domain name for Elasticsearch is : " + domainName);
            ultrawarmAvailable = this.isUltrawarmAvailable(domainName);
            contextLogger.info("Ultrawarm available? :" + ultrawarmAvailable);
        } catch (ExecutionException | InterruptedException | IOException e) {
            e.printStackTrace();
        }
        if (!ultrawarmAvailable) {
            //Create non uw policy
            String filePath = "/elasticsearch/policies";
            String policyFile = BaseElasticsearchClient
                    .getIndexByType(ESIndexTypeEnum.WRITE_ONCE) + "_policy_no_uw" + ".json";
            contextLogger.info("Policyfile: " + policyFile);
            var policyNoUwFile = ElasticsearchUtils.loadFilesInDirectory(filePath, contextLogger)
                    .map(pairList -> pairList
                            .stream()
                            .filter(policy -> policy.getLeft().equals(policyFile))
                            .findFirst()
                            .map(Pair::getRight)
                    ).orElseThrow(ex -> {
                        throw new ElasticsearchInitializationException("Cannot load Elasticsearch policy_no_uw file",
                                ex);
                    }).get();
            contextLogger.info("No ultrawarm policy file:" + policyNoUwFile);
            var policyId = "write_once_policy_no_uw";
            var createPolicyUrl = elasticsearchEndpoint + "_opendistro/_ism/policies/" + policyId;
            var changePolicyUrl = elasticsearchEndpoint + "/_opendistro/_ism/change_policy/write_once*";
            contextLogger.info("Policy removal url: " + createPolicyUrl);
            contextLogger.info("Policy apply url: " + changePolicyUrl);

            var createPolicyRequest = Try.of(() -> HttpRequest.newBuilder()
                            .header("Content-Type", "application/json")
                            .uri(new URI(createPolicyUrl))
                            .PUT(HttpRequest.BodyPublishers.ofString(policyNoUwFile))
                            .build())
                    .orElseThrow(ex -> {
                        throw new ElasticsearchInitializationException(
                                "Cannot delete Elasticsearch policy ", ex);
                    });
            var createPolicyesponse = sendHttpRequest(createPolicyRequest, "Create Policy");

            //Change policy to non uw policy
            if (createPolicyesponse == 200) {
                JsonObject jsonObject = new JsonObject();
                jsonObject.addProperty("policy_id", policyId);
                var changePolicyRequest = Try.of(() -> HttpRequest.newBuilder()
                                .header("Content-Type", "application/json")
                                .uri(new URI(changePolicyUrl))
                                .POST(HttpRequest.BodyPublishers.ofString(jsonObject.getAsString()))
                                .build())
                        .orElseThrow(ex -> {
                            throw new ElasticsearchInitializationException(
                                    "Cannot delete Elasticsearch policy ", ex);
                        });
                var changePolicyResponse = this.sendHttpRequest(changePolicyRequest, "Change Policy");
                if (changePolicyResponse != 200) {
                    ultrawarmValidated = false;
                }
            } else {
                ultrawarmValidated = false;
            }
        }
        contextLogger.info("ultrawarm validated:" + ultrawarmValidated);
        return ultrawarmValidated;
    }

    private Integer sendHttpRequest(HttpRequest httpRequest, String requestDesc) {
        contextLogger.info("Sending http request: " + requestDesc);
        //                    if (httpResponse.statusCode() == 200) {
        //                        return httpResponse;
        //                    } else {
        //                        throw new ElasticsearchInitializationException(String.format(
        //                                "Http request failed:" + requestDesc,
        //                                httpResponse.statusCode(),
        //                                httpResponse.body()));
        //                    }
        return Try.of(() -> HttpClient.newBuilder()
                        .build()
                        .send(httpRequest, HttpResponse.BodyHandlers.ofString()))
                .map(HttpResponse::statusCode)
                .orElseThrow(ex -> {
                    throw new ElasticsearchInitializationException(
                            "Http request failed:" + requestDesc, ex);
                });
    }

}
