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
import io.vertx.reactivex.core.Vertx;
import org.apache.commons.lang3.tuple.Pair;
import org.elasticsearch.action.admin.cluster.health.ClusterHealthRequest;
import org.elasticsearch.action.admin.cluster.health.ClusterHealthResponse;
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

        bootstrapElasticsearchIndex(restHighLevelClient);
        validateUltrawarm(restHighLevelClient, esEndpoint);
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
        boolean ultrawarmAvailable = true;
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
        } else {
            ultrawarmAvailable = false;
        }
        contextLogger.info("Ultrawarm Available:" + ultrawarmAvailable);
        return ultrawarmAvailable;
    }

    /**
     * method to get domain name from health api
     *
     * @return String domain name
     */
    public String getDomainName(org.elasticsearch.client.RestHighLevelClient restHighLevelClient) throws IOException {
        ClusterHealthResponse healthCheckResponse = restHighLevelClient.cluster()
                .health(new ClusterHealthRequest(), RequestOptions.DEFAULT);
        var domainName = healthCheckResponse.getClusterName().split(":")[1];
        contextLogger.info("Domain name:" + domainName);
        return domainName;
    }


    private void validateUltrawarm(org.elasticsearch.client.RestHighLevelClient restHighLevelClient,
                                   String elasticsearchEndpoint) {
        boolean ultrawarmAvailable = true;
        try {
            String domainName = getDomainName(restHighLevelClient);
            ultrawarmAvailable = isUltrawarmAvailable(domainName);
        } catch (ExecutionException | InterruptedException | IOException e) {
            e.printStackTrace();
        }
        if (!ultrawarmAvailable) {
            //Create non uw policy
            String filePath = "/elasticsearch/policies";
            String policyFile = BaseElasticsearchClient
                    .getIndexByType(ESIndexTypeEnum.WRITE_ONCE) + "_policy_no_uw" + ".json";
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
            var createPolicyesponse = Try.of(() -> HttpClient.newBuilder()
                            .build()
                            .send(createPolicyRequest, HttpResponse.BodyHandlers.ofString()))
                    .map(httpResponse -> {
                        if (httpResponse.statusCode() / 100 == 2) {
                            return httpResponse;
                        } else {
                            throw new ElasticsearchInitializationException(String.format(
                                    "Cannot remove Elasticsearch uw policy: Http Code %s: %s",
                                    httpResponse.statusCode(),
                                    httpResponse.body()));
                        }
                    })
                    .orElseThrow(ex -> {
                        throw new ElasticsearchInitializationException(
                                "Cannot remove Elasticsearch uw policy", ex);
                    });

            //Change policy to non uw policy
            if (createPolicyesponse.statusCode() == 200) {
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
                Try.of(() -> HttpClient.newBuilder()
                                .build()
                                .send(changePolicyRequest, HttpResponse.BodyHandlers.ofString()))
                        .map(httpResponse -> {
                            if (httpResponse.statusCode() / 100 == 2) {
                                return httpResponse;
                            } else {
                                throw new ElasticsearchInitializationException(String.format(
                                        "Cannot remove Elasticsearch uw policy: Http Code %s: %s",
                                        httpResponse.statusCode(),
                                        httpResponse.body()));
                            }
                        })
                        .orElseThrow(ex -> {
                            throw new ElasticsearchInitializationException(
                                    "Cannot remove Elasticsearch uw policy", ex);
                        });
            }
        }
    }

}
