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
import com.tracelink.dnp.sdk.context.worldview.utils.ElasticsearchIndexUtils;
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
public abstract class ClientFactory implements CoreClientFactory {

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

    protected void bootstrapElasticsearchIndex(org.elasticsearch.client.RestHighLevelClient restHighLevelClient) {
        String esEndpoint = CoreElasticsearchClientFactory.getElasticsearchEndpoint(awsClientConfiguration);
        if (!esEndpoint.equals("disabled")) {
            if (esEndpoint.equals(DEFAULT_ES_ENDPOINT)) {
                ElasticsearchIndexUtils.createIndices(restHighLevelClient, esEndpoint);
            } else {
                ElasticsearchIndexUtils.createIndexAndAliases(restHighLevelClient, ESIndexTypeEnum.MUTABLE);
                ElasticsearchIndexUtils.createIndexAndAliases(restHighLevelClient, ESIndexTypeEnum.WRITE_ONCE);
            }
            ElasticsearchUtils.loadElasticsearchMapping(restHighLevelClient, vertx, dnpHeaderData.getAppName(),
                    contextLogger);
        }
    }
}
