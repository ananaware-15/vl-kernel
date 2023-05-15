package com.tracelink.dnp.sdk.context.worldview.factory;

import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.api.context.rx.DnpContextRx;
import com.tracelink.dnp.api.context.solution.SolutionClient;
import com.tracelink.dnp.api.context.transport.rx.MessageClientRx;
import com.tracelink.dnp.api.context.worldview.AwsClient;
import com.tracelink.dnp.api.context.worldview.elasticsearch.ESIndexTypeEnum;
import com.tracelink.dnp.sdk.context.ModuleContext;
import com.tracelink.dnp.sdk.context.worldview.BaseClientBuilder;
import com.tracelink.dnp.sdk.context.worldview.BaseS3ClientBuilder;
import com.tracelink.dnp.sdk.context.worldview.common.AwsHub;
import com.tracelink.dnp.sdk.context.worldview.common.DnpHeaderData;
import com.tracelink.dnp.sdk.context.worldview.utils.AwsClientConfigRegistry;
import com.tracelink.dnp.sdk.context.worldview.utils.AwsClientConfiguration;
import com.tracelink.dnp.sdk.context.worldview.utils.ElasticsearchIndexUtils;
import com.tracelink.dnp.sdk.context.worldview.utils.ElasticsearchUtils;
import com.tracelink.dnp.sdk.context.worldview.utils.WvAccessControls;
import com.tracelink.dnp.sdk.redis.RedisClient;
import io.vertx.reactivex.core.Vertx;

import java.util.concurrent.atomic.AtomicBoolean;

/**
 * Abstract class that specifies common method to create different
 * types of worldview client
 */
public abstract class ClientFactory {

    //externally provided
    protected final ContextLogger contextLogger;
    protected final DnpHeaderData dnpHeaderData;
    protected final ModuleContext moduleContext;
    protected final Vertx vertx;
    protected final WvAccessControls wvAccessControls;
    protected final RedisClient redisClient;
    protected final SolutionClient solutionClient;
    //internally constructed
    protected final AwsClientConfiguration awsClientConfiguration;
    protected final AwsHub awsHub;

    protected ClientFactory(ContextLogger contextLogger,
                            DnpHeaderData dnpHeaderData,
                            ModuleContext moduleContext,
                            Vertx vertx,
                            WvAccessControls wvAccessControls,
                            RedisClient redisClient,
                            DnpContextRx dnpContextRx) {
        this.contextLogger = contextLogger;
        this.dnpHeaderData = dnpHeaderData;
        this.moduleContext = moduleContext;
        this.vertx = vertx;
        this.wvAccessControls = wvAccessControls;
        this.redisClient = redisClient;
        this.solutionClient = dnpContextRx.solution();
        this.awsClientConfiguration = AwsClientConfigRegistry.getConfig(contextLogger, moduleContext);
        this.awsHub = AwsHub.getInstance(vertx, moduleContext, contextLogger);
    }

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

}
