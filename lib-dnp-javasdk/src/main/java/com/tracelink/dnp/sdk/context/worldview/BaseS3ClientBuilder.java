package com.tracelink.dnp.sdk.context.worldview;

import com.google.common.collect.Sets;
import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.api.context.solution.SolutionClient;
import com.tracelink.dnp.api.context.worldview.AwsClient;
import com.tracelink.dnp.api.context.worldview.rx.ElasticsearchClientRx;
import com.tracelink.dnp.api.context.worldview.rx.S3ClientRx;
import com.tracelink.dnp.sdk.context.ModuleContext;
import com.tracelink.dnp.sdk.context.worldview.common.DnpHeaderData;
import com.tracelink.dnp.sdk.context.worldview.common.WorldviewMetricRegistry;
import com.tracelink.dnp.sdk.context.worldview.utils.WvAccessControls;
import com.tracelink.dnp.sdk.context.worldview.utils.WvFactGenerationConfig;
import com.tracelink.dnp.sdk.redis.RedisClient;
import io.vertx.reactivex.core.Vertx;
import software.amazon.awssdk.services.s3.S3AsyncClient;
import software.amazon.awssdk.services.s3.S3Client;

import java.util.Set;

/**
 * Base Class for S3ClientBuilder objects.
 *
 * @param <T> the subclass type
 */
public abstract class BaseS3ClientBuilder<T extends BaseS3ClientBuilder<T>> extends BaseClientBuilder<T> {
    //fields specific to S3 Clients
    private WorldviewMetricRegistry worldviewMetricRegistry;
    private S3Client s3Client;
    private S3ClientRx s3ClientRx;
    private ElasticsearchClientRx elasticsearchClientRx;
    private S3AsyncClient s3AsyncClient;
    private WvFactGenerationConfig wvFactGenerationConfig;
    private SolutionClient solutionClient;
    private RedisClient redisClient;
    private static final Set<String> REQUIRED_FIELDS = Sets.newHashSet(
            "worldviewMetricRegistry",
            "s3Client", "s3AsyncClient");

    /**
     * Construct an S3Client builder.
     * These fields are minimally required to create a valid builder instance.
     *
     * @param vertx            the vertx
     * @param moduleContext    the moduleContext
     * @param dnpHeaderData    the dnpHeaderData
     * @param contextLogger    the contextLogger
     * @param wvAccessControls the wvAccessControls
     */
    protected BaseS3ClientBuilder(Vertx vertx,
                                  ModuleContext moduleContext,
                                  DnpHeaderData dnpHeaderData,
                                  ContextLogger contextLogger,
                                  WvAccessControls wvAccessControls) {
        this.vertx = vertx;
        this.contextLogger = contextLogger;
        this.moduleContext = moduleContext;
        this.dnpHeaderData = dnpHeaderData;
        this.wvAccessControls = wvAccessControls;
        this.getRequiredFields().addAll(REQUIRED_FIELDS);
    }

    protected BaseS3ClientBuilder() {
        this.getRequiredFields().addAll(REQUIRED_FIELDS);
    }

    public T withS3Client(S3Client awsS3Client) {
        this.s3Client = awsS3Client;
        return (T) this;
    }

    public T withS3RxClient(S3ClientRx awsS3Client) {
        this.s3ClientRx = awsS3Client;
        return (T) this;
    }

    public T withElasticsearchRxClient(ElasticsearchClientRx elasticsearchClientRx) {
        this.elasticsearchClientRx = elasticsearchClientRx;
        return (T) this;
    }


    public T withS3AsyncClient(S3AsyncClient s3AsyncClient) {
        this.s3AsyncClient = s3AsyncClient;
        return (T) this;
    }

    public T withWorldviewMetricRegistry(WorldviewMetricRegistry worldviewMetricRegistry) {
        this.worldviewMetricRegistry = worldviewMetricRegistry;
        return (T) this;
    }

    public T withWvFactGenerationConfig(WvFactGenerationConfig val) {
        this.wvFactGenerationConfig = val;
        return (T) this;
    }

    public T withSolutionClient(SolutionClient solutionClient) {
        this.solutionClient = solutionClient;
        return (T) this;
    }

    public T withRedisClient(RedisClient redisClient) {
        this.redisClient = redisClient;
        return (T) this;
    }

    public SolutionClient getSolutionClient() {
        return solutionClient;
    }

    public RedisClient getRedisClient() {
        return redisClient;
    }

    public abstract AwsClient build();

    public WorldviewMetricRegistry getWorldviewMetricRegistry() {
        return worldviewMetricRegistry;
    }

    public S3Client getS3Client() {
        return s3Client;
    }

    public S3AsyncClient getS3AsyncClient() {
        return s3AsyncClient;
    }

    public WvFactGenerationConfig getWvFactGenerationConfig() {
        return wvFactGenerationConfig;
    }
}
