package com.tracelink.dnp.sdk.context.worldview.rx;

import com.tracelink.dnp.api.context.headers.Headers;
import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.api.context.rx.DnpContextRx;
import com.tracelink.dnp.api.context.worldview.rx.AthenaClientRx;
import com.tracelink.dnp.api.context.worldview.rx.ExtensibleClientRx;
import com.tracelink.dnp.api.context.worldview.rx.DynamoClientRx;
import com.tracelink.dnp.api.context.worldview.rx.ElasticsearchClientRx;
import com.tracelink.dnp.api.context.worldview.rx.GlueClientRx;
import com.tracelink.dnp.api.context.worldview.rx.LakehouseClientRx;
import com.tracelink.dnp.api.context.worldview.rx.MemcachedClientRx;
import com.tracelink.dnp.api.context.worldview.rx.RedisClientRx;
import com.tracelink.dnp.api.context.worldview.rx.RedshiftClientRx;
import com.tracelink.dnp.api.context.worldview.rx.S3ClientRx;
import com.tracelink.dnp.api.context.worldview.rx.TLDBClientRx;
import com.tracelink.dnp.api.context.worldview.rx.TLS3ClientRx;
import com.tracelink.dnp.api.context.worldview.rx.WorldviewClientRx;
import com.tracelink.dnp.sdk.authzclient.token.TLAuthzTokenClient;
import com.tracelink.dnp.sdk.context.ModuleContext;
import com.tracelink.dnp.sdk.circuitbreaker.CircuitBreakerProxy;
import com.tracelink.dnp.sdk.context.worldview.common.DnpHeaderDataAdapter;
import com.tracelink.dnp.sdk.context.worldview.utils.WvAccessControls;
import com.tracelink.dnp.sdk.redis.RedisClient;
import com.tracelink.dnp.utils.JavaProxyUtils;
import com.tracelink.dnp.utils.functional.Try;
import io.vertx.reactivex.core.Vertx;

import java.util.Optional;
import java.util.function.Consumer;
import java.util.function.Supplier;

public class WorldviewClientRxImpl implements WorldviewClientRx {

    private final DnpContextRx dnpContextRx;
    private final ModuleContext moduleContext;
    private final Vertx vertx;
    private final TLAuthzTokenClient tokenClient;
    private final RedisClient redisClientRef;
    private final boolean isLinking;

    private final AthenaClientRx athenaClient;
    private final DynamoClientRx dynamoClient;
    private final ElasticsearchClientRx esClient;
    private final GlueClientRx glueClient;
    private final MemcachedClientRx memcachedClient;
    private final LakehouseClientRx lakehouseClientRx;
    private final RedisClientRx redisClient;
    private final RedshiftClientRx redshiftClient;
    private final S3ClientRx s3Client;
    private final TLDBClientRx tldbClient;
    private final TLS3ClientRx tls3Client;
    private final Consumer<String> changeOwnerId;
    private final Consumer<String> changeContextualOwnerId;
    private final Supplier<S3ClientRxImpl> rawS3Client;

    private WorldviewClientRxImpl(WALRxClientBuilder builder) {
        this.dnpContextRx = builder.dnpContextRx;
        this.moduleContext = builder.moduleContext;
        this.vertx = builder.vertx;
        this.tokenClient = builder.tokenClient;
        this.redisClientRef = builder.redisClientRef;
        this.isLinking = builder.isLinking;

        this.athenaClient = getProxy(builder.athenaClient, AthenaClientRx.class);
        this.dynamoClient = getProxy(builder.dynamoClient, DynamoClientRx.class);
        this.esClient = getProxy(builder.esClient, ElasticsearchClientRx.class);
        this.glueClient = getProxy(builder.glueClient, GlueClientRx.class);
        this.memcachedClient = getProxy(builder.memcachedClient, MemcachedClientRx.class);
        this.redisClient = getProxy(builder.redisClient, RedisClientRx.class);
        this.redshiftClient = getProxy(builder.redshiftClient, RedshiftClientRx.class);
        this.s3Client = getProxy(builder.s3Client, S3ClientRx.class);
        this.tls3Client = getProxy(builder.tls3Client, TLS3ClientRx.class);
        this.tldbClient = getProxy(builder.tldbClient, TLDBClientRx.class);
        this.lakehouseClientRx = getProxy(builder.lakehouseClientRx, LakehouseClientRx.class);

        changeOwnerId = (ownerToBe) -> {
            S3ClientRxImpl s3ClientRxImpl = (S3ClientRxImpl) builder.s3Client;
            s3ClientRxImpl.changeOwnerId(ownerToBe);
        };

        changeContextualOwnerId = (contextualOwnerToBe) -> {
            S3ClientRxImpl s3ClientRxImpl = (S3ClientRxImpl) builder.s3Client;
            s3ClientRxImpl.changeContextualOwnerId(contextualOwnerToBe);
        };

        rawS3Client = () -> (S3ClientRxImpl) builder.s3Client;
    }

    /**
     * Create a new WorldviewClientRxImpl from an existing WorldviewClientRx.
     *
     * @param client  - Existing WorldviewClientRx
     * @param context - New DNP context
     * @param headers - New headers
     * @param logger  - New logger
     */
    private WorldviewClientRxImpl(WorldviewClientRx client,
                                  DnpContextRx context,
                                  Headers headers,
                                  ContextLogger logger) {

        this.dnpContextRx = context;
        this.moduleContext = ((WorldviewClientRxImpl) client).moduleContext;
        this.vertx = ((WorldviewClientRxImpl) client).vertx;
        this.tokenClient = ((WorldviewClientRxImpl) client).tokenClient;
        this.redisClientRef = ((WorldviewClientRxImpl) client).redisClientRef;
        this.isLinking = ((WorldviewClientRxImpl) client).isLinking;

        // These clients don't exist yet so no need to do anything fancy
        this.athenaClient = client.athena();
        this.dynamoClient = client.dynamo();
        this.glueClient = client.glue();
        this.redisClient = client.redis();
        this.redshiftClient = client.redshift();

        // Clone ES client
        ElasticsearchClientRx esClient = getProxyTarget(client.elasticsearch(), ElasticsearchClientRx.class, logger);
        var newEsClient = Try.success(esClient)
                .mapTry(ElasticsearchClientRxImpl.class::cast)
                .map(cl -> cl.clone(context, headers))
                .orElse(esClient);
        this.esClient = getProxy(newEsClient, ElasticsearchClientRx.class);

        // Memcached client can be used as-is
        this.memcachedClient = client.memcached();

        LakehouseClientRx lakehouseClientRxRx = getProxyTarget(client.lakehouse(), LakehouseClientRx.class, logger);
        var newLakehouseClient = Try.success(esClient)
                .mapTry(LakehouseClientRxImpl.class::cast)
                .map(cl -> cl.clone(context))
                .orElse(lakehouseClientRxRx);
        this.lakehouseClientRx = getProxy((LakehouseClientRx) newLakehouseClient, LakehouseClientRx.class);

        // Clone S3 client
        S3ClientRx s3Client = getProxyTarget(client.s3(), S3ClientRx.class, logger);
        var news3Client = Try.success(esClient)
                .mapTry(S3ClientRxImpl.class::cast)
                .map(cl -> cl.clone(context, headers))
                .orElse(s3Client);
        this.s3Client = getProxy(news3Client, S3ClientRx.class);

        // Clone TLDB client
        TLDBClientRx tldbClient = getProxyTarget(client.tldb(), TLDBClientRx.class, logger);
        var newTldbClient = Try.success(esClient)
                .mapTry(TLDBClientRxImpl.class::cast)
                .map(cl -> cl.clone(context))
                .orElse(tldbClient);
        this.tldbClient = getProxy(newTldbClient, TLDBClientRx.class);

        // Clone TLS3 client
        TLS3ClientRx tls3Client = getProxyTarget(client.tls3(), TLS3ClientRx.class, logger);
        var newTls3Client = Try.success(esClient)
                .mapTry(TLS3ClientRxImpl.class::cast)
                .map(cl -> cl.clone(newEsClient, news3Client, headers, logger))
                .orElse(tls3Client);
        this.tls3Client = getProxy(newTls3Client, TLS3ClientRx.class);

        // Setup callbacks
        changeOwnerId = (ownerToBe) -> {
            S3ClientRxImpl s3ClientRxImpl = (S3ClientRxImpl) s3Client;
            s3ClientRxImpl.changeOwnerId(ownerToBe);
        };

        changeContextualOwnerId = (contextualOwnerToBe) -> {
            S3ClientRxImpl s3ClientRxImpl = (S3ClientRxImpl) s3Client;
            s3ClientRxImpl.changeContextualOwnerId(contextualOwnerToBe);
        };

        rawS3Client = () -> (S3ClientRxImpl) s3Client;
    }

    /**
     * Create a new WorldviewClientRx from an existing WorldviewClientRx.
     *
     * @param context - New DNP context
     * @param headers - New headers
     * @param logger  - New logger
     * @return New WorldviewClientRx
     */
    public WorldviewClientRx clone(DnpContextRx context,
                                   Headers headers,
                                   ContextLogger logger) {
        return new WorldviewClientRxImpl(this, context, headers, logger);
    }

    @Override
    public AthenaClientRx athena() {
        return athenaClient;
    }

    @Override
    public DynamoClientRx dynamo() {
        return dynamoClient;
    }

    @Override
    public ElasticsearchClientRx elasticsearch() {
        return esClient;
    }

    @Override
    public LakehouseClientRx lakehouse() {
        return lakehouseClientRx;
    }

    @Override
    public GlueClientRx glue() {
        return glueClient;
    }

    @Override
    public MemcachedClientRx memcached() {
        return memcachedClient;
    }

    @Override
    public RedisClientRx redis() {
        return redisClient;
    }

    @Override
    public RedshiftClientRx redshift() {
        return redshiftClient;
    }

    @Override
    public S3ClientRx s3() {
        return s3Client;
    }

    @Override
    public TLS3ClientRx tls3() {
        return tls3Client;
    }

    @Override
    public TLDBClientRx tldb() {
        return tldbClient;
    }

    /**
     * Gets the extensible client for the provided type.
     *
     * @param type the extensible client type
     * @return the extensible client instance
     */
    @Override
    public ExtensibleClientRx extensible(String type) {
        ExtensibleClientRx extensibleClientRx = new ExtensibleClientRxBuilder()
                .withVertx(vertx)
                .withDnpContextRx(dnpContextRx)
                .withModuleContext(moduleContext)
                .withDnpHeaderData(DnpHeaderDataAdapter.from(dnpContextRx.headers().event()))
                .withContextLogger(dnpContextRx.log())
                .withSolutionClient(dnpContextRx.solution())
                .withRedisClient(redisClientRef)
                .withWvAccessControls(WvAccessControls.create(tokenClient,
                        isLinking,
                        moduleContext.getLinkingOff(),
                        dnpContextRx.log(),
                        false))
                .withType(type)
                .build();
        return getProxy(extensibleClientRx, ExtensibleClientRx.class);
    }

    public void changeOwnerId(String ownerToBe) {
        changeOwnerId.accept(ownerToBe);
    }

    public void changeContextualOwnerId(String contextualOwnerToBe) {
        changeContextualOwnerId.accept(contextualOwnerToBe);
    }

    public S3ClientRxImpl getRawS3Client() {
        return rawS3Client.get();
    }

    private <T> T getProxy(T target, Class<T> interfaceType) {
        String name = interfaceType.getSimpleName().replace("Client", "").toLowerCase();
        return Optional.ofNullable(target)
                .map(trg -> CircuitBreakerProxy.newProxyInstance(trg, interfaceType, "wv." + name))
                .orElse(target);
    }

    private static <T> T getProxyTarget(T target, Class<T> targetClass, ContextLogger logger) {
        return (target == null)
                ? null
                : Try.of(() -> JavaProxyUtils.getProxyTarget(
                        CircuitBreakerProxy.class,
                        "target",
                        target,
                        targetClass))
                .getOrElseGet(ex -> {
                    logger.warn(ex.getMessage(), ex);
                    return target;
                });
    }

    public static WALRxClientBuilder builder() {
        return new WALRxClientBuilder();
    }

    public static final class WALRxClientBuilder {

        private DnpContextRx dnpContextRx;
        private ModuleContext moduleContext;
        private Vertx vertx;
        private TLAuthzTokenClient tokenClient;
        private RedisClient redisClientRef;
        private boolean isLinking;

        private AthenaClientRx athenaClient;
        private DynamoClientRx dynamoClient;
        private ElasticsearchClientRx esClient;
        private GlueClientRx glueClient;
        private MemcachedClientRx memcachedClient;
        private RedisClientRx redisClient;
        private RedshiftClientRx redshiftClient;
        private S3ClientRx s3Client;
        private TLDBClientRx tldbClient;
        private TLS3ClientRx tls3Client;
        private LakehouseClientRx lakehouseClientRx;

        private WALRxClientBuilder() {
        }

        public WALRxClientBuilder withAthena(AthenaClientRx athena) {
            this.athenaClient = athena;
            return this;
        }

        public WALRxClientBuilder withDynamo(DynamoClientRx dynamo) {
            this.dynamoClient = dynamo;
            return this;
        }

        public WALRxClientBuilder withGlue(GlueClientRx glue) {
            this.glueClient = glue;
            return this;
        }

        public WALRxClientBuilder withMemcached(MemcachedClientRx memcached) {
            this.memcachedClient = memcached;
            return this;
        }

        public WALRxClientBuilder withRedis(RedisClientRx redis) {
            this.redisClient = redis;
            return this;
        }

        public WALRxClientBuilder withRedshift(RedshiftClientRx redshift) {
            this.redshiftClient = redshift;
            return this;
        }

        public WALRxClientBuilder withS3(S3ClientRx s3) {
            this.s3Client = s3;
            return this;
        }

        public WALRxClientBuilder withTLS3Client(TLS3ClientRx tls3Client) {
            this.tls3Client = tls3Client;
            return this;
        }

        public WALRxClientBuilder withElasticsearch(ElasticsearchClientRx esClient) {
            this.esClient = esClient;
            return this;
        }

        public WALRxClientBuilder withTLDB(TLDBClientRx tldb) {
            this.tldbClient = tldb;
            return this;
        }

        public WALRxClientBuilder withLakehouse(LakehouseClientRx lakehouseClientRx) {
            this.lakehouseClientRx = lakehouseClientRx;
            return this;
        }

        public WALRxClientBuilder withDnpContextRx(DnpContextRx dnpContextRx) {
            this.dnpContextRx = dnpContextRx;
            return this;
        }

        public WALRxClientBuilder withModuleContext(ModuleContext moduleContext) {
            this.moduleContext = moduleContext;
            return this;
        }

        public WALRxClientBuilder withVertx(Vertx vertx) {
            this.vertx = vertx;
            return this;
        }

        public WALRxClientBuilder withTokenClient(TLAuthzTokenClient tokenClient) {
            this.tokenClient = tokenClient;
            return this;
        }

        public WALRxClientBuilder withRedisClient(RedisClient redisClient) {
            this.redisClientRef = redisClient;
            return this;
        }

        public WALRxClientBuilder withLinking(boolean isLinking) {
            this.isLinking = isLinking;
            return this;
        }

        public WorldviewClientRx build() {
            return new WorldviewClientRxImpl(this);
        }
    }
}
