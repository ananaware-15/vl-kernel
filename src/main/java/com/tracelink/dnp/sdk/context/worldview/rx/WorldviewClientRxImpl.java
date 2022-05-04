package com.tracelink.dnp.sdk.context.worldview.rx;

import com.tracelink.dnp.api.context.worldview.rx.AthenaClientRx;
import com.tracelink.dnp.api.context.worldview.rx.DynamoClientRx;
import com.tracelink.dnp.api.context.worldview.rx.ElasticsearchClientRx;
import com.tracelink.dnp.api.context.worldview.rx.GlueClientRx;
import com.tracelink.dnp.api.context.worldview.rx.MemcachedClientRx;
import com.tracelink.dnp.api.context.worldview.rx.RedisClientRx;
import com.tracelink.dnp.api.context.worldview.rx.RedshiftClientRx;
import com.tracelink.dnp.api.context.worldview.rx.S3ClientRx;
import com.tracelink.dnp.api.context.worldview.rx.TLDBClientRx;
import com.tracelink.dnp.api.context.worldview.rx.WorldviewClientRx;
import com.tracelink.dnp.sdk.circuitbreaker.CircuitBreakerProxy;
import com.tracelink.dnp.sdk.context.ModuleContext;

import java.util.Optional;

public class WorldviewClientRxImpl implements WorldviewClientRx {

    private final AthenaClientRx athenaClient;
    private final DynamoClientRx dynamoClient;
    private final ElasticsearchClientRx esClient;
    private final GlueClientRx glueClient;
    private final MemcachedClientRx memcachedClient;
    private final RedisClientRx redisClient;
    private final RedshiftClientRx redshiftClient;
    private final S3ClientRx s3Client;
    private final TLDBClientRx tldbClient;

    private WorldviewClientRxImpl(WALRxClientBuilder builder) {
        this.athenaClient = getProxy(builder.athenaClient, AthenaClientRx.class, builder.moduleContext);
        this.dynamoClient = builder.dynamoClient;
        this.esClient = builder.esClient;
        this.glueClient = builder.glueClient;
        this.memcachedClient = builder.memcachedClient;
        this.redisClient = builder.redisClient;
        this.redshiftClient = builder.redshiftClient;
        this.s3Client = builder.s3Client;
        this.tldbClient = getProxy(builder.tldbClient, TLDBClientRx.class, builder.moduleContext);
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
    public TLDBClientRx tldb() {
        return tldbClient;
    }

    private <T> T getProxy(T target, Class<T> interfaceType, ModuleContext moduleContext) {
        return Optional.ofNullable(target)
                .map(trg -> CircuitBreakerProxy.newProxyInstance(trg, interfaceType, moduleContext))
                .orElse(target);
    }

    public static WALRxClientBuilder builder(ModuleContext moduleContext) {
        return new WALRxClientBuilder(moduleContext);
    }

    public static final class WALRxClientBuilder {

        private final ModuleContext moduleContext;
        private AthenaClientRx athenaClient;
        private DynamoClientRx dynamoClient;
        private ElasticsearchClientRx esClient;
        private GlueClientRx glueClient;
        private MemcachedClientRx memcachedClient;
        private RedisClientRx redisClient;
        private RedshiftClientRx redshiftClient;
        private S3ClientRx s3Client;
        private TLDBClientRx tldbClient;

        private WALRxClientBuilder(ModuleContext moduleContext) {
            this.moduleContext = moduleContext;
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

        public WALRxClientBuilder withElasticsearch(ElasticsearchClientRx esClient) {
            this.esClient = esClient;
            return this;
        }

        public WALRxClientBuilder withTLDB(TLDBClientRx tldb) {
            this.tldbClient = tldb;
            return this;
        }

        public WorldviewClientRx build() {
            return new WorldviewClientRxImpl(this);
        }
    }
}
