package com.tracelink.dnp.sdk.context.worldview;

import com.tracelink.dnp.api.context.worldview.AthenaClient;
import com.tracelink.dnp.api.context.worldview.DynamoClient;
import com.tracelink.dnp.api.context.worldview.ElasticsearchClient;
import com.tracelink.dnp.api.context.worldview.GlueClient;
import com.tracelink.dnp.api.context.worldview.MemcachedClient;
import com.tracelink.dnp.api.context.worldview.RedisClient;
import com.tracelink.dnp.api.context.worldview.RedshiftClient;
import com.tracelink.dnp.api.context.worldview.S3Client;
import com.tracelink.dnp.api.context.worldview.TLDBClient;
import com.tracelink.dnp.api.context.worldview.WorldviewClient;
import com.tracelink.dnp.sdk.circuitbreaker.CircuitBreakerProxy;

import java.util.Optional;

public class WorldviewClientImpl implements WorldviewClient {

    private final AthenaClient athenaClient;
    private final DynamoClient dynamoClient;
    private final ElasticsearchClient esClient;
    private final GlueClient glueClient;
    private final MemcachedClient memcachedClient;
    private final RedisClient redisClient;
    private final RedshiftClient redshiftClient;
    private final S3Client s3Client;
    private final TLDBClient tldbClient;

    private WorldviewClientImpl(WALClientBuilder builder) {
        this.athenaClient = getProxy(builder.athenaClient, AthenaClient.class);
        this.dynamoClient = getProxy(builder.dynamoClient, DynamoClient.class);
        this.esClient = getProxy(builder.esClient, ElasticsearchClient.class);
        this.glueClient = getProxy(builder.glueClient, GlueClient.class);
        this.memcachedClient = getProxy(builder.memcachedClient, MemcachedClient.class);
        this.redisClient = getProxy(builder.redisClient, RedisClient.class);
        this.redshiftClient = getProxy(builder.redshiftClient, RedshiftClient.class);
        this.s3Client = getProxy(builder.s3Client, S3Client.class);
        this.tldbClient = getProxy(builder.tldbClient, TLDBClient.class);
    }

    @Override
    public AthenaClient athena() {
        return athenaClient;
    }

    @Override
    public DynamoClient dynamo() {
        return dynamoClient;
    }

    @Override
    public ElasticsearchClient elasticsearch() {
        return esClient;
    }

    @Override
    public GlueClient glue() {
        return glueClient;
    }

    @Override
    public MemcachedClient memcached() {
        return memcachedClient;
    }

    @Override
    public RedisClient redis() {
        return redisClient;
    }

    @Override
    public RedshiftClient redshift() {
        return redshiftClient;
    }

    @Override
    public S3Client s3() {
        return s3Client;
    }

    @Override
    public TLDBClient tldb() {
        return tldbClient;
    }

    private <T> T getProxy(T target, Class<T> interfaceType) {
        String name = interfaceType.getSimpleName().replace("Client", "").toLowerCase();
        return Optional.ofNullable(target)
                .map(trg -> CircuitBreakerProxy.newProxyInstance(trg, interfaceType, "wv." + name))
                .orElse(target);
    }

    public static WALClientBuilder builder() {
        return new WALClientBuilder();
    }

    public static final class WALClientBuilder {

        private AthenaClient athenaClient;
        private DynamoClient dynamoClient;
        private ElasticsearchClient esClient;
        private GlueClient glueClient;
        private MemcachedClient memcachedClient;
        private RedisClient redisClient;
        private RedshiftClient redshiftClient;
        private S3Client s3Client;
        private TLDBClient tldbClient;

        private WALClientBuilder() {
        }

        public WALClientBuilder withAthena(AthenaClient athena) {
            this.athenaClient = athena;
            return this;
        }

        public WALClientBuilder withDynamo(DynamoClient dynamo) {
            this.dynamoClient = dynamo;
            return this;
        }

        public WALClientBuilder withElasticsearch(ElasticsearchClient elasticsearch) {
            this.esClient = elasticsearch;
            return this;
        }

        public WALClientBuilder withGlue(GlueClient glue) {
            this.glueClient = glue;
            return this;
        }

        public WALClientBuilder withMemcached(MemcachedClient memcached) {
            this.memcachedClient = memcached;
            return this;
        }

        public WALClientBuilder withRedis(RedisClient redis) {
            this.redisClient = redis;
            return this;
        }

        public WALClientBuilder withRedshift(RedshiftClient redshift) {
            this.redshiftClient = redshift;
            return this;
        }

        public WALClientBuilder withS3(S3Client s3) {
            this.s3Client = s3;
            return this;
        }

        public WALClientBuilder withTLDB(TLDBClient tldb) {
            this.tldbClient = tldb;
            return this;
        }

        public MemcachedClient getMemcachedClient() {
            return this.memcachedClient;
        }

        public WorldviewClient build() {
            return new WorldviewClientImpl(this);
        }
    }
}
