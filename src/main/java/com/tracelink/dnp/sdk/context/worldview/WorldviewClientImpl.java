package com.tracelink.dnp.sdk.context.worldview;

import com.google.common.collect.Maps;
import com.tracelink.dnp.api.context.worldview.AthenaClient;
import com.tracelink.dnp.api.context.worldview.DynamoClient;
import com.tracelink.dnp.api.context.worldview.ElasticSearchClient;
import com.tracelink.dnp.api.context.worldview.GlueClient;
import com.tracelink.dnp.api.context.worldview.MemcachedClient;
import com.tracelink.dnp.api.context.worldview.RedisClient;
import com.tracelink.dnp.api.context.worldview.RedshiftClient;
import com.tracelink.dnp.api.context.worldview.S3Client;
import com.tracelink.dnp.api.context.worldview.TLDBClient;
import com.tracelink.dnp.api.context.worldview.WorldviewClient;
import com.tracelink.dnp.api.context.worldview.rx.ElasticSearchClientRx;
import com.tracelink.dnp.api.exceptions.InternalServerErrorException;
import com.tracelink.dnp.sdk.context.worldview.rx.WorldviewClientRxImpl;
import software.amazon.awssdk.regions.Region;

import java.util.Map;

public class WorldviewClientImpl implements WorldviewClient {

    private final AthenaClient athenaClient;
    private final DynamoClient dynamoClient;
    private final ElasticSearchClient esClient;
    private final GlueClient glueClient;
    private final MemcachedClient memcachedClient;
    private final RedisClient redisClient;
    private final RedshiftClient redshiftClient;
    private final S3Client s3Client;
    private final TLDBClient tldbClient;


    private WorldviewClientImpl(WALClientBuilder builder) {

        this.athenaClient = builder.athenaClient;
        this.dynamoClient = builder.dynamoClient;
        this.esClient = builder.esClient;
        this.glueClient = builder.glueClient;
        this.memcachedClient = builder.memcachedClient;
        this.redisClient = builder.redisClient;
        this.redshiftClient = builder.redshiftClient;
        this.s3Client = builder.s3Client;
        this.tldbClient = builder.tldbClient;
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
    public ElasticSearchClient elasticsearch() {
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

    public static WALClientBuilder builder() {
        return new WALClientBuilder();
    }

    public static final class WALClientBuilder {

        private AthenaClient athenaClient;
        private DynamoClient dynamoClient;
        private ElasticSearchClient esClient;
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

        public WALClientBuilder withElasticSearch(ElasticSearchClient elasticSearch) {
            this.esClient = elasticSearch;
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

        public WALClientBuilder withElasticsearch(ElasticSearchClient esClient) {
            this.esClient = esClient;
            return this;
        }

        public WALClientBuilder withTLDB(TLDBClient tldb) {
            this.tldbClient = tldb;
            return this;
        }

        public WorldviewClient build() {
            return new WorldviewClientImpl(this);
        }
    }
}
