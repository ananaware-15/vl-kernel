package com.tracelink.dnp.sdk.circuitbreaker;

import com.tracelink.dnp.adminutils.redis.TLRedisClient;
import com.tracelink.dnp.api.context.secret.rx.SecretClientRx;
import com.tracelink.dnp.api.context.worldview.ElasticsearchClient;
import com.tracelink.dnp.api.context.worldview.S3Client;
import com.tracelink.dnp.api.context.worldview.TLDBClient;
import com.tracelink.dnp.api.context.worldview.rx.ElasticsearchClientRx;
import com.tracelink.dnp.api.context.worldview.rx.S3ClientRx;
import com.tracelink.dnp.api.context.worldview.rx.TLDBClientRx;
import com.tracelink.dnp.pojos.applicationmanager.deploymentconfigurationtypedefinitionv12.OptOutResourceBreaker;
import com.tracelink.dnp.sdk.authzclient.opa.TLOpaClient;
import com.tracelink.dnp.sdk.mpf.kafka.TLKafkaConsumer;
import com.tracelink.dnp.sdk.mpf.kafka.TLKafkaProducer;
import org.redisson.api.RedissonClient;
import org.redisson.api.RedissonRxClient;

import java.util.Arrays;
import java.util.Set;
import java.util.stream.Collectors;

public enum ResourceCircuitBreakerType {
    TLDB(TLDBClient.class, TLDBClientRx.class),
    OPA(TLOpaClient.class),
    REDIS(TLRedisClient.class, RedissonClient.class, RedissonRxClient.class),
    S3(S3Client.class, S3ClientRx.class),
    ELASTICSEARCH(ElasticsearchClient.class, ElasticsearchClientRx.class),
    KAFKA(TLKafkaProducer.class, TLKafkaConsumer.class),
    VAULT(SecretClientRx.class);

    final Set<String> interfaceTypeNames;
    ResourceCircuitBreakerType(Class<?>... interfaceTypes) {
        interfaceTypeNames = Arrays.stream(interfaceTypes).map(Class::getName).collect(Collectors.toSet());
    }

    public Set<String> getInterfaceTypeNames() {
        return interfaceTypeNames;
    }

    /**
     * Convert from OptOutResourceBreaker type to ResourceCircuitBreakerType type.
     *
     * @param optOutResourceBreaker - OptOutResourceBreaker
     * @return ResourceCircuitBreakerType, or null if not found
     */
    public static ResourceCircuitBreakerType fromOptOutResourceBreaker(OptOutResourceBreaker optOutResourceBreaker) {
        return Arrays.stream(ResourceCircuitBreakerType.values())
                .filter(type -> type.name().equalsIgnoreCase(optOutResourceBreaker.value()))
                .findFirst()
                .orElse(null);
    }
}
