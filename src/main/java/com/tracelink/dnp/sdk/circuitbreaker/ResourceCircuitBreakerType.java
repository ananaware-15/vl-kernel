package com.tracelink.dnp.sdk.circuitbreaker;

import com.tracelink.dnp.adminutils.redis.TLRedisClient;
import com.tracelink.dnp.api.context.worldview.ElasticsearchClient;
import com.tracelink.dnp.api.context.worldview.S3Client;
import com.tracelink.dnp.api.context.worldview.TLDBClient;
import com.tracelink.dnp.api.context.worldview.rx.ElasticsearchClientRx;
import com.tracelink.dnp.api.context.worldview.rx.S3ClientRx;
import com.tracelink.dnp.api.context.worldview.rx.TLDBClientRx;

import java.util.Arrays;
import java.util.Set;
import java.util.stream.Collectors;

public enum ResourceCircuitBreakerType {
    TLDB(TLDBClient.class, TLDBClientRx.class),
    OPA(),
    REDIS(TLRedisClient.class),
    S3(S3Client.class, S3ClientRx.class),
    ELASTICSEARCH(ElasticsearchClient.class, ElasticsearchClientRx.class),
    KAFKA();

    final Set<String> interfaceTypeNames;
    ResourceCircuitBreakerType(Class<?>... interfaceTypes) {
        interfaceTypeNames = Arrays.stream(interfaceTypes).map(Class::getName).collect(Collectors.toSet());
    }

    public Set<String> getInterfaceTypeNames() {
        return interfaceTypeNames;
    }
}
