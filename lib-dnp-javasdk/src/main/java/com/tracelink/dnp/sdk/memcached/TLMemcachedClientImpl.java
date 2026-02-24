/*
 * Copyright (C) 2026. TraceLink Inc.
 * All rights reserved.
 * www.tracelink.com
 */

package com.tracelink.dnp.sdk.memcached;

import com.tracelink.dnp.adminutils.memcached.TLMemcachedClient;
import com.tracelink.dnp.adminutils.memcached.TLMemcachedClientConfig;
import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.sdk.logging.DnpLoggerFactory;
import com.tracelink.wvcache.CacheConfiguration;
import com.tracelink.wvcache.ServerAddressLoader;
import com.tracelink.wvcache.WVCacheConfigurationSettings;
import io.reactivex.Maybe;
import io.reactivex.Observable;
import io.reactivex.Single;
import net.spy.memcached.ClientMode;
import net.spy.memcached.ConnectionFactoryBuilder;
import net.spy.memcached.FailureMode;
import net.spy.memcached.MemcachedClient;
import net.spy.memcached.metrics.MetricType;
import org.apache.commons.collections4.CollectionUtils;

import java.io.IOException;
import java.net.InetSocketAddress;
import java.util.ArrayList;
import java.util.List;
import java.util.Optional;
import java.util.stream.Collectors;

import static com.tracelink.wvcache.WVCacheCompartment.WVDataStoreType.MEMCACHED;
import static com.tracelink.wvcache.utils.MemCachedEnvironment.getMemCachedServerAddress;

/**
 * Admin memcached client wrapper.
 *
 * @author Alex Stucki created on 13FEB2026
 */
public class TLMemcachedClientImpl implements TLMemcachedClient {

    private static final String EVENT_NAME = "memcached-api";
    private static final String PROMETHEUS_OWNER_ID = "00000000-0000-0000-0000-000000000000";
    public static final String GENERAL_EC_MEMCACHE = "general-ec-memcache";
    private MemcachedClient client;
    private final TLMemcachedClientConfig config;
    private final ContextLogger logger;

    TLMemcachedClientImpl(TLMemcachedClientConfig config) {
        this.config = config;
        this.logger = DnpLoggerFactory.builder()
                .withDataspace(config.getDataspace())
                .withEventName(EVENT_NAME)
                .withOwnerId(PROMETHEUS_OWNER_ID)
                .createLogger(TLMemcachedClient.class);
    }

    /**
     * Initialize the client.
     *
     * @return Single of the client wrapper
     */
    protected Single<TLMemcachedClientImpl> init() {
        return Single.fromCallable(this::getServiceAddressLoader)
                .flatMap(serverAddressLoader -> serverAddressLoader.getServerAddresses().toSingle())
                .flatMap(serverAddresses -> Observable.fromIterable(serverAddresses)
                        .map(addr -> {
                            logger.info("TLMemcachedClient server address: {}", addr);
                            return new InetSocketAddress(addr.getHostname(), addr.getPort());
                        }).toList())
                .map(addrs -> {
                    if (CollectionUtils.isEmpty(addrs)) {
                        throw new IllegalStateException("No configured cache server addresses were found");
                    }

                    if (addrs.size() == 1
                            && addrs.get(0).getHostName().contains(GENERAL_EC_MEMCACHE)) {
                        client = getDynamicClient(addrs);
                    } else {
                        client = getStaticClient(addrs);
                    }
                    return this;
                });
    }

    private MemcachedClient getStaticClient(List<InetSocketAddress> addrs) throws IOException {
        List<String> hosts = addrs.stream()
                .map(InetSocketAddress::getHostName)
                .collect(Collectors.toList());
        logger.debug("creating TLMemcachedClient w/ ClientMode.Dynamic=false for addresses "
                + "[ " + String.join(", ", hosts) + " ]");
        return new MemcachedClient(addrs);
    }

    private MemcachedClient getDynamicClient(List<InetSocketAddress> addrs) throws IOException {
        logger.info("creating TLMemcachedClient w/ ClientMode.Dynamic=true for address "
                + addrs.get(0).getHostName() + ":" + addrs.get(0).getPort());
        WVCacheConfigurationSettings wvConfig = WVCacheConfigurationSettings.ofWVDataStore(MEMCACHED)
                .setAppName(config.getAppName())
                .setDataspace(config.getDataspace())
                .setEnvName(config.getEnvironment())
                .build();
        CacheConfiguration cacheConfiguration = new CacheConfiguration();
        cacheConfiguration.setCacheT5(wvConfig.getTtlMax());
        cacheConfiguration.setCacheT6(wvConfig.getTtlMax());
        cacheConfiguration.setCacheT7(wvConfig.getTtlMax());

        ConnectionFactoryBuilder builder = new ConnectionFactoryBuilder();
        Optional.ofNullable(cacheConfiguration.getConnProtocol())
                .map(p -> ConnectionFactoryBuilder.Protocol.valueOf(p.toString()))
                .ifPresent(builder::setProtocol);
        Optional.ofNullable(cacheConfiguration.getConnFailureMode())
                .map(p -> FailureMode.valueOf(p.toString()))
                .ifPresent(builder::setFailureMode);
        Optional.ofNullable(cacheConfiguration.getConnEnableMetrics())
                .map(p -> MetricType.valueOf(p.toString()))
                .ifPresent(builder::setEnableMetrics);
        Optional.ofNullable(cacheConfiguration.getConnOpQueueMaxBlockTime())
                .ifPresent(builder::setOpQueueMaxBlockTime);
        Optional.ofNullable(cacheConfiguration.getConnOpTimeout()).ifPresent(builder::setOpTimeout);
        Optional.ofNullable(cacheConfiguration.getConnReadBufferSize())
                .ifPresent(builder::setReadBufferSize);
        Optional.ofNullable(cacheConfiguration.getConnMaxReconnectDelay())
                .ifPresent(builder::setMaxReconnectDelay);
        Optional.ofNullable(cacheConfiguration.getConnTimeoutExceptionThreshold())
                .ifPresent(builder::setTimeoutExceptionThreshold);
        Optional.ofNullable(cacheConfiguration.getConnAuthWaitTime()).ifPresent(builder::setAuthWaitTime);
        builder.setClientMode(ClientMode.Dynamic);
        return new MemcachedClient(builder.build(), addrs);
    }

    private ServerAddressLoader getServiceAddressLoader() {
        return new ServerAddressLoader() {
            @Override
            public List<String> loadServerAddresses() {
                List<String> serverAddressList = new ArrayList<>();
                serverAddressList.add(getMemCachedServerAddress(logger));
                return serverAddressList;
            }
        };
    }

    @Override
    public Maybe<String> get(String key) {
        logger.debug(() -> "GET: " + key);
        return Maybe.fromFuture(client.asyncGet(key))
                .map(String::valueOf);
    }

    @Override
    public Single<Boolean> set(String key, String value, int expiryInSeconds) {
        logger.debug(() -> "SET: " + key + " value: " + value + " ttl: " + expiryInSeconds);
        return Single.fromFuture(client.set(key, expiryInSeconds, value));
    }

    @Override
    public Single<Boolean> delete(String key) {
        logger.debug(() -> "DELETE: " + key);
        return Single.fromFuture(client.delete(key));
    }
}
