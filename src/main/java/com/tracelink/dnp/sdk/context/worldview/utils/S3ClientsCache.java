package com.tracelink.dnp.sdk.context.worldview.utils;

import com.google.common.cache.Cache;
import com.tracelink.dnp.api.context.worldview.AwsClient;
import com.tracelink.dnp.api.context.worldview.S3Client;
import com.tracelink.dnp.api.context.worldview.rx.S3ClientRx;
import com.tracelink.dnp.sdk.cache.TLCache;
import com.tracelink.dnp.sdk.exceptions.InvalidAwsClientException;
import software.amazon.awssdk.regions.Region;

import java.util.HashMap;
import java.util.Map;
import java.util.concurrent.TimeUnit;

public class S3ClientsCache implements TLCache {

    public enum ClientType {
        S3, S3_RX
    }

    private static S3ClientsCache instance;

    private Map<ClientType, Cache> clientsCache = new HashMap<>();

    private S3ClientsCache() {
    }

    public static S3ClientsCache getInstance() {
        if (instance == null) {
            instance = new S3ClientsCache();
        }
        return instance;
    }

    /**
     * Get S3Clients cacheMap
     *
     * @return Cache<String, S3Client>
     */
    private Cache<String, S3Client> getS3ClientsCache() {
        if (!clientsCache.containsKey(ClientType.S3)) {
            Cache<String, S3Client> s3Clients = getCache(100, 60, TimeUnit.MINUTES);
            clientsCache.put(ClientType.S3, s3Clients);
        }
        return clientsCache.get(ClientType.S3);
    }

    /**
     * Get S3RxClients cacheMap
     *
     * @return Cache<String, S3ClientRx>
     */
    private Cache<String, S3ClientRx> getS3RxClientsCache() {
        if (!clientsCache.containsKey(ClientType.S3_RX)) {
            Cache<String, S3ClientRx> s3RxClients = getCache(100, 60, TimeUnit.MINUTES);
            clientsCache.put(ClientType.S3_RX, s3RxClients);
        }
        return clientsCache.get(ClientType.S3_RX);
    }

    /**
     * Put S3Client to map
     *
     * @param type      Client type
     * @param key       Client key
     * @param awsClient Client instance
     */
    public void putClient(ClientType type, String key, AwsClient awsClient) throws InvalidAwsClientException {

        // mapKey -> type + key
        String mapKey = type.name() + key;

        if (type == ClientType.S3) {
            S3Client s3Client = (S3Client) awsClient;
            getS3ClientsCache().put(mapKey, s3Client);
        } else if (type == ClientType.S3_RX) {
            S3ClientRx s3RxClient = (S3ClientRx) awsClient;
            getS3RxClientsCache().put(mapKey, s3RxClient);
        } else {
            throw new InvalidAwsClientException("Expecting " + ClientType.S3.name() + " or " + ClientType.S3_RX + ", but got " + type.name());
        }
    }

    /**
     * Get S3Client from map
     *
     * @param type client type - S3Client or S3ClientRx
     * @param key  client key
     * @return AwsClient instance
     */
    public AwsClient getClient(ClientType type, String key) throws InvalidAwsClientException {
        String mapKey = type.name() + key;

        if (type == ClientType.S3) {
            return getS3ClientsCache().getIfPresent(mapKey);
        } else if (type == ClientType.S3_RX) {
            return getS3RxClientsCache().getIfPresent(mapKey);
        } else {
            throw new InvalidAwsClientException("Expecting " + ClientType.S3.name() + " or " + ClientType.S3_RX + ", but got " + type.name());
        }
    }

    // TODO
    public void evictClientByRegion(Region region) {
    }

    // TODO
    public void evictClientByApp(String appName) {
    }

    // TODO
    public void evictClientByType(ClientType type) {
    }

    // TODO
    private void evict(String value, int index) {
    }
}


