package com.tracelink.dnp.sdk.context.worldview;

import com.google.common.cache.Cache;
import com.tracelink.dnp.api.context.worldview.AwsClient;
import com.tracelink.dnp.sdk.cache.TLCache;
import com.tracelink.dnp.sdk.utils.ReactiveTypeFlag;
import software.amazon.awssdk.regions.Region;

import java.util.Set;
import java.util.concurrent.TimeUnit;

public class S3ClientsCache implements TLCache {

    private static Cache<String, AwsClient> s3clients;
    private static final S3ClientsCache INSTANCE = new S3ClientsCache();

    private S3ClientsCache() {

        s3clients = getCache(100, 60, TimeUnit.MINUTES);
    }

    public static S3ClientsCache getInstance() {
        return INSTANCE;
    }

    //TODO Change "cacheKey" to its components (Region::Dataspace)
    // This was previously constructed by the S3ClientFactory, which was removed.
    public AwsClient getClient(String cacheKey) {
        return s3clients.getIfPresent(cacheKey);
    }

    //TODO Change "cacheKey" to its components (Region::Dataspace)
    // This was previously constructed by the S3ClientFactory, which was removed.
    public void putClient(String cacheKey, AwsClient awsClient) {
        s3clients.put(cacheKey, awsClient);
    }

    public void evictClientByRegion(Region region) {
        evict(String.valueOf(region), 0);
    }

    public void evictClientByApp(String appName) {
        evict(appName, 1);
    }

    public void evictClientByType(ReactiveTypeFlag type) {
        evict(String.valueOf(type), 2);
    }

    private void evict(String value, int index) {
        Set<String> keys = s3clients.asMap().keySet();
        for (String key : keys) {
            if (key.split("::")[index].equalsIgnoreCase(value)) {
                s3clients.invalidate(key);
            }
        }
    }
}
