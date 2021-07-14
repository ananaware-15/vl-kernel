package com.tracelink.dnp.sdk.context.worldview.rx;

import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.api.context.worldview.rx.MemcachedClientRx;
import com.tracelink.dnp.sdk.context.worldview.CacheInvalidator;
import com.tracelink.dnp.utils.parser.JsonObject;
import io.reactivex.Maybe;

public interface S3ClientRxCacheAdapter {

    static S3ClientRxCacheAdapterImpl.Builder builder() {
        return new S3ClientRxCacheAdapterImpl.Builder();
    }

    WvCacheConfig getWvCacheConfig();

    boolean getGlobalCacheEnabled();

    CacheInvalidator getCacheInvalidator();

    MemcachedClientRx getMemcachedClient();

    Maybe<JsonObject> getWithLoader(String fullKey,
                                    S3ObjectLoader loader,
                                    ContextLogger logger);

}
