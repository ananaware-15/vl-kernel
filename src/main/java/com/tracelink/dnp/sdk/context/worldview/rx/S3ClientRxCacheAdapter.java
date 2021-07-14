package com.tracelink.dnp.sdk.context.worldview.rx;

import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.utils.parser.JsonObject;
import io.reactivex.Maybe;

public interface S3ClientRxCacheAdapter extends CacheAdapter {

    static S3ClientRxCacheAdapterImpl.Builder builder() {
        return new S3ClientRxCacheAdapterImpl.Builder();
    }

    boolean getGlobalCacheEnabled();

    Maybe<JsonObject> getWithLoader(String fullKey,
                                    S3ObjectLoader loader,
                                    ContextLogger logger);

}
