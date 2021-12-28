package com.tracelink.dnp.sdk.context.worldview.rx;

import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.api.context.worldview.rx.MemcachedClientRx;
import com.tracelink.dnp.api.exceptions.NotFoundException;
import com.tracelink.dnp.sdk.authzclient.token.TLAuthzTokenClient;
import com.tracelink.dnp.sdk.context.worldview.CacheInvalidator;
import com.tracelink.dnp.sdk.context.worldview.common.DnpHeaderData;
import com.tracelink.dnp.utils.parser.JsonObject;
import io.reactivex.Maybe;
import io.reactivex.Single;

import java.util.Set;

public interface S3ClientRxCacheAdapter extends CacheAdapter {

    static S3ClientRxCacheAdapterImpl.Builder builder() {
        return new S3ClientRxCacheAdapterImpl.Builder();
    }

    boolean getGlobalCacheEnabled();

    CacheInvalidator getCacheInvalidator();

    MemcachedClientRx getMemcachedClient();

    Maybe<JsonObject> getWithLoader(String fullKey, S3ObjectLoader loader, ContextLogger logger, DnpHeaderData headers,
                                    Boolean isLinkingOn, Set<String> linkingOffObjectTypes, Boolean isUpdate,
                                    TLAuthzTokenClient authzTokenClient);

}
