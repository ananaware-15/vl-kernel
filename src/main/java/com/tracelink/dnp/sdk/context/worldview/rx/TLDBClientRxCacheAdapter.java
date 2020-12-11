package com.tracelink.dnp.sdk.context.worldview.rx;

import com.tracelink.dnp.sdk.context.worldview.result.WorldviewReadResultEntryImpl;
import com.tracelink.dnp.sdk.context.worldview.result.WorldviewReadResultImpl;
import io.reactivex.Maybe;
import io.reactivex.Single;

import java.util.List;
import java.util.Set;

public interface TLDBClientRxCacheAdapter {
    static TLDBClientRxCacheAdapterImpl.Builder builder() {
        return new TLDBClientRxCacheAdapterImpl.Builder();
    }

    Maybe<List<WorldviewReadResultEntryImpl>> getFromCache(Set<String> ids);

    Single<WorldviewReadResultImpl> putToCache(WorldviewReadResultImpl readResult);
}
