package com.tracelink.dnp.sdk.context.worldview.rx;

import com.tracelink.dnp.api.context.worldview.tldb.result.ReadResult;
import com.tracelink.wvcache.rx.querycache.QueryCacheConfig;
import com.tracelink.wvcache.rx.querycache.QueryLoader;

public abstract class TLDBQueryLoader implements QueryLoader {
    private ReadResult readResult;
    private QueryCacheConfig queryCacheConfig;

    public TLDBQueryLoader(QueryCacheConfig queryCacheConfig) {
        this.queryCacheConfig = queryCacheConfig;
    }

    public void setQueryCacheConfig(QueryCacheConfig qcc) {
        this.queryCacheConfig = qcc;
    }

    @Override
    public QueryCacheConfig getQueryCacheConfig() {
        return queryCacheConfig;
    }

    public ReadResult getReadResult() {
        return this.readResult;
    }

    public TLDBQueryLoader setReadResult(ReadResult readResult) {
        this.readResult = readResult;
        return this;
    }
}
