package com.tracelink.dnp.sdk.context.worldview.rx;

import com.tracelink.dnp.api.context.worldview.tldb.result.ReadResult;
import com.tracelink.wvcache.rx.datacache.DataCacheConfig;
import com.tracelink.wvcache.rx.datacache.DataLoader;

public abstract class TLDBDataLoader implements DataLoader {
    private ReadResult readResult;
    private DataCacheConfig dataCacheConfig;

    public TLDBDataLoader(DataCacheConfig dataCacheConfig) {
        this.dataCacheConfig = dataCacheConfig;
    }

    public void setDataCacheConfig(DataCacheConfig cec) {
        this.dataCacheConfig = cec;
    }

    @Override
    public DataCacheConfig getDataCacheConfig() {
        return dataCacheConfig;
    }

    public ReadResult getReadResult() {
        return this.readResult;
    }

    public TLDBDataLoader setReadResult(ReadResult readResult) {
        this.readResult = readResult;
        return this;
    }
}
