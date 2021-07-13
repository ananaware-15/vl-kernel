package com.tracelink.dnp.sdk.context.worldview.rx;

import com.tracelink.wvcache.rx.datacache.DataCacheConfig;
import com.tracelink.wvcache.rx.datacache.DataLoader;

public abstract class S3ObjectLoader implements DataLoader {
    private DataCacheConfig dataCacheConfig;

    public S3ObjectLoader(DataCacheConfig dataCacheConfig) {
        this.dataCacheConfig = dataCacheConfig;
    }

    @Override
    public DataCacheConfig getDataCacheConfig() {
        return dataCacheConfig;
    }

}
