package com.tracelink.dnp.sdk.context.worldview.rx;

import com.tracelink.wvcache.rx.datacache.DataCacheConfig;
import com.tracelink.wvcache.rx.datacache.DataLoader;

public abstract class S3ObjectLoader implements DataLoader {
    private DataCacheConfig dataCacheConfig;
    private Boolean isAccessControlsEnabled;

    public S3ObjectLoader(DataCacheConfig dataCacheConfig, boolean isAccessControlsEnabled) {
        this.dataCacheConfig = dataCacheConfig;
        this.isAccessControlsEnabled = isAccessControlsEnabled;
    }

    @Override
    public DataCacheConfig getDataCacheConfig() {
        return dataCacheConfig;
    }

    @Override
    public Boolean isAccessControlsEnabled() {
        return isAccessControlsEnabled;
    }
}
