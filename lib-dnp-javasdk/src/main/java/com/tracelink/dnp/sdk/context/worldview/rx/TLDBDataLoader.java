package com.tracelink.dnp.sdk.context.worldview.rx;

import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.api.context.worldview.tldb.result.ReadResult;
import com.tracelink.dnp.sdk.context.worldview.result.WorldviewReadResultEntryImpl;
import com.tracelink.wvcache.rx.datacache.CacheMarker;
import com.tracelink.wvcache.rx.datacache.CategorizedMemCacheEntries;
import com.tracelink.wvcache.rx.datacache.DataCacheConfig;
import com.tracelink.wvcache.rx.datacache.DataLoader;
import com.tracelink.wvcache.rx.impl.MemCacheObject;
import com.tracelink.wvcache.rx.impl.TLDBCacheMarker;
import io.vertx.core.json.Json;

import java.util.Map;

import static com.tracelink.wvcache.rx.impl.MemCacheObject.OBJFLAG_NOT_FND;
import static com.tracelink.wvcache.rx.impl.MemCacheObject.OBJFLAG_VAL_SET;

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

    @Override
    public CategorizedMemCacheEntries handleEntriesFromMemCacheRx(Map<String, MemCacheObject> fromMemCacheRx) {
        CategorizedMemCacheEntries entries = new CategorizedMemCacheEntriesTLDBImpl(fromMemCacheRx);
        return entries;
    }

    @Override
    public boolean shouldUpdateCache(String key, String value, int valueType, Map<String, CacheMarker> markers,
                                     ContextLogger logger) {
        // If the entry is not a marker, we should update it.
        if (!markers.containsKey(key)) {
            return true;
        }
        // If the entry is a marker, compare the document from TLDB with the marker
        TLDBCacheMarker marker = (TLDBCacheMarker) markers.get(key);
        int versionInMarker = marker.getValue();
        if (versionInMarker != -1) {
            // For a TLDB update operation
            if (valueType == OBJFLAG_VAL_SET) {
                int versionFromTLDB = getVersionFromTLDB(value);
                logger.debug("Version from TLDB: {}, Version in cache marker: {}", versionFromTLDB, versionInMarker);
                return versionFromTLDB >= versionInMarker;
            } else {
                return false;
            }
        } else {
            // For a TLDB delete operation
            return valueType == OBJFLAG_NOT_FND;
        }
    }

    private int getVersionFromTLDB(String json) {
        WorldviewReadResultEntryImpl entry = toReadResultEntry(json);
        // If the metadata is empty, return -1 to make sure the cache will not be updated
        return entry.metadata().isPresent() ? entry.metadata().get().getDataVersion() : -1;
    }

    /**
     * converts a json string to the corresponding WorldviewReadResultEntryImpl
     *
     * @param json string of a WorldviewReadResultEntryImpl
     * @return WorldviewReadResultEntryImpl
     */
    private WorldviewReadResultEntryImpl toReadResultEntry(String json) {
        return Json.decodeValue(json, WorldviewReadResultEntryImpl.class);
    }

    public ReadResult getReadResult() {
        return this.readResult;
    }

    public TLDBDataLoader setReadResult(ReadResult readResult) {
        this.readResult = readResult;
        return this;
    }
}
