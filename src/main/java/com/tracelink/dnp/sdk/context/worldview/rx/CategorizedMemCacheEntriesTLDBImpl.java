package com.tracelink.dnp.sdk.context.worldview.rx;

import com.tracelink.wvcache.rx.datacache.CacheMarker;
import com.tracelink.wvcache.rx.datacache.CategorizedMemCacheEntries;
import com.tracelink.wvcache.rx.impl.MemCacheObject;
import com.tracelink.wvcache.rx.impl.TLDBCacheMarker;

import java.util.HashMap;
import java.util.Map;
import java.util.Objects;
import java.util.stream.Collectors;

import static com.tracelink.wv.common.util.multiregion.MultiRegionAttributes.INVALIDATED_WV_CACHE_TLDB_VALUE_VERSION_PREFIX;

/**
 * Implementation of CategorizedMemCacheEntries used by TLDBLoader
 * The docs are real documents saved in cache
 * The markers are those in format ["v" + version]
 * For details see:
 * https://tracelink.jira.com/wiki/spaces/PA/pages/2499641965/TLDB+Cross-Region+Technical+Design#Cache-Support
 */
public class CategorizedMemCacheEntriesTLDBImpl implements CategorizedMemCacheEntries {

    private Map<String, MemCacheObject> fromMemCacheRx;
    private Map<String, MemCacheObject> docsFoundInCache = new HashMap<>();
    private Map<String, CacheMarker> markersFoundInCache = new HashMap<>();

    /**
     * Initialize the CategorizedMemCacheEntries instance itself with entries from MemCacheRx
     *
     * @param fromMemCacheRx entries from MemCacheRx
     */
    public CategorizedMemCacheEntriesTLDBImpl(Map<String, MemCacheObject> fromMemCacheRx) {
        this.fromMemCacheRx = fromMemCacheRx;
        fromMemCacheRx.entrySet().stream()
                .filter(Objects::nonNull)
                .filter(entry -> entry.getValue() != null)
                .filter(entry -> entry.getValue().getObject() != null)
                .filter(entry -> entry.getValue().isFlagSet(MemCacheObject.OBJFLAG_VAL_SET))
                .peek(entry -> {
                    String key = entry.getKey();
                    String valueString = entry.getValue().getObject().toString();
                    if (valueString.startsWith(INVALIDATED_WV_CACHE_TLDB_VALUE_VERSION_PREFIX)) {
                        int version = Integer.parseInt(valueString.substring(1));
                        markersFoundInCache.put(key, new TLDBCacheMarker(version));
                    } else {
                        docsFoundInCache.put(key, entry.getValue());
                    }
                }).collect(Collectors.toList());
    }

    /**
     * Get the documents that are found directly from MemCacheRx.
     * Some entries found in MemCacheRx are not real documents, but some markers.
     * Those markers are not included in the response.
     *
     * @return documents found directly from MemCacheRx except markers
     */
    @Override
    public Map<String, MemCacheObject> docsFoundInCache() {
        return this.docsFoundInCache;
    }

    /**
     * Get the markers that are found directly from MemCacheRx.
     * Some entries found in MemCacheRx are not real documents, but some markers.
     * Only return those markers in the response.
     *
     * @return documents found directly from MemCacheRx except markers
     */
    @Override
    public Map<String, CacheMarker> markersFoundInCache() {
        return this.markersFoundInCache;
    }
}
