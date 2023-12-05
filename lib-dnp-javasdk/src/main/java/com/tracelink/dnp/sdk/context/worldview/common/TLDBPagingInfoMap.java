package com.tracelink.dnp.sdk.context.worldview.common;

import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.api.context.worldview.tldb.result.ReadResult;
import com.tracelink.dnp.sdk.context.worldview.result.WorldviewReadResultImpl;
import com.tracelink.dnp.sdk.context.worldview.rx.TLDBClientRxCacheAdapter;
import com.tracelink.wv.client.exception.WvReadException;
import com.tracelink.wv.common.model.misc.PagingInfoWrapper;
import com.tracelink.wv.common.model.query.Query;
import io.reactivex.Single;
import io.vertx.core.json.Json;
import org.apache.commons.lang3.StringUtils;

public class TLDBPagingInfoMap {
    private final TLDBClientRxCacheAdapter cacheAdapter;
    private final ContextLogger logger;

    /**
     * Constructor
     * @param cacheAdapter adapter to access key/value pairs stored in memcached
     * @param logger the logger
     */
    public TLDBPagingInfoMap(TLDBClientRxCacheAdapter cacheAdapter, ContextLogger logger) {
        this.cacheAdapter = cacheAdapter;
        this.logger = logger;
    }

    /**
     * Replace Query.pagingInfo from as key to value and stream
     *
     * @param query the query provided by the client
     * @return updated query
     */
    public Single<Query> mapInfoFromKey(Query query) {
        if (StringUtils.isEmpty(query.getPagingInfo())) {
            return Single.just(query);
        }
        return cacheAdapter.getPagingInfo(query.getPagingInfo())
                .switchIfEmpty(Single.error(new WvReadException(WvReadException.Code.VALIDATION_ERROR,
                        String.format("query pagingInfo '%s' not found in memcached",
                                query.getPagingInfo()))))
                .map(pagingInfoWrapper -> {
                    logger.debug("TLDBPagingInfoMap#mapPagingInfoFromKey pagingInfo lookup key '{}' value '{}'",
                            query.getPagingInfo(), Json.encode(pagingInfoWrapper));
                    query.setPagingInfo(pagingInfoWrapper.getRocksdbPagingInfo());
                    return query;
                });
    }

    /**
     * Replace ReadResult.pagingInfo value with a generated key (stored in memcached) and stream
     *
     * @param result the query result provided by the TLDB service
     * @return updated result
     */
    public Single<ReadResult> mapInfoToKey(WorldviewReadResultImpl result) {
        if (StringUtils.isEmpty(result.pagingInfo())) {
            return Single.just(result);
        }

        PagingInfoWrapper wrapper = new PagingInfoWrapper().withRocksdbPagingInfo(result.pagingInfo());

        return cacheAdapter.addPagingInfo(Json.encode(wrapper))
                .map(pagingInfoKey -> {
                    logger.debug(
                            "TLDBPagingInfoMap#mapPagingInfoToKey pagingInfo set key '{}'",
                            pagingInfoKey);
                    return result.setPagingInfo(pagingInfoKey);
                });
    }
}
