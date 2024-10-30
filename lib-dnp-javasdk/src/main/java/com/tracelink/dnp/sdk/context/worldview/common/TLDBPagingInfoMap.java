package com.tracelink.dnp.sdk.context.worldview.common;

import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.api.context.worldview.tldb.result.ReadResult;
import com.tracelink.dnp.sdk.context.worldview.result.WorldviewReadResultImpl;
import com.tracelink.dnp.sdk.context.worldview.rx.TLDBClientRxCacheAdapter;
import com.tracelink.dnp.utils.functional.Try;
import com.tracelink.wv.client.exception.WvReadException;
import com.tracelink.wv.utils.common.model.misc.PagingInfoWrapper;
import com.tracelink.wv.utils.common.model.query.Query;
import com.tracelink.wv.utils.common.model.query.QueryWithScope;
import com.tracelink.wv.utils.common.model.query.terms.FtsTerm;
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
        Try<PagingInfoDetails> pagingInfoDetails = PagingInfoDetails.getFromString(query.getPagingInfo());
        if (pagingInfoDetails.isFailure()) {
            String errMsg = "TLDBPagingInfoMap#mapPagingInfoFromKey Fail to convert String to PagingInfoDetails"
                    + ", bad string: " + query.getPagingInfo();
            logger.error(errMsg);
            return Single.error(new WvReadException(WvReadException.Code.VALIDATION_ERROR, errMsg));
        }

        if (isLuceneQuery(query)) {
            FtsTerm ftsTerm = (FtsTerm) (query.getPredicates().get(0).getClauses().get(0));
            ftsTerm.setPageSize(query.getMaximumResults());
            ftsTerm.setPageIndex(pagingInfoDetails.get().getPageIndex());
            query.setPagingInfo(null);
            return Single.just(query);
        }

        return cacheAdapter.getPagingInfo(pagingInfoDetails.get().getPagingInfoKey())
                .switchIfEmpty(Single.error(new WvReadException(WvReadException.Code.VALIDATION_ERROR,
                        String.format("query pagingInfo '%s' not found in memcached",
                                pagingInfoDetails.get().getPagingInfoKey()))))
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
     * @param queryWithScope the query used
     * @return updated result
     */
    public Single<ReadResult> mapInfoToKey(WorldviewReadResultImpl result, QueryWithScope queryWithScope) {
        if (isLuceneQuery(queryWithScope)) {
            if (result.documents().size() < queryWithScope.getMaximumResults()) {
                return Single.just(result);
            }
            FtsTerm ftsTerm = (FtsTerm) queryWithScope.getPredicates().get(0).getClauses().get(0);
            PagingInfoDetails pagingInfoDetails = new PagingInfoDetails(ftsTerm.getPageIndex() + 1);
            return Single.just(result.setPagingInfo(PagingInfoDetails.getAsString(pagingInfoDetails)));
        }

        if (StringUtils.isEmpty(result.pagingInfo())) {
            return Single.just(result);
        }

        PagingInfoWrapper wrapper = new PagingInfoWrapper().withRocksdbPagingInfo(result.pagingInfo());
        return cacheAdapter.addPagingInfo(wrapper)
                .map(pagingInfoKey -> {
                    logger.debug(
                            "TLDBPagingInfoMap#mapPagingInfoToKey pagingInfo set key '{}'",
                            pagingInfoKey);
                    PagingInfoDetails pagingInfoDetails = new PagingInfoDetails(0, pagingInfoKey);
                    if (!StringUtils.isEmpty(queryWithScope.getPagingInfo())) {
                        Try<PagingInfoDetails> oldPagingInfoDetails = PagingInfoDetails.getFromString(
                                queryWithScope.getPagingInfo());
                        if (oldPagingInfoDetails.isFailure()) {
                            //only hindsight of this error is pageIndex would be messed up the results would be fine
                            String errMsg = "TLDBPagingInfoMap#mapPagingInfoToKey Fail to convert String to"
                                    + " PagingInfoDetails, bad string: " + queryWithScope.getPagingInfo();
                            logger.warn(errMsg);
                        } else {
                            pagingInfoDetails.setPageIndex(oldPagingInfoDetails.get().getPageIndex() + 1);
                        }
                    }
                    return result.setPagingInfo(PagingInfoDetails.getAsString(pagingInfoDetails));
                });
    }

    private boolean isLuceneQuery(Query query) {
        return query.getPredicates().get(0).getClauses().get(0) instanceof FtsTerm;
    }

    public TLDBClientRxCacheAdapter getCacheAdapter() {
        return cacheAdapter;
    }
}
