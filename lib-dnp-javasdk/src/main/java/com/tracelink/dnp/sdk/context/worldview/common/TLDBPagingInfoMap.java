package com.tracelink.dnp.sdk.context.worldview.common;

import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.api.context.worldview.tldb.result.ReadResult;
import com.tracelink.dnp.sdk.context.worldview.result.WorldviewReadResultImpl;
import com.tracelink.dnp.sdk.context.worldview.rx.TLDBClientRxCacheAdapter;
import com.tracelink.dnp.utils.functional.Try;
import com.tracelink.wv.client.exception.WvReadException;
import com.tracelink.wv.utils.common.model.misc.PagingInfoWrapper;
import com.tracelink.wv.utils.common.model.query.PagingInfo;
import com.tracelink.wv.utils.common.model.query.Query;
import com.tracelink.wv.utils.common.model.query.QueryWithScope;
import com.tracelink.wv.utils.common.model.query.terms.FtsTerm;
import io.reactivex.Maybe;
import io.reactivex.Single;
import io.vertx.core.json.Json;
import org.apache.commons.collections4.CollectionUtils;
import org.apache.commons.lang3.StringUtils;

import java.util.Optional;

import static com.tracelink.dnp.sdk.context.worldview.rx.TLDBQueryLoader.MAX_CACHE_PAGE_AGE;
import static com.tracelink.dnp.sdk.context.worldview.rx.TLDBQueryLoader.MAX_CACHE_PAGE_AGE_NO_QC;

public class TLDBPagingInfoMap {
    public static final String PAGING_INFO_KEY_PREFIX = "pageKey-";
    public static final String PAGING_INFO_KEY_PREFIX_OLD = "page-";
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

        String pagingInfoKey = pagingInfoDetails.get().getPagingInfoKey();

        // Convert getPagingInfo to Maybe to handle empty
        return cacheAdapter.getPagingInfo(pagingInfoKey)
                .flatMap(pagingInfoWrapper -> {
                    logger.debug("TLDBPagingInfoMap#mapPagingInfoFromKey pagingInfo lookup key '{}' value '{}'",
                            query.getPagingInfo(), Json.encode(pagingInfoWrapper));
                    query.setPagingInfo(pagingInfoWrapper.getRocksdbPagingInfo());
                    if (pagingInfoKey.startsWith(PAGING_INFO_KEY_PREFIX)) {
                        query.setPageOffset(pagingInfoDetails.get().getPageIndex());
                    } else {
                        query.setPageOffset(0);
                    }
                    return Maybe.just(query); // Return as Maybe to conform to flatMap requirements
                })
                .switchIfEmpty(Maybe.defer(() -> {
                    if (pagingInfoKey.startsWith(PAGING_INFO_KEY_PREFIX_OLD)) {
                        return Maybe.error(new WvReadException(WvReadException.Code.VALIDATION_ERROR,
                                String.format("Query pagingInfo '%s' not found in memcached", pagingInfoKey)));
                    } else {
                        logger.warn("Query pagingInfo '%s' not found in memcached, "
                                + "will find the page based on the pageIndex '%d'",
                                pagingInfoKey, pagingInfoDetails.get().getPageIndex());
                        query.setPagingInfo(null);
                        query.setPageOffset(pagingInfoDetails.get().getPageIndex());
                        return Maybe.just(query); // Fallback to modified query
                    }
                }))
                .toSingle();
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
                result.setPagingInfo(null);
                return Single.just(result);
            }
            Try<PagingInfo> pagingInfo = com.tracelink.dnp.utils.parser.Json.IMPL.decodeValueRelaxed(
                    result.pagingInfo(), PagingInfo.class);
            if (pagingInfo.isSuccess() && pagingInfo.get().getHasNoMoreLucenePages() != null
                    && pagingInfo.get().getHasNoMoreLucenePages()) {
                result.setPagingInfo(null);
                return Single.just(result);
            }
            FtsTerm ftsTerm = (FtsTerm) queryWithScope.getPredicates().get(0).getClauses().get(0);
            PagingInfoDetails pagingInfoDetails = new PagingInfoDetails(ftsTerm.getPageIndex() + 1);
            return Single.just(result.setPagingInfo(PagingInfoDetails.getAsString(pagingInfoDetails)));
        }

        if (StringUtils.isEmpty(result.pagingInfo())) {
            return Single.just(result);
        }

        int ttl = cacheAdapter.isQueryCacheEnabled() && CollectionUtils.isNotEmpty(queryWithScope.getIndexScopes())
                ? MAX_CACHE_PAGE_AGE : MAX_CACHE_PAGE_AGE_NO_QC;

        PagingInfoWrapper wrapper = new PagingInfoWrapper().withRocksdbPagingInfo(result.pagingInfo());
        return cacheAdapter.addPagingInfo(wrapper, ttl)
                .map(pagingInfoKey -> {
                    logger.debug(
                            "TLDBPagingInfoMap#mapPagingInfoToKey pagingInfo set key '{}'",
                            pagingInfoKey);
                    PagingInfoDetails pagingInfoDetails = new PagingInfoDetails(0, pagingInfoKey);
                    if (queryWithScope.getPageOffset() == null || queryWithScope.getPageOffset() > 0) {
                        Integer pageIndex = Optional.ofNullable(queryWithScope.getPageOffset()).orElse(0);
                        pagingInfoDetails.setPageIndex(pageIndex + 1);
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
