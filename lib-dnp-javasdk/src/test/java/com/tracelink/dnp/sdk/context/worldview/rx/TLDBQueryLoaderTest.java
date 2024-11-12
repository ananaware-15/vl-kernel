package com.tracelink.dnp.sdk.context.worldview.rx;

import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.sdk.context.worldview.common.TLDBPagingInfoMap;
import com.tracelink.dnp.sdk.utils.TestUtils;
import com.tracelink.wv.client.api.TLDatabaseRx;
import com.tracelink.wv.utils.common.model.context.ReadContext;
import com.tracelink.wv.utils.common.model.query.QueryWithScope;
import com.tracelink.wvcache.rx.querycache.CacheReadMetadata;
import com.tracelink.wvcache.rx.querycache.QueryCacheConfig;
import com.tracelink.wvcache.rx.querycache.QueryScopeField;
import io.reactivex.Single;
import org.apache.commons.lang3.tuple.Pair;
import org.junit.Before;
import org.junit.Test;

import java.util.ArrayList;
import java.util.List;

import static com.tracelink.dnp.sdk.context.worldview.rx.TLDBQueryLoader.MAX_CACHE_PAGE_AGE;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.reset;
import static org.mockito.Mockito.when;

public class TLDBQueryLoaderTest {

    @Before
    public void before() throws Exception {
        //add mock metric registry to avoid npe for below tests
        TestUtils.setupMicrometerMetrics();
    }

    @Test
    public void testIsFresh_BasedOnPageToken() {
        QueryCacheConfig qcc = mock(QueryCacheConfig.class);
        QueryWithScope queryWithScope = mock(QueryWithScope.class);
        TLDatabaseRx db = mock(TLDatabaseRx.class);
        ReadContext readContext = mock(ReadContext.class);
        TLDBPagingInfoMap pagingInfoMap = mock(TLDBPagingInfoMap.class);

        List<String> queryScopeStrings = new ArrayList<>();
        ContextLogger logger = mock(ContextLogger.class);

        when(queryWithScope.getPagingInfo()).thenReturn("page-token");

        TLDBQueryLoader loader = new TLDBQueryLoader(qcc, queryWithScope, db, readContext, queryScopeStrings, pagingInfoMap, logger);

        //should be stale
        CacheReadMetadata cacheReadMetadata = mock(CacheReadMetadata.class);
        when(cacheReadMetadata.getCreationTime()).thenReturn(10L);
        Single<Boolean> isFreshSingle = loader.isFresh(cacheReadMetadata);
        isFreshSingle.test().assertNoErrors().assertValue(false);

        //should be stale
        reset(cacheReadMetadata);
        long aged29mins = (System.currentTimeMillis()/1000) - (29 * 60);
        when(cacheReadMetadata.getCreationTime()).thenReturn(aged29mins);
        isFreshSingle = loader.isFresh(cacheReadMetadata);
        isFreshSingle.test().assertNoErrors().assertValue(false);

        //should be fresh
        CacheReadMetadata cacheReadMetadata2 = mock(CacheReadMetadata.class);
        Pair<List<QueryScopeField>, List<QueryScopeField>> scopes = getFreshScopes();
        when(cacheReadMetadata2.getCachedQueryScopes()).thenReturn(scopes.getLeft());
        when(cacheReadMetadata2.getCurrentQueryScopes()).thenReturn(scopes.getRight());
        long aged27mins = (System.currentTimeMillis()/1000) - (27 * 60);
        when(cacheReadMetadata2.getCreationTime()).thenReturn(aged27mins);
        when(cacheReadMetadata2.getQueryResult()).thenReturn("{\"a\":1}");
        isFreshSingle = loader.isFresh(cacheReadMetadata2);
        isFreshSingle.test().assertNoErrors().assertValue(true);
    }

    @Test
    public void testIsFresh_BasedOnQueryScopes() {
        QueryCacheConfig qcc = mock(QueryCacheConfig.class);
        QueryWithScope queryWithScope = mock(QueryWithScope.class);
        TLDatabaseRx db = mock(TLDatabaseRx.class);
        ReadContext readContext = mock(ReadContext.class);
        TLDBPagingInfoMap pagingInfoMap = mock(TLDBPagingInfoMap.class);

        List<String> queryScopeStrings = new ArrayList<>();
        ContextLogger logger = mock(ContextLogger.class);

        when(queryWithScope.getPagingInfo()).thenReturn("page-token");

        TLDBQueryLoader loader = new TLDBQueryLoader(qcc, queryWithScope, db, readContext, queryScopeStrings, pagingInfoMap, logger);

        //create cacheReadMetadata
        CacheReadMetadata cacheReadMetadata = mock(CacheReadMetadata.class);

        //should be fresh
        // test cachedScopes are in pair.left, dbScopes are in pair.right
        Pair<List<QueryScopeField>, List<QueryScopeField>> scopes = getFreshScopes();
        when(cacheReadMetadata.getCachedQueryScopes()).thenReturn(scopes.getLeft());
        when(cacheReadMetadata.getCurrentQueryScopes()).thenReturn(scopes.getRight());

        when(cacheReadMetadata.getCreationTime()).thenReturn(System.currentTimeMillis()/1000);
        when(cacheReadMetadata.getQueryResult()).thenReturn("{\"a\":1}");
        Single<Boolean> isFreshSingle = loader.isFresh(cacheReadMetadata);
        isFreshSingle.test().assertNoErrors().assertValue(true);

        //should be stale
        scopes = getStaleScopes();
        when(cacheReadMetadata.getCachedQueryScopes()).thenReturn(scopes.getLeft());
        when(cacheReadMetadata.getCurrentQueryScopes()).thenReturn(scopes.getRight());

        when(cacheReadMetadata.getCreationTime()).thenReturn(System.currentTimeMillis()/1000);
        isFreshSingle = loader.isFresh(cacheReadMetadata);
        isFreshSingle.test().assertNoErrors().assertValue(false);

        //should be stale when there's no scopes in the db yet
        scopes = getScopesWithNoDbScopes();
        when(cacheReadMetadata.getCachedQueryScopes()).thenReturn(scopes.getLeft());
        when(cacheReadMetadata.getCurrentQueryScopes()).thenReturn(scopes.getRight());

        when(cacheReadMetadata.getCreationTime()).thenReturn(System.currentTimeMillis()/1000);
        isFreshSingle = loader.isFresh(cacheReadMetadata);
        isFreshSingle.test().assertNoErrors().assertValue(false);

        //should be stale, scopes are fresh, but page token is not
        scopes = getFreshScopes();
        when(cacheReadMetadata.getCachedQueryScopes()).thenReturn(scopes.getLeft());
        when(cacheReadMetadata.getCurrentQueryScopes()).thenReturn(scopes.getRight());

        when(cacheReadMetadata.getCreationTime()).thenReturn(System.currentTimeMillis()/1000 - MAX_CACHE_PAGE_AGE);
        isFreshSingle = loader.isFresh(cacheReadMetadata);
        isFreshSingle.test().assertNoErrors().assertValue(false);
    }

    private Pair<List<QueryScopeField>, List<QueryScopeField>> getFreshScopes() {
        QueryScopeField cachedScope1 = new QueryScopeField("scope1", 10);
        QueryScopeField cachedScope2 = new QueryScopeField("scope2", 10);
        QueryScopeField dbScope1 = new QueryScopeField("scope1", 10);
        QueryScopeField dbScope2 = new QueryScopeField("scope2", 10);

        return Pair.of(List.of(cachedScope1, cachedScope2), List.of(dbScope1, dbScope2));
    }

    private Pair<List<QueryScopeField>, List<QueryScopeField>> getStaleScopes() {
        QueryScopeField cachedScope1 = new QueryScopeField("scope1", 10);
        QueryScopeField cachedScope2 = new QueryScopeField("scope2", 10);
        QueryScopeField dbScope1 = new QueryScopeField("scope1", 10);
        QueryScopeField dbScope2 = new QueryScopeField("scope2", 11);

        return Pair.of(List.of(cachedScope1, cachedScope2), List.of(dbScope1, dbScope2));
    }

    private Pair<List<QueryScopeField>, List<QueryScopeField>> getScopesWithNoDbScopes() {
        QueryScopeField cachedScope1 = new QueryScopeField("scope1", 10);
        QueryScopeField cachedScope2 = new QueryScopeField("scope2", 10);

        return Pair.of(List.of(cachedScope1, cachedScope2), List.of());
    }

    private Pair<List<QueryScopeField>, List<QueryScopeField>> getScopesWithNoCachedScopes() {
        QueryScopeField dbScope1 = new QueryScopeField("scope1", 10);
        QueryScopeField dbScope2 = new QueryScopeField("scope2", 11);
        return Pair.of(List.of(), List.of(dbScope1, dbScope2));
    }

    @Test
    public void testIsFresh_BasedOnQueryScopesCurrentQueryScopesIsNull() {
        QueryCacheConfig qcc = mock(QueryCacheConfig.class);
        QueryWithScope queryWithScope = mock(QueryWithScope.class);
        TLDatabaseRx db = mock(TLDatabaseRx.class);
        ReadContext readContext = mock(ReadContext.class);
        TLDBPagingInfoMap pagingInfoMap = mock(TLDBPagingInfoMap.class);

        List<String> queryScopeStrings = new ArrayList<>();
        ContextLogger logger = mock(ContextLogger.class);

        when(queryWithScope.getPagingInfo()).thenReturn("page-token");

        TLDBQueryLoader loader = new TLDBQueryLoader(qcc, queryWithScope, db, readContext, queryScopeStrings, pagingInfoMap, logger);

        //create cacheReadMetadata
        CacheReadMetadata cacheReadMetadata = mock(CacheReadMetadata.class);

        //should be fresh
        // test cachedScopes are in pair.left, dbScopes are in pair.right
        Pair<List<QueryScopeField>, List<QueryScopeField>> scopes = getFreshScopes();
        when(cacheReadMetadata.getCachedQueryScopes()).thenReturn(scopes.getLeft());
        when(cacheReadMetadata.getCurrentQueryScopes()).thenReturn(null);

        when(cacheReadMetadata.getCreationTime()).thenReturn(System.currentTimeMillis()/1000);
        when(cacheReadMetadata.getQueryResult()).thenReturn("{\"a\":1}");
        Single<Boolean> isFreshSingle = loader.isFresh(cacheReadMetadata);
        isFreshSingle.test().assertNoErrors().assertValue(false);
    }

    @Test
    public void testIsFresh_BasedOnQueryScopesCurrentQueryScopesIsEmpty() {
        QueryCacheConfig qcc = mock(QueryCacheConfig.class);
        QueryWithScope queryWithScope = mock(QueryWithScope.class);
        TLDatabaseRx db = mock(TLDatabaseRx.class);
        ReadContext readContext = mock(ReadContext.class);
        TLDBPagingInfoMap pagingInfoMap = mock(TLDBPagingInfoMap.class);

        List<String> queryScopeStrings = new ArrayList<>();
        ContextLogger logger = mock(ContextLogger.class);

        when(queryWithScope.getPagingInfo()).thenReturn("page-token");

        TLDBQueryLoader loader = new TLDBQueryLoader(qcc, queryWithScope, db, readContext, queryScopeStrings, pagingInfoMap, logger);

        //create cacheReadMetadata
        CacheReadMetadata cacheReadMetadata = mock(CacheReadMetadata.class);

        //should be fresh
        // test cachedScopes are in pair.left, dbScopes are in pair.right
        Pair<List<QueryScopeField>, List<QueryScopeField>> scopes = getFreshScopes();
        when(cacheReadMetadata.getCachedQueryScopes()).thenReturn(scopes.getLeft());
        when(cacheReadMetadata.getCurrentQueryScopes()).thenReturn(new ArrayList<>());

        when(cacheReadMetadata.getCreationTime()).thenReturn(System.currentTimeMillis()/1000);
        when(cacheReadMetadata.getQueryResult()).thenReturn("{\"a\":1}");
        Single<Boolean> isFreshSingle = loader.isFresh(cacheReadMetadata);
        isFreshSingle.test().assertNoErrors().assertValue(false);
    }

    @Test
    public void testIsFresh_BasedOnQueryScopesCachedQueryScopesTxIdIsZero() {
        QueryCacheConfig qcc = mock(QueryCacheConfig.class);
        QueryWithScope queryWithScope = mock(QueryWithScope.class);
        TLDatabaseRx db = mock(TLDatabaseRx.class);
        ReadContext readContext = mock(ReadContext.class);
        TLDBPagingInfoMap pagingInfoMap = mock(TLDBPagingInfoMap.class);

        List<String> queryScopeStrings = new ArrayList<>();
        ContextLogger logger = mock(ContextLogger.class);

        when(queryWithScope.getPagingInfo()).thenReturn("page-token");

        TLDBQueryLoader loader = new TLDBQueryLoader(qcc, queryWithScope, db, readContext, queryScopeStrings, pagingInfoMap, logger);

        //create cacheReadMetadata
        CacheReadMetadata cacheReadMetadata = mock(CacheReadMetadata.class);

        //should be fresh
        // test cachedScopes are in pair.left, dbScopes are in pair.right
        Pair<List<QueryScopeField>, List<QueryScopeField>> scopes = getScopes(0, 10);
        when(cacheReadMetadata.getCachedQueryScopes()).thenReturn(scopes.getLeft());
        when(cacheReadMetadata.getCurrentQueryScopes()).thenReturn(new ArrayList<>());

        when(cacheReadMetadata.getCreationTime()).thenReturn(System.currentTimeMillis()/1000);
        when(cacheReadMetadata.getQueryResult()).thenReturn("{\"a\":1}");
        Single<Boolean> isFreshSingle = loader.isFresh(cacheReadMetadata);
        isFreshSingle.test().assertNoErrors().assertValue(false);

        //should be stale, scopes are fresh, but page token is not
        scopes = getScopes(0, 0);
        when(cacheReadMetadata.getCachedQueryScopes()).thenReturn(scopes.getLeft());
        when(cacheReadMetadata.getCurrentQueryScopes()).thenReturn(scopes.getRight());

        when(cacheReadMetadata.getCreationTime()).thenReturn(System.currentTimeMillis()/1000 - (30*60));
        isFreshSingle = loader.isFresh(cacheReadMetadata);
        isFreshSingle.test().assertNoErrors().assertValue(false);
    }

    @Test
    public void testIsFresh_BasedOnQueryScopesCachedQueryScopesTxIdIsGreaterThanThreshold() {
        QueryCacheConfig qcc = mock(QueryCacheConfig.class);
        QueryWithScope queryWithScope = mock(QueryWithScope.class);
        TLDatabaseRx db = mock(TLDatabaseRx.class);
        ReadContext readContext = mock(ReadContext.class);
        TLDBPagingInfoMap pagingInfoMap = mock(TLDBPagingInfoMap.class);

        List<String> queryScopeStrings = new ArrayList<>();
        ContextLogger logger = mock(ContextLogger.class);

        when(queryWithScope.getPagingInfo()).thenReturn("page-token");

        TLDBQueryLoader loader = new TLDBQueryLoader(qcc, queryWithScope, db, readContext, queryScopeStrings, pagingInfoMap, logger);

        //create cacheReadMetadata
        CacheReadMetadata cacheReadMetadata = mock(CacheReadMetadata.class);

        //should be fresh
        // test cachedScopes are in pair.left, dbScopes are in pair.right
        Pair<List<QueryScopeField>, List<QueryScopeField>> scopes = getScopes(200000, 50000);
        when(cacheReadMetadata.getCachedQueryScopes()).thenReturn(scopes.getLeft());
        when(cacheReadMetadata.getCurrentQueryScopes()).thenReturn(new ArrayList<>());

        when(cacheReadMetadata.getCreationTime()).thenReturn(System.currentTimeMillis()/1000);
        when(cacheReadMetadata.getQueryResult()).thenReturn("{\"a\":1}");
        Single<Boolean> isFreshSingle = loader.isFresh(cacheReadMetadata);
        isFreshSingle.test().assertNoErrors().assertValue(false);
    }

    private Pair<List<QueryScopeField>, List<QueryScopeField>> getScopes(long cachedScopeTxId, long dbScopeTxId) {
        QueryScopeField cachedScope1 = new QueryScopeField("scope1", cachedScopeTxId);
        QueryScopeField cachedScope2 = new QueryScopeField("scope2", cachedScopeTxId);
        QueryScopeField dbScope1 = new QueryScopeField("scope1", dbScopeTxId);
        QueryScopeField dbScope2 = new QueryScopeField("scope2", dbScopeTxId);

        return Pair.of(List.of(cachedScope1, cachedScope2), List.of(dbScope1, dbScope2));
    }

}
