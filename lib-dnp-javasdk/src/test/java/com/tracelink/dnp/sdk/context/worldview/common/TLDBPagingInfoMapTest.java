
package com.tracelink.dnp.sdk.context.worldview.common;

import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.api.context.worldview.tldb.result.ReadResult;
import com.tracelink.dnp.api.context.worldview.tldb.result.ReadResultEntry;
import com.tracelink.dnp.sdk.context.worldview.result.WorldviewReadResultEntryImpl;
import com.tracelink.dnp.sdk.context.worldview.result.WorldviewReadResultImpl;
import com.tracelink.dnp.sdk.context.worldview.rx.TLDBClientRxCacheAdapter;
import com.tracelink.wv.utils.common.model.query.QueryWithScope;
import com.tracelink.wv.utils.common.model.query.terms.FtsTerm;
import org.junit.Before;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.mockito.Mock;
import org.mockito.junit.MockitoJUnitRunner;

import java.util.Arrays;
import java.util.Collections;
import java.util.List;

import static org.junit.Assert.*;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

@RunWith(MockitoJUnitRunner.class)
public class TLDBPagingInfoMapTest {

    @Mock
    private TLDBClientRxCacheAdapter cacheAdapter;

    @Mock
    private ContextLogger logger;

    @Mock
    private QueryWithScope queryWithScope;

    private TLDBPagingInfoMap pagingInfoMap;
    private WorldviewReadResultImpl result;

    @Before
    public void setUp() {
        pagingInfoMap = new TLDBPagingInfoMap(cacheAdapter, logger);
        result = new WorldviewReadResultImpl();
    }

    @Test
    public void testMapInfoToKey_LuceneQuery_HasNoMorePages() {
        FtsTerm ftsTerm = new FtsTerm("schemaId", "value", null,0);
        setupLuceneQueryWithFtsTerm(ftsTerm);
        when(queryWithScope.getMaximumResults()).thenReturn(10);
        ReadResultEntry doc1 = new WorldviewReadResultEntryImpl();
        result.setDocuments(List.of(doc1));
        ReadResult actualResult = pagingInfoMap.mapInfoToKey(result, queryWithScope).blockingGet();

        assertNull(actualResult.pagingInfo());
    }

    @Test
    public void testMapInfoToKey_LuceneQuery_DocumentsHasMorePages() {
        FtsTerm ftsTerm = new FtsTerm("schemaId", "value", null,0);
        setupLuceneQueryWithFtsTerm(ftsTerm);
        when(queryWithScope.getMaximumResults()).thenReturn(2);
        ReadResultEntry doc1 = new WorldviewReadResultEntryImpl();
        ReadResultEntry doc2 = new WorldviewReadResultEntryImpl();
        result.setDocuments(Arrays.asList(doc1, doc2));
        result.setPagingInfo("{\"scanPagingMap\":{},\"hasNoMoreLucenePages\":false}");

        ReadResult actualResult = pagingInfoMap.mapInfoToKey(result, queryWithScope).blockingGet();

        String expectedPagingInfo = PagingInfoDetails.getAsString(new PagingInfoDetails(1));
        assertEquals(expectedPagingInfo, actualResult.pagingInfo());
    }

    @Test
    public void testMapInfoToKey_LuceneQuery_DocumentsHasNoMorePages() {
        FtsTerm ftsTerm = new FtsTerm("schemaId", "value", null,0);
        setupLuceneQueryWithFtsTerm(ftsTerm);

        ReadResultEntry doc1 = new WorldviewReadResultEntryImpl();
        ReadResultEntry doc2 = new WorldviewReadResultEntryImpl();
        result.setDocuments(Arrays.asList(doc1, doc2));
        result.setPagingInfo("{\"scanPagingMap\":{},\"hasNoMoreLucenePages\":true}");

        ReadResult actualResult = pagingInfoMap.mapInfoToKey(result, queryWithScope).blockingGet();
        assertNull(actualResult.pagingInfo());
    }

    private void setupLuceneQueryWithFtsTerm(FtsTerm ftsTerm) {
        com.tracelink.wv.utils.common.model.query.predicates.Predicate mockPredicate = 
            mock(com.tracelink.wv.utils.common.model.query.predicates.Predicate.class);

        when(mockPredicate.getClauses()).thenReturn(Collections.singletonList(ftsTerm));

        when(queryWithScope.getPredicates()).thenReturn(Collections.singletonList(mockPredicate));
    }

}
