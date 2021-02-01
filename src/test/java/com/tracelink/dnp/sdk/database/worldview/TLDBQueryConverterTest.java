package com.tracelink.dnp.sdk.database.worldview;

import com.tracelink.dnp.api.context.worldview.tldb.query.Filters;
import com.tracelink.dnp.api.context.worldview.tldb.query.Query;
import com.tracelink.dnp.api.context.worldview.tldb.query.SortField;
import com.tracelink.dnp.api.context.worldview.tldb.query.Term;
import com.tracelink.dnp.utils.functional.Try;
import com.tracelink.wv.common.model.query.QueryWithScope;
import com.tracelink.wv.common.model.query.terms.In;
import com.tracelink.wv.common.model.query.terms.NotEquals;
import com.tracelink.wv.common.model.query.terms.RangeTerm;
import io.vertx.core.json.Json;
import org.junit.Ignore;
import org.junit.Test;

import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;

import static com.tracelink.dnp.api.context.worldview.tldb.query.Filters.fts;
import static com.tracelink.dnp.api.context.worldview.tldb.query.Filters.query;
import static com.tracelink.dnp.sdk.context.worldview.TLDBQueryConverter.toWorldviewQueryWithScope;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertNull;
import static org.junit.Assert.assertTrue;

/**
 * Test class for TLDBQueryConverter
 */
public class TLDBQueryConverterTest {

    private final String SCHEMA_ID = "test-schemaId";
    private final String INDEX_NAME = "test-index";
    private final int INDEX_VALUE = 1;
    private final int INDEX_VALUE_2 = 2;

    @Test
    public void equalQueryIntegerValue() {
        Term term = Filters.equal(SCHEMA_ID, INDEX_NAME, INDEX_VALUE);
        QueryWithScope qws = convertToWVQueryWithScope(term);
        castAndVerifyRangeTerm(qws, INDEX_VALUE, INDEX_VALUE);
    }

    @Test
    public void notEqualQueryIntegerValue() {
        Term term = Filters.notEqual(SCHEMA_ID, INDEX_NAME, INDEX_VALUE);
        QueryWithScope qws = convertToWVQueryWithScope(term);
        NotEquals notEquals = (NotEquals) qws.getPredicates().get(0).getClauses().get(0);
        long value = byteArrayToLong(notEquals.getConstant().byteString());
        assertEquals(value, INDEX_VALUE);
    }

    @Test
    public void greaterThanQueryIntegerValue() {
        Term term = Filters.greaterThan(SCHEMA_ID, INDEX_NAME, INDEX_VALUE);
        QueryWithScope qws = convertToWVQueryWithScope(term);
        RangeTerm rangeTerm = (RangeTerm) qws.getPredicates().get(0).getClauses().get(0);
        long lowerBound = byteArrayToLong(rangeTerm.getLowerBound());
        assertEquals(lowerBound, INDEX_VALUE);
        assertNull(rangeTerm.getUpperBound());
    }

    @Test
    public void lessThanQueryIntegerValue() {
        Term term = Filters.lessThan(SCHEMA_ID, INDEX_NAME, INDEX_VALUE);
        QueryWithScope qws = convertToWVQueryWithScope(term);
        RangeTerm rangeTerm = (RangeTerm) qws.getPredicates().get(0).getClauses().get(0);
        long upperBound = byteArrayToLong(rangeTerm.getUpperBound());
        assertEquals(upperBound, INDEX_VALUE);
        assertNull(rangeTerm.getLowerBound());
    }

    @Test
    public void atMostQueryIntegerValue() {
        Term term = Filters.atMost(SCHEMA_ID, INDEX_NAME, INDEX_VALUE);
        QueryWithScope qws = convertToWVQueryWithScope(term);
        RangeTerm rangeTerm = (RangeTerm) qws.getPredicates().get(0).getClauses().get(0);
        long upperBound = byteArrayToLong(rangeTerm.getUpperBound());
        assertEquals(upperBound, INDEX_VALUE);
        assertNull(rangeTerm.getLowerBound());
    }

    @Test
    public void atLeastQueryIntegerValue() {
        Term term = Filters.atLeast(SCHEMA_ID, INDEX_NAME, INDEX_VALUE);
        QueryWithScope qws = convertToWVQueryWithScope(term);
        RangeTerm rangeTerm = (RangeTerm) qws.getPredicates().get(0).getClauses().get(0);
        long lowerBound = byteArrayToLong(rangeTerm.getLowerBound());
        assertEquals(lowerBound, INDEX_VALUE);
        assertNull(rangeTerm.getUpperBound());
    }

    @Test
    public void inQueryIntegerValue() {
        Integer[] ints = new Integer[]{INDEX_VALUE, INDEX_VALUE_2};
        Term inTerm = Filters.in(SCHEMA_ID, INDEX_NAME, ints);
        QueryWithScope qws = convertToWVQueryWithScope(inTerm);
        In in = (In) qws.getPredicates().get(0).getClauses().get(0);
        List<Long> longs = new ArrayList<>();
        in.getConstants().stream().forEach(constant -> longs.add(byteArrayToLong(constant.byteString())));
        assertEquals(ints.length, longs.size());
        for (int i = 0; i < ints.length; i++) {
            assertEquals(Long.valueOf(ints[i]), longs.get(i));
        }
    }

    @Test
    public void encodeDecodeSortFieldTest() {
        String indexName = "index-lucene-objectType";
        String luceneQueryValue = "index-lucene-objectType:testObjectType";
        LinkedHashMap<String, SortField.SortFieldOrder> sortFieldMap = new LinkedHashMap<>();
        sortFieldMap.put(indexName, SortField.SortFieldOrder.ASCENDING);
        SortField sortField = new SortField(sortFieldMap);
        Query query = query(fts("wv:test", luceneQueryValue, sortField));
        String queryStr = Json.encode(query);
        System.out.println(queryStr);

        Query decodedQuery = Json.decodeValue(queryStr, Query.class);
        LinkedHashMap<String, Boolean> decodedSortFieldMap =
                ((Term) decodedQuery.getPredicates().get(0).getClauses().get(0)).getFtsInfo().getSortFieldMap();
        assertTrue(decodedSortFieldMap.containsKey(indexName));
        // ASCENDING is map to true internally
        assertTrue(decodedSortFieldMap.get(indexName));
    }

    @Test
    @Ignore
    public void maximumResultTest() {
        Term term = Filters.notEqual(SCHEMA_ID, INDEX_NAME, INDEX_VALUE);
        Query query = Filters.query(term);
        query.setMaximumResults(0);
        Try<QueryWithScope> queryWithScopeTry = toWorldviewQueryWithScope(query);
        assertTrue(queryWithScopeTry.isFailure());
        queryWithScopeTry
                .onFailure(e -> {
                    assertTrue(e instanceof IllegalArgumentException);
                    assertEquals("Invalid maximum result: " + query.getMaximumResults()
                            + ", it must be greater than 0", e.getMessage());
                });

        query.setMaximumResults(-100);
        queryWithScopeTry = toWorldviewQueryWithScope(query);
        assertTrue(queryWithScopeTry.isFailure());
        queryWithScopeTry
                .onFailure(e -> {
                    assertTrue(e instanceof IllegalArgumentException);
                    assertEquals("Invalid maximum result: " + query.getMaximumResults()
                            + ", it must be greater than 0", e.getMessage());
                });
    }

    private QueryWithScope convertToWVQueryWithScope(Term term) {
        Query query = Filters.query(term);
        Try<QueryWithScope> queryWithScopeTry = toWorldviewQueryWithScope(query);
        assertTrue(queryWithScopeTry.isSuccess());
        return queryWithScopeTry.get();
    }

    private void castAndVerifyRangeTerm(QueryWithScope queryWithScope, int expectedLowerBound, int expectedUpperBound) {
        RangeTerm rangeTerm = (RangeTerm) queryWithScope.getPredicates().get(0).getClauses().get(0);
        long lowerBound = byteArrayToLong(rangeTerm.getLowerBound());
        long upperBound = byteArrayToLong(rangeTerm.getUpperBound());
        assertEquals(lowerBound, expectedLowerBound);
        assertEquals(upperBound, expectedUpperBound);
    }

    private long byteArrayToLong(byte[] array) {
        return ByteBuffer.wrap(array).getLong();
    }
}
