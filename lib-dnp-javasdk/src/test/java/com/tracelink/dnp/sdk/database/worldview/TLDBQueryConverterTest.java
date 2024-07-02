package com.tracelink.dnp.sdk.database.worldview;

import com.tracelink.dnp.api.context.worldview.tldb.query.Filters;
import com.tracelink.dnp.api.context.worldview.tldb.query.Query;
import com.tracelink.dnp.api.context.worldview.tldb.query.SortField;
import com.tracelink.dnp.api.context.worldview.tldb.query.Term;
import com.tracelink.dnp.utils.functional.Try;
import com.tracelink.wv.utils.common.model.query.QueryWithScope;
import com.tracelink.wv.utils.common.model.query.terms.In;
import com.tracelink.wv.utils.common.model.query.terms.NotEquals;
import com.tracelink.wv.utils.common.model.query.terms.RangeTerm;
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
    public void equalQueryWithEmptyAttributeName() {
        Term term = Filters.equal(SCHEMA_ID, "", INDEX_VALUE);
        convertToWVQueryWithScopeAndCheckErrorMessage(term, "EQ");
        term = Filters.equal(SCHEMA_ID, null, INDEX_VALUE);
        convertToWVQueryWithScopeAndCheckErrorMessage(term, "EQ");
    }

    @Test
    public void notEqualQueryWithEmptyAttributeName() {
        Term term = Filters.notEqual(SCHEMA_ID, "", INDEX_VALUE);
        convertToWVQueryWithScopeAndCheckErrorMessage(term, "NE");
        term = Filters.notEqual(SCHEMA_ID, null, INDEX_VALUE);
        convertToWVQueryWithScopeAndCheckErrorMessage(term, "NE");
    }

    @Test
    public void greaterThanQueryWithEmptyAttributeName() {
        Term term = Filters.greaterThan(SCHEMA_ID, "", INDEX_VALUE);
        convertToWVQueryWithScopeAndCheckErrorMessage(term, "GT");
        term = Filters.greaterThan(SCHEMA_ID, null, INDEX_VALUE);
        convertToWVQueryWithScopeAndCheckErrorMessage(term, "GT");
    }

    @Test
    public void atLeastQueryWithEmptyAttributeName() {
        Term term = Filters.atLeast(SCHEMA_ID, "", INDEX_VALUE);
        convertToWVQueryWithScopeAndCheckErrorMessage(term, "GE");
        term = Filters.atLeast(SCHEMA_ID, null, INDEX_VALUE);
        convertToWVQueryWithScopeAndCheckErrorMessage(term, "GE");
    }

    @Test
    public void lessThanQueryWithEmptyAttributeName() {
        Term term = Filters.lessThan(SCHEMA_ID, "", INDEX_VALUE);
        convertToWVQueryWithScopeAndCheckErrorMessage(term, "LT");
        term = Filters.lessThan(SCHEMA_ID, null, INDEX_VALUE);
        convertToWVQueryWithScopeAndCheckErrorMessage(term, "LT");
    }

    @Test
    public void atMostQueryWithEmptyAttributeName() {
        Term term = Filters.atMost(SCHEMA_ID, "", INDEX_VALUE);
        convertToWVQueryWithScopeAndCheckErrorMessage(term, "LE");
        term = Filters.atMost(SCHEMA_ID, null, INDEX_VALUE);
        convertToWVQueryWithScopeAndCheckErrorMessage(term, "LE");
    }

    @Test
    public void closedQueryWithEmptyAttributeName() {
        Term term = Filters.closed(SCHEMA_ID, "", INDEX_VALUE, INDEX_VALUE_2);
        convertToWVQueryWithScopeAndCheckErrorMessage(term, "CLOSED");
        term = Filters.closed(SCHEMA_ID, null, INDEX_VALUE, INDEX_VALUE_2);
        convertToWVQueryWithScopeAndCheckErrorMessage(term, "CLOSED");
    }

    @Test
    public void openQueryWithEmptyAttributeName() {
        Term term = Filters.open(SCHEMA_ID, "", INDEX_VALUE, INDEX_VALUE_2);
        convertToWVQueryWithScopeAndCheckErrorMessage(term, "OPEN");
        term = Filters.open(SCHEMA_ID, null, INDEX_VALUE, INDEX_VALUE_2);
        convertToWVQueryWithScopeAndCheckErrorMessage(term, "OPEN");
    }

    @Test
    public void openClosedQueryWithEmptyAttributeName() {
        Term term = Filters.openClosed(SCHEMA_ID, "", INDEX_VALUE, INDEX_VALUE_2);
        convertToWVQueryWithScopeAndCheckErrorMessage(term, "OPEN_CLOSED");
        term = Filters.openClosed(SCHEMA_ID, null, INDEX_VALUE, INDEX_VALUE_2);
        convertToWVQueryWithScopeAndCheckErrorMessage(term, "OPEN_CLOSED");
    }

    @Test
    public void closedOpenQueryWithEmptyAttributeName() {
        Term term = Filters.closedOpen(SCHEMA_ID, "", INDEX_VALUE, INDEX_VALUE_2);
        convertToWVQueryWithScopeAndCheckErrorMessage(term, "CLOSED_OPEN");
        term = Filters.closedOpen(SCHEMA_ID, null, INDEX_VALUE, INDEX_VALUE_2);
        convertToWVQueryWithScopeAndCheckErrorMessage(term, "CLOSED_OPEN");
    }

    @Test
    public void inQueryWithEmptyAttributeName() {
        Term term = Filters.in(SCHEMA_ID, "", new String[1]);
        convertToWVQueryWithScopeAndCheckErrorMessage(term, "IN");
        term = Filters.in(SCHEMA_ID, null, new String[1]);
        convertToWVQueryWithScopeAndCheckErrorMessage(term, "IN");
    }

    @Test
    public void wildCardQueryWithEmptyAttributeName() {
        Term term = Filters.wildcard(SCHEMA_ID, "", "");
        convertToWVQueryWithScopeAndCheckErrorMessage(term, "WILDCARD");
        term = Filters.wildcard(SCHEMA_ID, null, "");
        convertToWVQueryWithScopeAndCheckErrorMessage(term, "WILDCARD");
    }

    @Test
    public void dbFtsQueryWithEmptyAttributeName() {
        Term term = Filters.dbfts(SCHEMA_ID, "", "");
        convertToWVQueryWithScopeAndCheckErrorMessage(term, "DB_FTS");
        term = Filters.dbfts(SCHEMA_ID, null, "");
        convertToWVQueryWithScopeAndCheckErrorMessage(term, "DB_FTS");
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
        List<String> emptyAllowedIndexes = new ArrayList<>();
        Try<QueryWithScope> queryWithScopeTry = toWorldviewQueryWithScope(query, emptyAllowedIndexes);
        assertTrue(queryWithScopeTry.isFailure());
        queryWithScopeTry
                .onFailure(e -> {
                    assertTrue(e instanceof IllegalArgumentException);
                    assertEquals("Invalid maximum result: " + query.getMaximumResults()
                            + ", it must be greater than 0", e.getMessage());
                });

        query.setMaximumResults(-100);
        queryWithScopeTry = toWorldviewQueryWithScope(query, emptyAllowedIndexes);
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
        List<String> emptyAllowedIndexes = new ArrayList<>();
        Try<QueryWithScope> queryWithScopeTry = toWorldviewQueryWithScope(query, emptyAllowedIndexes);
        assertTrue(queryWithScopeTry.isSuccess());
        return queryWithScopeTry.get();
    }

    private void convertToWVQueryWithScopeAndCheckErrorMessage(Term term, String comparisonOperatorAbbrev) {
        Query query = Filters.query(term);
        List<String> emptyAllowedIndexes = new ArrayList<>();
        Try<QueryWithScope> queryWithScopeTry = toWorldviewQueryWithScope(query, emptyAllowedIndexes);
        assertTrue(queryWithScopeTry.isFailure());
        String expectErrorMessage = "toWorldviewTerm: Empty attributeName in query, comparisonOperator: "
                + comparisonOperatorAbbrev;
        assertEquals(queryWithScopeTry.getCause().getMessage(), expectErrorMessage);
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
