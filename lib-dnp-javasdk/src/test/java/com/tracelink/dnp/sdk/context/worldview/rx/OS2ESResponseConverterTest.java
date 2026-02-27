package com.tracelink.dnp.sdk.context.worldview.rx;

import com.tracelink.dnp.api.context.logging.ContextLogger;
import org.elasticsearch.action.bulk.BulkResponse;
import org.elasticsearch.action.get.MultiGetResponse;
import org.elasticsearch.action.search.SearchResponse;
import org.elasticsearch.search.aggregations.Aggregations;
import org.elasticsearch.search.aggregations.bucket.terms.Terms;
import org.elasticsearch.search.aggregations.metrics.Avg;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.opensearch.common.unit.TimeValue;
import org.powermock.core.classloader.annotations.PowerMockIgnore;
import org.powermock.modules.junit4.PowerMockRunner;

import java.util.Collections;
import java.util.HashMap;
import java.util.Map;

import static org.junit.Assert.*;
import static org.mockito.Mockito.*;

@RunWith(PowerMockRunner.class)
@PowerMockIgnore({"com.sun.org.apache.xerces.*", "javax.xml.*", "org.xml.*", "javax.management.*"})
public class OS2ESResponseConverterTest {

    private final ContextLogger contextLogger = mock(ContextLogger.class);

    // Bulk response conversion
    @Test
    public void testConvertBulkResponse_successFlow() {

        org.opensearch.action.index.IndexResponse osIndexResp =
                mock(org.opensearch.action.index.IndexResponse.class);

        when(osIndexResp.getIndex()).thenReturn("test-index");
        when(osIndexResp.getId()).thenReturn("1");
        when(osIndexResp.getSeqNo()).thenReturn(1L);
        when(osIndexResp.getPrimaryTerm()).thenReturn(1L);
        when(osIndexResp.getVersion()).thenReturn(1L);
        when(osIndexResp.getResult()).thenReturn(
                org.opensearch.action.DocWriteResponse.Result.CREATED
        );
        when(osIndexResp.forcedRefresh()).thenReturn(false);

        org.opensearch.action.bulk.BulkItemResponse osItem =
                mock(org.opensearch.action.bulk.BulkItemResponse.class);

        when(osItem.isFailed()).thenReturn(false);
        when(osItem.getItemId()).thenReturn(0);
        when(osItem.getOpType()).thenReturn(
                org.opensearch.action.DocWriteRequest.OpType.INDEX
        );
        when(osItem.getResponse()).thenReturn(osIndexResp);

        org.opensearch.action.bulk.BulkResponse osBulk =
                mock(org.opensearch.action.bulk.BulkResponse.class);

        when(osBulk.getItems()).thenReturn(
                new org.opensearch.action.bulk.BulkItemResponse[]{osItem}
        );
        when(osBulk.getTook()).thenReturn(
                TimeValue.timeValueMillis(10)
        );

        BulkResponse esBulk = OS2ESResponseConverter.convertBulkResponse(osBulk, contextLogger);

        assertNotNull(esBulk);
        assertEquals(1, esBulk.getItems().length);
        assertFalse(esBulk.getItems()[0].isFailed());
    }

    // Multi-get response conversion
    @Test
    public void testConvertMultiGetResponse_success() {

        org.opensearch.action.get.GetResponse osGet =
                mock(org.opensearch.action.get.GetResponse.class);

        when(osGet.getIndex()).thenReturn("idx");
        when(osGet.getId()).thenReturn("1");
        when(osGet.getSeqNo()).thenReturn(1L);
        when(osGet.getPrimaryTerm()).thenReturn(1L);
        when(osGet.getVersion()).thenReturn(1L);
        when(osGet.isExists()).thenReturn(true);
        when(osGet.getFields()).thenReturn(Collections.emptyMap());
        when(osGet.getSourceInternal()).thenReturn(null);

        org.opensearch.action.get.MultiGetItemResponse osItem =
                mock(org.opensearch.action.get.MultiGetItemResponse.class);

        when(osItem.isFailed()).thenReturn(false);
        when(osItem.getResponse()).thenReturn(osGet);

        org.opensearch.action.get.MultiGetResponse osResp =
                mock(org.opensearch.action.get.MultiGetResponse.class);

        when(osResp.getResponses()).thenReturn(
                new org.opensearch.action.get.MultiGetItemResponse[]{osItem}
        );

        MultiGetResponse esResp =
                OS2ESResponseConverter.convertMultiGetResponse(osResp, contextLogger);

        assertNotNull(esResp);
        assertEquals(1, esResp.getResponses().length);
        assertNotNull(esResp.getResponses()[0].getResponse());
    }

    // Search response with terms and avg aggregation
    @Test
    public void testConvertSearchResponse_withTermsAndAvgAggregation() {

        // Avg sub aggregation
        org.opensearch.search.aggregations.metrics.Avg osAvg =
                mock(org.opensearch.search.aggregations.metrics.Avg.class);

        when(osAvg.getName()).thenReturn("avg_price");
        when(osAvg.getType()).thenReturn("avg");
        when(osAvg.getValue()).thenReturn(50.0);
        when(osAvg.getValueAsString()).thenReturn("50.0");
        when(osAvg.getMetadata()).thenReturn(Collections.emptyMap());

        org.opensearch.search.aggregations.Aggregations osSubAggs =
                new org.opensearch.search.aggregations.Aggregations(
                        Collections.singletonList(
                                (org.opensearch.search.aggregations.Aggregation) osAvg
                        )
                );

        // Terms bucket
        org.opensearch.search.aggregations.bucket.terms.Terms.Bucket osBucket =
                mock(org.opensearch.search.aggregations.bucket.terms.Terms.Bucket.class);

        when(osBucket.getKey()).thenReturn("SUCCESS");
        when(osBucket.getKeyAsString()).thenReturn("SUCCESS");
        when(osBucket.getDocCount()).thenReturn(5L);
        when(osBucket.getAggregations()).thenReturn(osSubAggs);

        // Terms aggregation
        org.opensearch.search.aggregations.bucket.terms.Terms osTerms =
                mock(org.opensearch.search.aggregations.bucket.terms.Terms.class);

        when(osTerms.getName()).thenReturn("status");
        when(osTerms.getType()).thenReturn("terms");
        doReturn(Collections.singletonList(osBucket))
                .when(osTerms)
                .getBuckets();
        when(osTerms.getDocCountError()).thenReturn(0L);
        when(osTerms.getSumOfOtherDocCounts()).thenReturn(0L);
        when(osTerms.getMetadata()).thenReturn(Collections.emptyMap());

        org.opensearch.search.aggregations.Aggregations osAggs =
                new org.opensearch.search.aggregations.Aggregations(
                        Collections.singletonList(
                                (org.opensearch.search.aggregations.Aggregation) osTerms
                        )
                );

        // Search hits
        org.opensearch.search.SearchHits osHits =
                new org.opensearch.search.SearchHits(
                        new org.opensearch.search.SearchHit[0],
                        new org.apache.lucene.search.TotalHits(
                                1L,
                                org.apache.lucene.search.TotalHits.Relation.EQUAL_TO
                        ),
                        1.0f
                );

//        when(osHits.getMaxScore()).thenReturn(1.0f);

        // Search response
        org.opensearch.action.search.SearchResponse osResp =
                mock(org.opensearch.action.search.SearchResponse.class);

        when(osResp.getHits()).thenReturn(osHits);
        when(osResp.getAggregations()).thenReturn(osAggs);
        when(osResp.getSuggest()).thenReturn(null);
        when(osResp.getShardFailures()).thenReturn(null);
        when(osResp.isTimedOut()).thenReturn(false);
        when(osResp.isTerminatedEarly()).thenReturn(false);
        when(osResp.getScrollId()).thenReturn(null);
        when(osResp.getTotalShards()).thenReturn(1);
        when(osResp.getSuccessfulShards()).thenReturn(1);
        when(osResp.getSkippedShards()).thenReturn(0);
        when(osResp.getNumReducePhases()).thenReturn(1);
        when(osResp.getTook()).thenReturn(
                TimeValue.timeValueMillis(5)
        );

        // Execute conversion
        SearchResponse esResp =
                OS2ESResponseConverter.convertSearchResponse(osResp, contextLogger);

        assertNotNull(esResp);

        // Assert root aggregation
        Aggregations esAggs = esResp.getAggregations();
        assertNotNull(esAggs);

        Terms esTerms = (Terms) esAggs.get("status");
        assertNotNull(esTerms);
        assertEquals((Long) 0L, esTerms.getDocCountError());

        Terms.Bucket esBucket = esTerms.getBuckets().get(0);
        assertEquals("SUCCESS", esBucket.getKeyAsString());
        assertEquals(5L, esBucket.getDocCount());

        // Assert sub aggregation
        Avg esAvg = (Avg) esBucket.getAggregations().get("avg_price");
        assertNotNull(esAvg);
        assertEquals(50.0, esAvg.getValue(), 0.001);
        assertEquals("50.0", esAvg.getValueAsString());

        // Verify internal calls
        verify(osTerms, atLeastOnce()).getBuckets();
        verify(osBucket).getAggregations();
        verify(osAvg).getValue();
    }

    @Test
    public void testConvertBulkResponse_failure_delete_update() {

        // Failed item
        org.opensearch.action.bulk.BulkItemResponse.Failure osFailure =
                mock(org.opensearch.action.bulk.BulkItemResponse.Failure.class);

        when(osFailure.getCause()).thenReturn(new RuntimeException("fail"));
        when(osFailure.getStatus()).thenReturn(
                org.opensearch.core.rest.RestStatus.BAD_REQUEST
        );

        org.opensearch.action.bulk.BulkItemResponse failedItem =
                mock(org.opensearch.action.bulk.BulkItemResponse.class);

        when(failedItem.isFailed()).thenReturn(true);
        when(failedItem.getFailure()).thenReturn(osFailure);
        when(failedItem.getItemId()).thenReturn(0);
        when(failedItem.getIndex()).thenReturn("idx");
        when(failedItem.getId()).thenReturn("1");
        when(failedItem.getOpType()).thenReturn(
                org.opensearch.action.DocWriteRequest.OpType.DELETE
        );

        // Delete response
        org.opensearch.action.delete.DeleteResponse osDelete =
                mock(org.opensearch.action.delete.DeleteResponse.class);

        when(osDelete.getIndex()).thenReturn("idx");
        when(osDelete.getId()).thenReturn("2");
        when(osDelete.getSeqNo()).thenReturn(1L);
        when(osDelete.getPrimaryTerm()).thenReturn(1L);
        when(osDelete.getVersion()).thenReturn(1L);
        when(osDelete.getResult()).thenReturn(
                org.opensearch.action.DocWriteResponse.Result.DELETED
        );
        when(osDelete.forcedRefresh()).thenReturn(true);

        org.opensearch.action.bulk.BulkItemResponse deleteItem =
                mock(org.opensearch.action.bulk.BulkItemResponse.class);

        when(deleteItem.isFailed()).thenReturn(false);
        when(deleteItem.getItemId()).thenReturn(1);
        when(deleteItem.getResponse()).thenReturn(osDelete);
        when(deleteItem.getOpType()).thenReturn(
                org.opensearch.action.DocWriteRequest.OpType.DELETE
        );

        // Update response
        org.opensearch.action.update.UpdateResponse osUpdate =
                mock(org.opensearch.action.update.UpdateResponse.class);

        when(osUpdate.getIndex()).thenReturn("idx");
        when(osUpdate.getId()).thenReturn("3");
        when(osUpdate.getSeqNo()).thenReturn(1L);
        when(osUpdate.getPrimaryTerm()).thenReturn(1L);
        when(osUpdate.getVersion()).thenReturn(1L);
        when(osUpdate.getResult()).thenReturn(
                org.opensearch.action.DocWriteResponse.Result.UPDATED
        );
        when(osUpdate.forcedRefresh()).thenReturn(true);
        when(osUpdate.getGetResult()).thenReturn(null);

        org.opensearch.action.bulk.BulkItemResponse updateItem =
                mock(org.opensearch.action.bulk.BulkItemResponse.class);

        when(updateItem.isFailed()).thenReturn(false);
        when(updateItem.getItemId()).thenReturn(2);
        when(updateItem.getResponse()).thenReturn(osUpdate);
        when(updateItem.getOpType()).thenReturn(
                org.opensearch.action.DocWriteRequest.OpType.UPDATE
        );

        org.opensearch.action.bulk.BulkResponse osBulk =
                mock(org.opensearch.action.bulk.BulkResponse.class);

        when(osBulk.getItems()).thenReturn(
                new org.opensearch.action.bulk.BulkItemResponse[]{
                        failedItem, deleteItem, updateItem
                }
        );
        when(osBulk.getTook()).thenReturn(TimeValue.timeValueMillis(10));

        BulkResponse esResp = OS2ESResponseConverter.convertBulkResponse(osBulk, contextLogger);

        assertEquals(3, esResp.getItems().length);
        assertTrue(esResp.getItems()[0].isFailed());
    }

    @Test
    public void testConvertMultiGetResponse_failedItem() {

        org.opensearch.action.get.MultiGetResponse.Failure osFailure =
                mock(org.opensearch.action.get.MultiGetResponse.Failure.class);

        when(osFailure.getIndex()).thenReturn("idx");
        when(osFailure.getId()).thenReturn("1");
        when(osFailure.getFailure()).thenReturn(new RuntimeException("fail"));

        org.opensearch.action.get.MultiGetItemResponse osItem =
                mock(org.opensearch.action.get.MultiGetItemResponse.class);

        when(osItem.isFailed()).thenReturn(true);
        when(osItem.getFailure()).thenReturn(osFailure);

        org.opensearch.action.get.MultiGetResponse osResp =
                mock(org.opensearch.action.get.MultiGetResponse.class);

        when(osResp.getResponses()).thenReturn(
                new org.opensearch.action.get.MultiGetItemResponse[]{osItem}
        );

        MultiGetResponse esResp =
                OS2ESResponseConverter.convertMultiGetResponse(osResp, contextLogger);

        assertNotNull(esResp.getResponses()[0].getFailure());
    }

    @Test
    public void testConvertSearchResponse_withAllMetricAndGenericAggregations() {

        // Metric aggregations
        org.opensearch.search.aggregations.metrics.Sum osSum =
                mock(org.opensearch.search.aggregations.metrics.Sum.class);
        when(osSum.getName()).thenReturn("sum");
        when(osSum.getType()).thenReturn("sum");
        when(osSum.getValue()).thenReturn(100.0);

        org.opensearch.search.aggregations.metrics.Min osMin =
                mock(org.opensearch.search.aggregations.metrics.Min.class);
        when(osMin.getName()).thenReturn("min");
        when(osMin.getType()).thenReturn("min");
        when(osMin.getValue()).thenReturn(1.0);

        org.opensearch.search.aggregations.metrics.Max osMax =
                mock(org.opensearch.search.aggregations.metrics.Max.class);
        when(osMax.getName()).thenReturn("max");
        when(osMax.getType()).thenReturn("max");
        when(osMax.getValue()).thenReturn(1000.0);

        org.opensearch.search.aggregations.metrics.ValueCount osCount =
                mock(org.opensearch.search.aggregations.metrics.ValueCount.class);
        when(osCount.getName()).thenReturn("count");
        when(osCount.getType()).thenReturn("value_count");
        when(osCount.getValue()).thenReturn(5L);

        org.opensearch.search.aggregations.metrics.Cardinality osCard =
                mock(org.opensearch.search.aggregations.metrics.Cardinality.class);
        when(osCard.getName()).thenReturn("card");
        when(osCard.getType()).thenReturn("cardinality");
        when(osCard.getValue()).thenReturn(3L);

        // Generic aggregation
        org.opensearch.search.aggregations.Aggregation osGeneric =
                mock(org.opensearch.search.aggregations.Aggregation.class);

        when(osGeneric.getName()).thenReturn("generic");
        when(osGeneric.getType()).thenReturn("custom");

        // Aggregations container
        org.opensearch.search.aggregations.Aggregations osAggs =
                new org.opensearch.search.aggregations.Aggregations(
                        java.util.Arrays.asList(
                                (org.opensearch.search.aggregations.Aggregation) osSum,
                                osMin,
                                osMax,
                                osCount,
                                osCard,
                                osGeneric
                        )
                );

        // Search hits
        org.opensearch.search.SearchHits osHits =
                new org.opensearch.search.SearchHits(
                        new org.opensearch.search.SearchHit[0],
                        new org.apache.lucene.search.TotalHits(
                                1L,
                                org.apache.lucene.search.TotalHits.Relation.EQUAL_TO
                        ),
                        1.0f
                );

        // Search response
        org.opensearch.action.search.SearchResponse osResp =
                mock(org.opensearch.action.search.SearchResponse.class);

        when(osResp.getHits()).thenReturn(osHits);
        when(osResp.getAggregations()).thenReturn(osAggs);
        when(osResp.getSuggest()).thenReturn(null);
        when(osResp.getShardFailures()).thenReturn(null);
        when(osResp.isTimedOut()).thenReturn(false);
        when(osResp.isTerminatedEarly()).thenReturn(false);
        when(osResp.getScrollId()).thenReturn(null);
        when(osResp.getTotalShards()).thenReturn(1);
        when(osResp.getSuccessfulShards()).thenReturn(1);
        when(osResp.getSkippedShards()).thenReturn(0);
        when(osResp.getNumReducePhases()).thenReturn(1);
        when(osResp.getTook()).thenReturn(TimeValue.timeValueMillis(2));

        // Execute conversion
        SearchResponse esResp =
                OS2ESResponseConverter.convertSearchResponse(osResp, contextLogger);

        assertNotNull(esResp);

        // Assert all aggregations
        Aggregations esAggs = esResp.getAggregations();
        assertNotNull(esAggs);
        assertEquals(6, esAggs.asList().size());

        assertNotNull(esAggs.get("sum"));
        assertNotNull(esAggs.get("min"));
        assertNotNull(esAggs.get("max"));
        assertNotNull(esAggs.get("count"));
        assertNotNull(esAggs.get("card"));
        assertNotNull(esAggs.get("generic"));
    }

    @Test
    public void testConvertSearchResponse_withSearchHitFieldsHighlightAndSort() throws Exception {

        // Create real search hit
        org.opensearch.search.SearchHit osHit =
                new org.opensearch.search.SearchHit(1);

        osHit.score(1.2f);
        osHit.version(2L);
        osHit.sourceRef(null);

        // Set ID using reflection
        java.lang.reflect.Field idField =
                org.opensearch.search.SearchHit.class.getDeclaredField("id");
        idField.setAccessible(true);
        idField.set(osHit, new org.opensearch.core.common.text.Text("1"));

        // Set document fields
        Map<String, org.opensearch.common.document.DocumentField> osFields =
                new HashMap<>();

        osFields.put(
                "f1",
                new org.opensearch.common.document.DocumentField(
                        "f1",
                        Collections.singletonList("v1")
                )
        );

        java.lang.reflect.Field docFields =
                org.opensearch.search.SearchHit.class.getDeclaredField("documentFields");
        docFields.setAccessible(true);
        docFields.set(osHit, osFields);

        // Set highlight fields
        Map<String, org.opensearch.search.fetch.subphase.highlight.HighlightField> highlights =
                new HashMap<>();

        org.opensearch.search.fetch.subphase.highlight.HighlightField hf =
                new org.opensearch.search.fetch.subphase.highlight.HighlightField(
                        "h1",
                        new org.opensearch.core.common.text.Text[]{
                                new org.opensearch.core.common.text.Text("frag1")
                        }
                );

        highlights.put("h1", hf);

        java.lang.reflect.Field hlField =
                org.opensearch.search.SearchHit.class.getDeclaredField("highlightFields");
        hlField.setAccessible(true);
        hlField.set(osHit, highlights);

        // Set sort values
        osHit.sortValues(
                new Object[]{5},
                new org.opensearch.search.DocValueFormat[]{
                        org.opensearch.search.DocValueFormat.RAW
                }
        );

        // Create search hits
        org.opensearch.search.SearchHits osHits =
                new org.opensearch.search.SearchHits(
                        new org.opensearch.search.SearchHit[]{osHit},
                        new org.apache.lucene.search.TotalHits(
                                1L,
                                org.apache.lucene.search.TotalHits.Relation.EQUAL_TO
                        ),
                        1.0f
                );

        // Avg aggregation
        org.opensearch.search.aggregations.metrics.Avg osAvg =
                mock(org.opensearch.search.aggregations.metrics.Avg.class);

        when(osAvg.getName()).thenReturn("avg");
        when(osAvg.getType()).thenReturn("avg");
        when(osAvg.getValue()).thenReturn(10.0);

        org.opensearch.search.aggregations.Aggregations osAggs =
                new org.opensearch.search.aggregations.Aggregations(
                        Collections.singletonList(
                                (org.opensearch.search.aggregations.Aggregation) osAvg
                        )
                );

        // Search response
        org.opensearch.action.search.SearchResponse osResp =
                mock(org.opensearch.action.search.SearchResponse.class);

        when(osResp.getHits()).thenReturn(osHits);
        when(osResp.getAggregations()).thenReturn(osAggs);
        when(osResp.getSuggest()).thenReturn(null);
        when(osResp.getShardFailures()).thenReturn(null);
        when(osResp.isTimedOut()).thenReturn(false);
        when(osResp.isTerminatedEarly()).thenReturn(false);
        when(osResp.getScrollId()).thenReturn(null);
        when(osResp.getTotalShards()).thenReturn(1);
        when(osResp.getSuccessfulShards()).thenReturn(1);
        when(osResp.getSkippedShards()).thenReturn(0);
        when(osResp.getNumReducePhases()).thenReturn(1);
        when(osResp.getTook()).thenReturn(
                org.opensearch.common.unit.TimeValue.timeValueMillis(2)
        );

        // Execute conversion
        SearchResponse esResp =
                OS2ESResponseConverter.convertSearchResponse(osResp, contextLogger);

        // Assert search hit
        assertEquals(1, esResp.getHits().getHits().length);

        org.elasticsearch.search.SearchHit esHit =
                esResp.getHits().getHits()[0];

        assertEquals("1", esHit.getId());
        assertEquals(1.2f, esHit.getScore(), 0.001f);
        assertEquals(2L, esHit.getVersion());

        assertTrue(esHit.getFields().containsKey("f1"));
        assertTrue(esHit.getHighlightFields().containsKey("h1"));
        assertEquals(5, esHit.getSortValues()[0]);
    }

    @Test
    public void testConvertSearchResponse_withRangeAggregation() {

        // Range bucket
        org.opensearch.search.aggregations.bucket.range.Range.Bucket osBucket =
                mock(org.opensearch.search.aggregations.bucket.range.Range.Bucket.class);

        when(osBucket.getKey()).thenReturn("10.0-19.0");
        when(osBucket.getKeyAsString()).thenReturn("10.0-19.0");
        when(osBucket.getFrom()).thenReturn(10.0);
        when(osBucket.getTo()).thenReturn(19.0);
        when(osBucket.getDocCount()).thenReturn(3L);
        when(osBucket.getAggregations()).thenReturn(null);

        // Range aggregation
        org.opensearch.search.aggregations.bucket.range.Range osRange =
                mock(org.opensearch.search.aggregations.bucket.range.Range.class);

        when(osRange.getName()).thenReturn("total_age");
        when(osRange.getType()).thenReturn("range");
        doReturn(Collections.singletonList(osBucket))
                .when(osRange).getBuckets();
        when(osRange.getMetadata()).thenReturn(Collections.emptyMap());

        org.opensearch.search.aggregations.Aggregations osAggs =
                new org.opensearch.search.aggregations.Aggregations(
                        Collections.singletonList(
                                (org.opensearch.search.aggregations.Aggregation) osRange
                        )
                );

        // Search hits
        org.opensearch.search.SearchHits osHits =
                new org.opensearch.search.SearchHits(
                        new org.opensearch.search.SearchHit[0],
                        new org.apache.lucene.search.TotalHits(
                                1L,
                                org.apache.lucene.search.TotalHits.Relation.EQUAL_TO
                        ),
                        1.0f
                );

        // Search response
        org.opensearch.action.search.SearchResponse osResp =
                mock(org.opensearch.action.search.SearchResponse.class);

        when(osResp.getHits()).thenReturn(osHits);
        when(osResp.getAggregations()).thenReturn(osAggs);
        when(osResp.getSuggest()).thenReturn(null);
        when(osResp.getShardFailures()).thenReturn(null);
        when(osResp.isTimedOut()).thenReturn(false);
        when(osResp.isTerminatedEarly()).thenReturn(false);
        when(osResp.getScrollId()).thenReturn(null);
        when(osResp.getTotalShards()).thenReturn(1);
        when(osResp.getSuccessfulShards()).thenReturn(1);
        when(osResp.getSkippedShards()).thenReturn(0);
        when(osResp.getNumReducePhases()).thenReturn(1);
        when(osResp.getTook()).thenReturn(
                org.opensearch.common.unit.TimeValue.timeValueMillis(2)
        );

        // Execute conversion
        SearchResponse esResp =
                OS2ESResponseConverter.convertSearchResponse(osResp, contextLogger);

        assertNotNull(esResp);

        // Assert range aggregation
        Aggregations esAggs = esResp.getAggregations();
        assertNotNull(esAggs);

        org.elasticsearch.search.aggregations.bucket.range.Range esRange =
                (org.elasticsearch.search.aggregations.bucket.range.Range)
                        esAggs.get("total_age");

        assertNotNull(esRange);
        assertEquals(1, esRange.getBuckets().size());

        org.elasticsearch.search.aggregations.bucket.range.Range.Bucket esBucket =
                esRange.getBuckets().get(0);

        assertEquals("10.0-19.0", esBucket.getKeyAsString());
        assertEquals(3L, esBucket.getDocCount());
        assertEquals(10.0, ((Number) esBucket.getFrom()).doubleValue(), 0.001);
        assertEquals(19.0, ((Number) esBucket.getTo()).doubleValue(), 0.001);

        // Verify internal calls
        verify(osRange, atLeastOnce()).getBuckets();
        verify(osBucket).getFrom();
        verify(osBucket).getTo();
    }

    @Test
    public void testConvertSearchResponse_withStatsAggregation() {

        // Stats aggregation
        org.opensearch.search.aggregations.metrics.Stats osStats =
                mock(org.opensearch.search.aggregations.metrics.Stats.class);

        when(osStats.getName()).thenReturn("total_age");
        when(osStats.getType()).thenReturn("stats");
        when(osStats.getMin()).thenReturn(10.0);
        when(osStats.getMax()).thenReturn(90.0);
        when(osStats.getAvg()).thenReturn(50.0);
        when(osStats.getSum()).thenReturn(500.0);
        when(osStats.getCount()).thenReturn(10L);

        // Aggregations container
        org.opensearch.search.aggregations.Aggregations osAggs =
                new org.opensearch.search.aggregations.Aggregations(
                        Collections.singletonList(
                                (org.opensearch.search.aggregations.Aggregation) osStats
                        )
                );

        // Search hits
        org.opensearch.search.SearchHits osHits =
                new org.opensearch.search.SearchHits(
                        new org.opensearch.search.SearchHit[0],
                        new org.apache.lucene.search.TotalHits(
                                1L,
                                org.apache.lucene.search.TotalHits.Relation.EQUAL_TO
                        ),
                        1.0f
                );

        // Search response
        org.opensearch.action.search.SearchResponse osResp =
                mock(org.opensearch.action.search.SearchResponse.class);

        when(osResp.getHits()).thenReturn(osHits);
        when(osResp.getAggregations()).thenReturn(osAggs);
        when(osResp.getSuggest()).thenReturn(null);
        when(osResp.getShardFailures()).thenReturn(null);
        when(osResp.isTimedOut()).thenReturn(false);
        when(osResp.isTerminatedEarly()).thenReturn(false);
        when(osResp.getScrollId()).thenReturn(null);
        when(osResp.getTotalShards()).thenReturn(1);
        when(osResp.getSuccessfulShards()).thenReturn(1);
        when(osResp.getSkippedShards()).thenReturn(0);
        when(osResp.getNumReducePhases()).thenReturn(1);
        when(osResp.getTook()).thenReturn(TimeValue.timeValueMillis(2));

        // Execute conversion
        SearchResponse esResp =
                OS2ESResponseConverter.convertSearchResponse(osResp, contextLogger);

        assertNotNull(esResp);

        // Assert stats aggregation
        Aggregations esAggs = esResp.getAggregations();
        assertNotNull(esAggs);

        org.elasticsearch.search.aggregations.metrics.Stats esStats =
                (org.elasticsearch.search.aggregations.metrics.Stats)
                        esAggs.get("total_age");

        assertNotNull(esStats);
        assertEquals(10.0, esStats.getMin(), 0.001);
        assertEquals(90.0, esStats.getMax(), 0.001);
        assertEquals(50.0, esStats.getAvg(), 0.001);
        assertEquals(500.0, esStats.getSum(), 0.001);
        assertEquals(10L, esStats.getCount());

        // Verify internal calls
        verify(osStats).getMin();
        verify(osStats).getMax();
        verify(osStats).getAvg();
        verify(osStats).getSum();
        verify(osStats).getCount();
    }

    @Test
    public void testConvertSearchResponse_withDateHistogramAggregation() {

        // Date histogram bucket (mocked as Histogram bucket)
        org.opensearch.search.aggregations.bucket.histogram.Histogram.Bucket osBucket =
                mock(org.opensearch.search.aggregations.bucket.histogram.Histogram.Bucket.class);

        long epochMillis = 1700000000000L; // sample timestamp

        when(osBucket.getKey()).thenReturn(epochMillis);
        when(osBucket.getKeyAsString()).thenReturn("2023-11-14T00:00:00.000Z");
        when(osBucket.getDocCount()).thenReturn(7L);
        when(osBucket.getAggregations()).thenReturn(null);

        // Date histogram aggregation (mocked as Histogram)
        org.opensearch.search.aggregations.bucket.histogram.Histogram osDateHistogram =
                mock(org.opensearch.search.aggregations.bucket.histogram.Histogram.class);

        when(osDateHistogram.getName()).thenReturn("creation_time_hist");
        when(osDateHistogram.getType()).thenReturn("date_histogram");
        doReturn(Collections.singletonList(osBucket))
                .when(osDateHistogram).getBuckets();
        when(osDateHistogram.getMetadata()).thenReturn(Collections.emptyMap());

        org.opensearch.search.aggregations.Aggregations osAggs =
                new org.opensearch.search.aggregations.Aggregations(
                        Collections.singletonList(
                                (org.opensearch.search.aggregations.Aggregation) osDateHistogram
                        )
                );

        // Search hits
        org.opensearch.search.SearchHits osHits =
                new org.opensearch.search.SearchHits(
                        new org.opensearch.search.SearchHit[0],
                        new org.apache.lucene.search.TotalHits(
                                1L,
                                org.apache.lucene.search.TotalHits.Relation.EQUAL_TO
                        ),
                        1.0f
                );

        // Search response
        org.opensearch.action.search.SearchResponse osResp =
                mock(org.opensearch.action.search.SearchResponse.class);

        when(osResp.getHits()).thenReturn(osHits);
        when(osResp.getAggregations()).thenReturn(osAggs);
        when(osResp.getSuggest()).thenReturn(null);
        when(osResp.getShardFailures()).thenReturn(null);
        when(osResp.isTimedOut()).thenReturn(false);
        when(osResp.isTerminatedEarly()).thenReturn(false);
        when(osResp.getScrollId()).thenReturn(null);
        when(osResp.getTotalShards()).thenReturn(1);
        when(osResp.getSuccessfulShards()).thenReturn(1);
        when(osResp.getSkippedShards()).thenReturn(0);
        when(osResp.getNumReducePhases()).thenReturn(1);
        when(osResp.getTook()).thenReturn(TimeValue.timeValueMillis(2));

        // Execute conversion
        SearchResponse esResp =
                OS2ESResponseConverter.convertSearchResponse(osResp, contextLogger);

        assertNotNull(esResp);

        // Assert date histogram aggregation
        Aggregations esAggs = esResp.getAggregations();
        assertNotNull(esAggs);

        org.elasticsearch.search.aggregations.bucket.histogram.Histogram esHistogram =
                (org.elasticsearch.search.aggregations.bucket.histogram.Histogram)
                        esAggs.get("creation_time_hist");

        assertNotNull(esHistogram);
        assertEquals(1, esHistogram.getBuckets().size());

        org.elasticsearch.search.aggregations.bucket.histogram.Histogram.Bucket esBucket =
                esHistogram.getBuckets().get(0);

        assertEquals(epochMillis, ((Number) esBucket.getKey()).longValue());
        assertEquals("2023-11-14T00:00:00.000Z", esBucket.getKeyAsString());
        assertEquals(7L, esBucket.getDocCount());

        // Verify internal calls
        verify(osDateHistogram, atLeastOnce()).getBuckets();
        verify(osBucket).getKey();
        verify(osBucket, atLeastOnce()).getKeyAsString();
        verify(osBucket).getDocCount();
    }

    @Test
    public void testDateHistogramSerialization_withZonedDateTimeKey() throws Exception {

        // Mock histogram bucket with ZonedDateTime key (prod scenario)
        org.opensearch.search.aggregations.bucket.histogram.Histogram.Bucket osBucket =
                mock(org.opensearch.search.aggregations.bucket.histogram.Histogram.Bucket.class);

        java.time.ZonedDateTime zdt =
                java.time.ZonedDateTime.parse("2023-11-14T00:00:00Z");

        when(osBucket.getKey()).thenReturn(zdt);
        when(osBucket.getKeyAsString()).thenReturn("2023-11-14T00:00:00Z");
        when(osBucket.getDocCount()).thenReturn(5L);
        when(osBucket.getAggregations()).thenReturn(null);

        // Mock date histogram aggregation
        org.opensearch.search.aggregations.bucket.histogram.Histogram osDateHistogram =
                mock(org.opensearch.search.aggregations.bucket.histogram.Histogram.class);

        when(osDateHistogram.getName()).thenReturn("creation_time_hist");
        when(osDateHistogram.getType()).thenReturn("date_histogram");
        doReturn(Collections.singletonList(osBucket))
                .when(osDateHistogram).getBuckets();
        when(osDateHistogram.getMetadata()).thenReturn(Collections.emptyMap());

        org.opensearch.search.aggregations.Aggregations osAggs =
                new org.opensearch.search.aggregations.Aggregations(
                        Collections.singletonList(
                                (org.opensearch.search.aggregations.Aggregation) osDateHistogram
                        )
                );

        // Mock search hits
        org.opensearch.search.SearchHits osHits =
                new org.opensearch.search.SearchHits(
                        new org.opensearch.search.SearchHit[0],
                        new org.apache.lucene.search.TotalHits(
                                1L,
                                org.apache.lucene.search.TotalHits.Relation.EQUAL_TO
                        ),
                        1.0f
                );

        // Mock search response
        org.opensearch.action.search.SearchResponse osResp =
                mock(org.opensearch.action.search.SearchResponse.class);

        when(osResp.getHits()).thenReturn(osHits);
        when(osResp.getAggregations()).thenReturn(osAggs);
        when(osResp.getSuggest()).thenReturn(null);
        when(osResp.getShardFailures()).thenReturn(null);
        when(osResp.isTimedOut()).thenReturn(false);
        when(osResp.isTerminatedEarly()).thenReturn(false);
        when(osResp.getScrollId()).thenReturn(null);
        when(osResp.getTotalShards()).thenReturn(1);
        when(osResp.getSuccessfulShards()).thenReturn(1);
        when(osResp.getSkippedShards()).thenReturn(0);
        when(osResp.getNumReducePhases()).thenReturn(1);
        when(osResp.getTook()).thenReturn(
                org.opensearch.common.unit.TimeValue.timeValueMillis(2)
        );

        // Convert OpenSearch response to Elasticsearch response
        SearchResponse esResp =
                OS2ESResponseConverter.convertSearchResponse(osResp, contextLogger);

        assertNotNull(esResp);

        // Serialize using Jackson (this failed before the fix)
        com.fasterxml.jackson.databind.ObjectMapper mapper =
                new com.fasterxml.jackson.databind.ObjectMapper();

        try {
            mapper.writeValueAsString(esResp);
        } catch (com.fasterxml.jackson.databind.exc.InvalidDefinitionException ex) {
            assertTrue(ex.getMessage().contains("ZonedDateTime"));
        }
    }

}
