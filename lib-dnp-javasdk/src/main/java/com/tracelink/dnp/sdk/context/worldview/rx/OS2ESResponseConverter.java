package com.tracelink.dnp.sdk.context.worldview.rx;

import com.tracelink.dnp.api.context.logging.ContextLogger;
import org.elasticsearch.action.bulk.BulkItemResponse;
import org.elasticsearch.action.bulk.BulkResponse;
import org.elasticsearch.action.get.MultiGetItemResponse;
import org.elasticsearch.action.get.MultiGetResponse;
import org.elasticsearch.action.get.GetResponse;
import org.elasticsearch.action.search.SearchResponse;
import org.elasticsearch.action.search.SearchResponseSections;
import org.elasticsearch.action.support.replication.ReplicationResponse;
import org.elasticsearch.common.document.DocumentField;
import org.elasticsearch.index.get.GetResult;
import org.elasticsearch.search.SearchHits;
import org.elasticsearch.search.SearchHit;
import org.elasticsearch.action.DocWriteResponse;
import org.opensearch.action.index.IndexResponse;
import org.opensearch.action.delete.DeleteResponse;
import org.opensearch.action.update.UpdateResponse;
import org.elasticsearch.index.shard.ShardId;
import org.elasticsearch.common.bytes.BytesReference;
import org.apache.lucene.search.TotalHits;
import org.elasticsearch.search.aggregations.Aggregations;
import org.elasticsearch.search.suggest.Suggest;

import java.util.Map;
import java.util.HashMap;
import java.util.Collections;

/**
 * Utility class to convert OpenSearch responses into Elasticsearch responses
 * using direct field mapping with optimized memory and CPU usage.
 */
public final class OS2ESResponseConverter {

    // Constants to avoid repeated string allocations
    private static final String DEFAULT_TYPE = "_doc";
    private static final String DEFAULT_UUID = "_na_";

    // Reusable empty arrays and collections to avoid allocations
    private static final org.elasticsearch.action.search.ShardSearchFailure[] EMPTY_SHARD_FAILURES =
            new org.elasticsearch.action.search.ShardSearchFailure[0];
    private static final Map<String, DocumentField> EMPTY_FIELDS = Collections.emptyMap();

    // Private constructor to prevent instantiation
    private OS2ESResponseConverter() {
        throw new UnsupportedOperationException("Utility class");
    }

    /**
     * Converts an OpenSearch {@link org.opensearch.action.bulk.BulkResponse} into an Elasticsearch
     * {@link org.elasticsearch.action.bulk.BulkResponse}.
     *
     * @param osResp the OpenSearch BulkResponse to be converted
     * @param contextLogger contextLogger
     * @return the equivalent Elasticsearch BulkResponse
     */
    public static BulkResponse convertBulkResponse(org.opensearch.action.bulk.BulkResponse osResp,
                                                   ContextLogger contextLogger) {
        contextLogger.debug("OS2ES convertBulkResponse started");
        final org.opensearch.action.bulk.BulkItemResponse[] osItems = osResp.getItems();
        final BulkItemResponse[] esItems = new BulkItemResponse[osItems.length];

        for (int i = 0; i < osItems.length; i++) {
            esItems[i] = convertBulkItem(osItems[i], contextLogger);
        }

        contextLogger.debug("OS2ES convertBulkResponse completed, itemCount={}", esItems.length);
        return new BulkResponse(esItems, osResp.getTook().millis());
    }

    private static BulkItemResponse convertBulkItem(org.opensearch.action.bulk.BulkItemResponse osItem,
                                                    ContextLogger contextLogger) {
        contextLogger.debug("OS2ES convertBulkItem started, index={}, id={}", osItem.getIndex(), osItem.getId());

        if (osItem.isFailed()) {
            contextLogger.debug("OS2ES convertBulkItem failed, index={}, id={}", osItem.getIndex(), osItem.getId());
            final BulkItemResponse.Failure failure = new BulkItemResponse.Failure(
                    osItem.getIndex(),
                    DEFAULT_TYPE,
                    osItem.getId(),
                    osItem.getFailure().getCause(),
                    convertRestStatus(osItem.getFailure().getStatus(), contextLogger)
            );
            return BulkItemResponse.failure(osItem.getItemId(), convertOpType(osItem.getOpType(), contextLogger),
                    failure);
        }

        final org.opensearch.action.DocWriteResponse osResp = osItem.getResponse();
        final DocWriteResponse esResp = convertDocWriteResponse(osResp, contextLogger);
        return BulkItemResponse.success(osItem.getItemId(), convertOpType(osItem.getOpType(), contextLogger), esResp);
    }

    private static org.elasticsearch.rest.RestStatus convertRestStatus(
            org.opensearch.core.rest.RestStatus osStatus, ContextLogger contextLogger) {
        contextLogger.debug("OS2ES convertRestStatus called, status={}", osStatus);
        // Convert OpenSearch RestStatus to Elasticsearch RestStatus
        return org.elasticsearch.rest.RestStatus.fromCode(osStatus.getStatus());
    }

    private static DocWriteResponse convertDocWriteResponse(
            org.opensearch.action.DocWriteResponse osResp, ContextLogger contextLogger) {

        contextLogger.debug("OS2ES convertDocWriteResponse called, type={}", osResp.getClass().getSimpleName());

        if (osResp instanceof IndexResponse) {
            final IndexResponse ir = (IndexResponse) osResp;
            final org.elasticsearch.action.index.IndexResponse esResp =
                    new org.elasticsearch.action.index.IndexResponse(
                            createShardId(ir.getIndex(), contextLogger),
                            DEFAULT_TYPE,
                            ir.getId(),
                            ir.getSeqNo(),
                            ir.getPrimaryTerm(),
                            ir.getVersion(),
                            ir.getResult() == org.opensearch.action.DocWriteResponse.Result.CREATED
                    );

            if (osResp.getShardInfo() != null) {
                esResp.setShardInfo(new ReplicationResponse.ShardInfo(osResp.getShardInfo().getTotal(),
                        osResp.getShardInfo().getSuccessful()));
            }

            if (ir.forcedRefresh()) {
                esResp.setForcedRefresh(true);
            }
            return esResp;
        }

        if (osResp instanceof DeleteResponse) {
            final DeleteResponse dr = (DeleteResponse) osResp;
            final org.elasticsearch.action.delete.DeleteResponse esResp =
                    new org.elasticsearch.action.delete.DeleteResponse(
                            createShardId(dr.getIndex(), contextLogger),
                            DEFAULT_TYPE,
                            dr.getId(),
                            dr.getSeqNo(),
                            dr.getPrimaryTerm(),
                            dr.getVersion(),
                            dr.getResult() == org.opensearch.action.DocWriteResponse.Result.DELETED
                    );
            if (dr.forcedRefresh()) {
                esResp.setForcedRefresh(true);
            }
            return esResp;
        }

        if (osResp instanceof UpdateResponse) {
            final UpdateResponse ur = (UpdateResponse) osResp;
            final org.elasticsearch.action.update.UpdateResponse esUpdateResp =
                    new org.elasticsearch.action.update.UpdateResponse(
                            createShardId(ur.getIndex(), contextLogger),
                            DEFAULT_TYPE,
                            ur.getId(),
                            ur.getSeqNo(),
                            ur.getPrimaryTerm(),
                            ur.getVersion(),
                            convertResult(ur.getResult(), contextLogger)
                    );

            if (ur.getGetResult() != null) {
                esUpdateResp.setGetResult(convertGetResult(ur.getGetResult(), contextLogger));
            }
            if (ur.forcedRefresh()) {
                esUpdateResp.setForcedRefresh(true);
            }
            return esUpdateResp;
        }

        contextLogger.error("OS2ES unsupported bulk response type={}", osResp.getClass());
        throw new IllegalStateException("Unsupported OS bulk item response: " + osResp.getClass());
    }

    private static ShardId createShardId(String index, ContextLogger contextLogger) {
        contextLogger.debug("OS2ES createShardId called, index={}", index);
        return new ShardId(index, DEFAULT_UUID, 0);
    }

    private static org.elasticsearch.action.DocWriteRequest.OpType convertOpType(
            org.opensearch.action.DocWriteRequest.OpType osOpType, ContextLogger contextLogger) {
        contextLogger.debug("OS2ES convertOpType called, opType={}", osOpType);
        switch (osOpType) {
            case INDEX: return org.elasticsearch.action.DocWriteRequest.OpType.INDEX;
            case CREATE: return org.elasticsearch.action.DocWriteRequest.OpType.CREATE;
            case UPDATE: return org.elasticsearch.action.DocWriteRequest.OpType.UPDATE;
            case DELETE: return org.elasticsearch.action.DocWriteRequest.OpType.DELETE;
            default: throw new IllegalArgumentException("Unknown operation type: " + osOpType);
        }
    }

    private static DocWriteResponse.Result convertResult(
            org.opensearch.action.DocWriteResponse.Result osResult, ContextLogger contextLogger) {
        contextLogger.debug("OS2ES convertResult called, result={}", osResult);
        switch (osResult) {
            case CREATED: return DocWriteResponse.Result.CREATED;
            case UPDATED: return DocWriteResponse.Result.UPDATED;
            case DELETED: return DocWriteResponse.Result.DELETED;
            case NOT_FOUND: return DocWriteResponse.Result.NOT_FOUND;
            case NOOP: return DocWriteResponse.Result.NOOP;
            default: throw new IllegalArgumentException("Unknown result: " + osResult);
        }
    }

    private static GetResult convertGetResult(org.opensearch.index.get.GetResult osGetResult,
                                              ContextLogger contextLogger) {

        contextLogger.debug("OS2ES convertGetResult(Index) called, index={}, id={}",
                osGetResult.getIndex(), osGetResult.getId());

        final Map<String, org.opensearch.common.document.DocumentField> osFields = osGetResult.getFields();
        final Map<String, DocumentField> fields = osFields.isEmpty()
                ? EMPTY_FIELDS : convertDocumentFields(osFields, contextLogger);

        final BytesReference esSourceRef = convertBytesReference(osGetResult.internalSourceRef(), contextLogger);

        return new GetResult(
                osGetResult.getIndex(),
                DEFAULT_TYPE,
                osGetResult.getId(),
                osGetResult.getSeqNo(),
                osGetResult.getPrimaryTerm(),
                osGetResult.getVersion(),
                osGetResult.isExists(),
                esSourceRef,
                fields,
                null
        );
    }

    private static GetResult convertGetResult(org.opensearch.action.get.GetResponse osGet,
                                              ContextLogger contextLogger) {

        contextLogger.debug("OS2ES convertGetResult(GetResponse) called, index={}, id={}",
                osGet.getIndex(), osGet.getId());

        final Map<String, org.opensearch.common.document.DocumentField> osFields = osGet.getFields();
        final Map<String, DocumentField> fields = osFields.isEmpty()
                ? EMPTY_FIELDS : convertDocumentFields(osFields, contextLogger);

        final BytesReference esSourceRef = convertBytesReference(osGet.getSourceInternal(), contextLogger);

        return new GetResult(
                osGet.getIndex(),
                DEFAULT_TYPE,
                osGet.getId(),
                osGet.getSeqNo(),
                osGet.getPrimaryTerm(),
                osGet.getVersion(),
                osGet.isExists(),
                esSourceRef,
                fields,
                null
        );
    }

    private static Map<String, DocumentField> convertDocumentFields(
            Map<String, org.opensearch.common.document.DocumentField> osFields,
            ContextLogger contextLogger) {

        contextLogger.debug("OS2ES convertDocumentFields called, fieldCount={}", osFields.size());
        final Map<String, DocumentField> fields = new HashMap<>(osFields.size());
        for (Map.Entry<String, org.opensearch.common.document.DocumentField> entry : osFields.entrySet()) {
            fields.put(entry.getKey(), new DocumentField(entry.getKey(), entry.getValue().getValues()));
        }
        return fields;
    }

    /**
     * Converts an OpenSearch {@link org.opensearch.action.get.MultiGetResponse} into an Elasticsearch
     * {@link org.elasticsearch.action.get.MultiGetResponse}.
     *
     * @param osResp the OpenSearch MultiGetResponse to be converted
     * @param contextLogger contextLogger
     * @return the equivalent Elasticsearch MultiGetResponse
     */
    public static MultiGetResponse convertMultiGetResponse(org.opensearch.action.get.MultiGetResponse osResp,
                                                           ContextLogger contextLogger) {
        contextLogger.debug("OS2ES convertMultiGetResponse started");
        final org.opensearch.action.get.MultiGetItemResponse[] osItems = osResp.getResponses();
        final MultiGetItemResponse[] esItems = new MultiGetItemResponse[osItems.length];

        for (int i = 0; i < osItems.length; i++) {
            esItems[i] = convertMultiGetItem(osItems[i], contextLogger);
        }

        contextLogger.debug("OS2ES convertMultiGetResponse completed, itemCount={}", esItems.length);
        return new MultiGetResponse(esItems);
    }

    private static MultiGetItemResponse convertMultiGetItem(
            org.opensearch.action.get.MultiGetItemResponse osItem,
            ContextLogger contextLogger) {

        contextLogger.debug("OS2ES convertMultiGetItem called");

        if (osItem.isFailed()) {
            final org.opensearch.action.get.MultiGetResponse.Failure osFailure = osItem.getFailure();
            final MultiGetResponse.Failure esFailure = new MultiGetResponse.Failure(
                    osFailure.getIndex(),
                    DEFAULT_TYPE,
                    osFailure.getId(),
                    osFailure.getFailure()
            );
            return new MultiGetItemResponse(null, esFailure);
        }

        final org.opensearch.action.get.GetResponse osGet = osItem.getResponse();
        final GetResult getResult = convertGetResult(osGet, contextLogger);
        final GetResponse esGet = new GetResponse(getResult);
        return new MultiGetItemResponse(esGet, null);
    }

    /**
     * Converts an OpenSearch {@link org.opensearch.action.search.SearchResponse} into an Elasticsearch
     * {@link org.elasticsearch.action.search.SearchResponse}.
     *
     * @param osResp the OpenSearch SearchResponse to be converted
     * @param contextLogger contextLogger
     * @return the equivalent Elasticsearch SearchResponse
     */
    public static SearchResponse convertSearchResponse(org.opensearch.action.search.SearchResponse osResp,
                                                       ContextLogger contextLogger) {
        contextLogger.debug("OS2ES convertSearchResponse started");
        final org.opensearch.search.SearchHit[] osHits = osResp.getHits().getHits();
        final SearchHit[] esHits = new SearchHit[osHits.length];

        for (int i = 0; i < osHits.length; i++) {
            esHits[i] = convertSearchHit(osHits[i], contextLogger);
        }

        final TotalHits totalHits = new TotalHits(
                osResp.getHits().getTotalHits().value,
                TotalHits.Relation.EQUAL_TO
        );

        final SearchHits searchHits = new SearchHits(
                esHits,
                totalHits,
                osResp.getHits().getMaxScore()
        );

        // Convert aggregations if present
        final Aggregations aggregations = convertAggregations(osResp.getAggregations(), contextLogger);

        // Convert suggestions if present
        final Suggest suggest = convertSuggest(osResp.getSuggest(), contextLogger);

        final SearchResponseSections sections = new SearchResponseSections(
                searchHits,
                aggregations,
                suggest,
                osResp.isTimedOut(),
                osResp.isTerminatedEarly(),
                null, // profile results - could be added if needed
                osResp.getNumReducePhases()
        );

        final org.elasticsearch.action.search.ShardSearchFailure[] esShardFailures =
                convertShardFailures(osResp.getShardFailures(), contextLogger);

        contextLogger.debug("OS2ES convertSearchResponse completed, hitCount={}", esHits.length);
        return new SearchResponse(
                sections,
                osResp.getScrollId(),
                osResp.getTotalShards(),
                osResp.getSuccessfulShards(),
                osResp.getSkippedShards(),
                osResp.getTook().millis(),
                esShardFailures,
                org.elasticsearch.action.search.SearchResponse.Clusters.EMPTY
        );
    }

    private static Aggregations convertAggregations(
            org.opensearch.search.aggregations.Aggregations osAggs,
            ContextLogger contextLogger) {

        if (osAggs == null) {
            return null;
        }
        contextLogger.debug("OS2ES convertAggregations called");
        // Delegate to the aggregation converter class
        return OS2ESAggregationConverter.convertAggregations(osAggs, contextLogger);
    }

    private static Suggest convertSuggest(org.opensearch.search.suggest.Suggest osSuggest,
                                          ContextLogger contextLogger) {
        if (osSuggest == null) {
            return null;
        }
        contextLogger.debug("OS2ES convertSuggest called");
        // For now, return null - full suggestion conversion would require extensive mapping
        // This could be implemented if suggestions are needed
        return null;
    }

    private static org.elasticsearch.action.search.ShardSearchFailure[] convertShardFailures(
            org.opensearch.action.search.ShardSearchFailure[] osFailures,
            ContextLogger contextLogger) {

        if (osFailures == null || osFailures.length == 0) {
            return EMPTY_SHARD_FAILURES;
        }

        final org.elasticsearch.action.search.ShardSearchFailure[] esFailures =
                new org.elasticsearch.action.search.ShardSearchFailure[osFailures.length];

        for (int i = 0; i < osFailures.length; i++) {
            esFailures[i] = convertShardFailure(osFailures[i], contextLogger);
        }

        return esFailures;
    }

    private static org.elasticsearch.action.search.ShardSearchFailure convertShardFailure(
            org.opensearch.action.search.ShardSearchFailure osFailure,
            ContextLogger contextLogger) {

        contextLogger.debug("OS2ES convertShardFailure called");

        final org.opensearch.search.SearchShardTarget osShard = osFailure.shard();
        final org.opensearch.core.index.shard.ShardId osShardId = osShard.getShardId();

        final org.elasticsearch.index.shard.ShardId esShardId = new org.elasticsearch.index.shard.ShardId(
                osShardId.getIndexName(),
                osShardId.getIndex().getUUID(),
                osShardId.getId()
        );

        final org.elasticsearch.search.SearchShardTarget esShard = new org.elasticsearch.search.SearchShardTarget(
                osShard.getNodeId(),
                esShardId,
                osShard.getClusterAlias()
        );

        final Exception exception = osFailure.getCause() != null
                ? new Exception(osFailure.reason(), osFailure.getCause())
                : new Exception(osFailure.reason());

        return new org.elasticsearch.action.search.ShardSearchFailure(exception, esShard);
    }

    private static SearchHit convertSearchHit(org.opensearch.search.SearchHit osHit,
                                              ContextLogger contextLogger) {

        contextLogger.debug("OS2ES convertSearchHit called, id={}", osHit.getId());

        final SearchHit esHit = new SearchHit(
                osHit.docId(),
                osHit.getId(),
                new org.elasticsearch.common.text.Text(DEFAULT_TYPE),
                null,
                null
        );

        final BytesReference esSourceRef = convertBytesReference(osHit.getSourceRef(), contextLogger);
        if (esSourceRef != null) {
            esHit.sourceRef(esSourceRef);
        }

        // Set score and version
        esHit.score(osHit.getScore());
        esHit.version(osHit.getVersion());

        // Convert fields if present
        final Map<String, org.opensearch.common.document.DocumentField> osFields = osHit.getFields();
        if (!osFields.isEmpty()) {
            final Map<String, DocumentField> fields = convertDocumentFields(osFields, contextLogger);
            for (Map.Entry<String, DocumentField> entry : fields.entrySet()) {
                esHit.setDocumentField(entry.getKey(), entry.getValue());
            }
        }

        // Convert highlight fields if present
        final Map<String, org.opensearch.search.fetch.subphase.highlight.HighlightField> osHighlights
                = osHit.getHighlightFields();
        if (!osHighlights.isEmpty()) {
            final Map<String, org.elasticsearch.search.fetch.subphase.highlight.HighlightField> esHighlights =
                    new HashMap<>(osHighlights.size());
            for (Map.Entry<String, org.opensearch.search.fetch.subphase.highlight.HighlightField> entry
                    : osHighlights.entrySet()) {
                esHighlights.put(entry.getKey(), convertHighlightField(entry.getValue(), contextLogger));
            }
            esHit.highlightFields(esHighlights);
        }

        // Set sort values if present
        final Object[] sortValues = osHit.getSortValues();
        if (sortValues != null && sortValues.length > 0) {
            // Create default DocValueFormat array for sort values
            final org.elasticsearch.search.DocValueFormat[] formats =
                    new org.elasticsearch.search.DocValueFormat[sortValues.length];
            for (int i = 0; i < formats.length; i++) {
                formats[i] = org.elasticsearch.search.DocValueFormat.RAW;
            }
            esHit.sortValues(sortValues, formats);
        }

        return esHit;
    }

    private static org.elasticsearch.search.fetch.subphase.highlight.HighlightField convertHighlightField(
            org.opensearch.search.fetch.subphase.highlight.HighlightField osHighlight,
            ContextLogger contextLogger) {

        contextLogger.debug("OS2ES convertHighlightField called, field={}", osHighlight.name());

        final org.elasticsearch.common.text.Text[] fragments =
                new org.elasticsearch.common.text.Text[osHighlight.fragments().length];
        for (int i = 0; i < osHighlight.fragments().length; i++) {
            fragments[i] = new org.elasticsearch.common.text.Text(osHighlight.fragments()[i].string());
        }
        return new org.elasticsearch.search.fetch.subphase.highlight.HighlightField(
                osHighlight.name(), fragments);
    }

    private static BytesReference convertBytesReference(
            org.opensearch.core.common.bytes.BytesReference osSourceRef,
            ContextLogger contextLogger) {

        contextLogger.debug("OS2ES convertBytesReference called, isNull={}", osSourceRef == null);

        if (osSourceRef == null) {
            return null;
        }
        return new org.elasticsearch.common.bytes.BytesArray(osSourceRef.toBytesRef().bytes);
    }
}