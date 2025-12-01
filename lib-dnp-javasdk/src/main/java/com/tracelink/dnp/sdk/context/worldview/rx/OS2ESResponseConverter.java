package com.tracelink.dnp.sdk.context.worldview.rx;

import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.sdk.logging.DnpLoggerFactory;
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

import java.util.ArrayList;
import java.util.Map;
import java.util.HashMap;
import java.util.Collections;

/**
 * Utility class to convert OpenSearch responses into Elasticsearch responses
 * using direct field mapping with optimized memory and CPU usage.
 */
public final class OS2ESResponseConverter {

    private static final ContextLogger LOGGER = DnpLoggerFactory
            .builder().createLogger(OS2ESResponseConverter.class);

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
     * @return the equivalent Elasticsearch BulkResponse
     */
    public static BulkResponse convertBulkResponse(org.opensearch.action.bulk.BulkResponse osResp) {
        final org.opensearch.action.bulk.BulkItemResponse[] osItems = osResp.getItems();
        final BulkItemResponse[] esItems = new BulkItemResponse[osItems.length];

        for (int i = 0; i < osItems.length; i++) {
            esItems[i] = convertBulkItem(osItems[i]);
        }

        return new BulkResponse(esItems, osResp.getTook().millis());
    }

    private static BulkItemResponse convertBulkItem(org.opensearch.action.bulk.BulkItemResponse osItem) {
        if (osItem.isFailed()) {
            final BulkItemResponse.Failure failure = new BulkItemResponse.Failure(
                    osItem.getIndex(),
                    DEFAULT_TYPE,
                    osItem.getId(),
                    osItem.getFailure().getCause(),
                    convertRestStatus(osItem.getFailure().getStatus())
            );
            return new BulkItemResponse(osItem.getItemId(), convertOpType(osItem.getOpType()), failure);
        }

        final org.opensearch.action.DocWriteResponse osResp = osItem.getResponse();
        final DocWriteResponse esResp = convertDocWriteResponse(osResp);
        return new BulkItemResponse(osItem.getItemId(), convertOpType(osItem.getOpType()), esResp);
    }

    private static org.elasticsearch.rest.RestStatus convertRestStatus(org.opensearch.core.rest.RestStatus osStatus) {
        // Convert OpenSearch RestStatus to Elasticsearch RestStatus
        return org.elasticsearch.rest.RestStatus.fromCode(osStatus.getStatus());
    }

    private static DocWriteResponse convertDocWriteResponse(org.opensearch.action.DocWriteResponse osResp) {
        if (osResp instanceof IndexResponse) {
            final IndexResponse ir = (IndexResponse) osResp;
            final org.elasticsearch.action.index.IndexResponse esResp =
                    new org.elasticsearch.action.index.IndexResponse(
                    createShardId(ir.getIndex()),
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

            // Set forced refresh if available
            if (ir.forcedRefresh()) {
                esResp.setForcedRefresh(true);
            }
            return esResp;
        }

        if (osResp instanceof DeleteResponse) {
            final DeleteResponse dr = (DeleteResponse) osResp;
            final org.elasticsearch.action.delete.DeleteResponse esResp =
                    new org.elasticsearch.action.delete.DeleteResponse(
                    createShardId(dr.getIndex()),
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
                            createShardId(ur.getIndex()),
                            DEFAULT_TYPE,
                            ur.getId(),
                            ur.getSeqNo(),
                            ur.getPrimaryTerm(),
                            ur.getVersion(),
                            convertResult(ur.getResult())
                    );

            if (ur.getGetResult() != null) {
                esUpdateResp.setGetResult(convertGetResult(ur.getGetResult()));
            }
            if (ur.forcedRefresh()) {
                esUpdateResp.setForcedRefresh(true);
            }
            return esUpdateResp;
        }

        throw new IllegalStateException("Unsupported OS bulk item response: " + osResp.getClass());
    }

    private static ShardId createShardId(String index) {
        return new ShardId(index, DEFAULT_UUID, 0);
    }

    private static org.elasticsearch.action.DocWriteRequest.OpType convertOpType(
            org.opensearch.action.DocWriteRequest.OpType osOpType) {
        switch (osOpType) {
            case INDEX: return org.elasticsearch.action.DocWriteRequest.OpType.INDEX;
            case CREATE: return org.elasticsearch.action.DocWriteRequest.OpType.CREATE;
            case UPDATE: return org.elasticsearch.action.DocWriteRequest.OpType.UPDATE;
            case DELETE: return org.elasticsearch.action.DocWriteRequest.OpType.DELETE;
            default: throw new IllegalArgumentException("Unknown operation type: " + osOpType);
        }
    }

    private static DocWriteResponse.Result convertResult(org.opensearch.action.DocWriteResponse.Result osResult) {
        switch (osResult) {
            case CREATED: return DocWriteResponse.Result.CREATED;
            case UPDATED: return DocWriteResponse.Result.UPDATED;
            case DELETED: return DocWriteResponse.Result.DELETED;
            case NOT_FOUND: return DocWriteResponse.Result.NOT_FOUND;
            case NOOP: return DocWriteResponse.Result.NOOP;
            default: throw new IllegalArgumentException("Unknown result: " + osResult);
        }
    }

    private static GetResult convertGetResult(org.opensearch.index.get.GetResult osGetResult) {
        final Map<String, org.opensearch.common.document.DocumentField> osFields = osGetResult.getFields();
        final Map<String, DocumentField> fields = osFields.isEmpty()
                ? EMPTY_FIELDS : convertDocumentFields(osFields);

        final BytesReference esSourceRef = convertBytesReference(osGetResult.internalSourceRef());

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
                null // metadata fields - could be added if needed
        );
    }

    private static GetResult convertGetResult(org.opensearch.action.get.GetResponse osGet) {
        final Map<String, org.opensearch.common.document.DocumentField> osFields = osGet.getFields();
        final Map<String, DocumentField> fields = osFields.isEmpty()
                ? EMPTY_FIELDS : convertDocumentFields(osFields);

        final BytesReference esSourceRef = convertBytesReference(osGet.getSourceInternal());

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
            Map<String, org.opensearch.common.document.DocumentField> osFields) {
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
     * @return the equivalent Elasticsearch MultiGetResponse
     */
    public static MultiGetResponse convertMultiGetResponse(org.opensearch.action.get.MultiGetResponse osResp) {
        final org.opensearch.action.get.MultiGetItemResponse[] osItems = osResp.getResponses();
        final MultiGetItemResponse[] esItems = new MultiGetItemResponse[osItems.length];

        for (int i = 0; i < osItems.length; i++) {
            esItems[i] = convertMultiGetItem(osItems[i]);
        }

        return new MultiGetResponse(esItems);
    }

    private static MultiGetItemResponse convertMultiGetItem(org.opensearch.action.get.MultiGetItemResponse osItem) {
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
        final GetResult getResult = convertGetResult(osGet);
        final GetResponse esGet = new GetResponse(getResult);
        return new MultiGetItemResponse(esGet, null);
    }

    /**
     * Converts an OpenSearch {@link org.opensearch.action.search.SearchResponse} into an Elasticsearch
     * {@link org.elasticsearch.action.search.SearchResponse}.
     *
     * @param osResp the OpenSearch SearchResponse to be converted
     * @return the equivalent Elasticsearch SearchResponse
     */
    public static SearchResponse convertSearchResponse(org.opensearch.action.search.SearchResponse osResp) {
        final org.opensearch.search.SearchHit[] osHits = osResp.getHits().getHits();
        final SearchHit[] esHits = new SearchHit[osHits.length];

        for (int i = 0; i < osHits.length; i++) {
            esHits[i] = convertSearchHit(osHits[i]);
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
        final Aggregations aggregations = convertAggregations(osResp.getAggregations());

        // Convert suggestions if present
        final Suggest suggest = convertSuggest(osResp.getSuggest());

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
                convertShardFailures(osResp.getShardFailures());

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

    private static Aggregations convertAggregations(org.opensearch.search.aggregations.Aggregations osAggs) {
        if (osAggs == null) {
            return null;
        }

        // Convert the aggregations list from OpenSearch to Elasticsearch format
        java.util.List<org.elasticsearch.search.aggregations.Aggregation> esAggList = new ArrayList<>();

        for (org.opensearch.search.aggregations.Aggregation osAgg : osAggs) {
            // Create an enhanced wrapper that properly handles aggregation value
            org.elasticsearch.search.aggregations.Aggregation esAgg = new ElasticsearchAggregationWrapper(osAgg);
            esAggList.add(esAgg);
        }

        return new org.elasticsearch.search.aggregations.Aggregations(esAggList);
    }

    /**
     * Enhanced wrapper to adapt OpenSearch aggregations to Elasticsearch aggregations interface
     * with proper handling of aggregation values and value_as_string fields
     */
    private static class ElasticsearchAggregationWrapper implements org.elasticsearch.search.aggregations.Aggregation {
        private final org.opensearch.search.aggregations.Aggregation osAggregation;
        private final Object value;
        private final String valueAsString;

        public ElasticsearchAggregationWrapper(org.opensearch.search.aggregations.Aggregation osAggregation) {
            this.osAggregation = osAggregation;

            // Extract value and value_as_string during construction
            Map<String, Object> extractedData = extractAggregationData(osAggregation);
            this.value = extractedData.get("value");
            this.valueAsString = (String) extractedData.get("value_as_string");
        }

        @Override
        public String getName() {
            return osAggregation.getName();
        }

        @Override
        public String getType() {
            return osAggregation.getType();
        }

        @Override
        public Map<String, Object> getMetadata() {
            // Return null if metadata is null or empty
            Map<String, Object> metadata = osAggregation.getMetadata();
            return (metadata != null && !metadata.isEmpty()) ? metadata : null;
        }

        /**
         * Gets the aggregation value if this is a single-value aggregation
         */
        public Object getValue() {
            return value;
        }

        /**
         * Gets the value_as_string if available
         */
        public String getValueAsString() {
            return valueAsString;
        }

        @Override
        public org.elasticsearch.common.xcontent.XContentBuilder toXContent(
                org.elasticsearch.common.xcontent.XContentBuilder builder,
                org.elasticsearch.common.xcontent.ToXContent.Params params) throws java.io.IOException {

            builder.startObject(getName());

            // Always include metadata field, even if empty
            Map<String, Object> metadata = getMetadata();
            if (metadata == null || metadata.isEmpty()) {
                builder.nullField("meta");
            } else {
                builder.field("meta", metadata);
            }

            // Add value if present
            if (value != null) {
                if (value instanceof Number) {
                    builder.field("value", (Number) value);
                } else if (value instanceof String) {
                    builder.field("value", (String) value);
                } else if (value instanceof Boolean) {
                    builder.field("value", (Boolean) value);
                } else {
                    builder.field("value", value.toString());
                }
            }

            // Add value_as_string if present
            if (valueAsString != null) {
                builder.field("value_as_string", valueAsString);
            }

            builder.endObject();
            return builder;
        }

        /**
         * Extracts aggregation data from OpenSearch aggregation using reflection and common patterns
         */
        private Map<String, Object> extractAggregationData(org.opensearch.search.aggregations.Aggregation osAgg) {
            Map<String, Object> data = new HashMap<>();
            String className = osAgg.getClass().getSimpleName();

            try {
                // Handle single-value metric aggregations (both Internal and Parsed variants)
                if (isSingleValueMetricAggregation(className)) {
                    extractSingleValueMetric(osAgg, data);
                // Handle multi-value metric aggregations (Stats, ExtendedStats, Percentiles)
                } else if (isMultiValueMetricAggregation(className)) {
                    extractMultiValueMetric(osAgg, data, className);
                    // Handle bucket aggregations (Terms, Histogram, DateHistogram, etc.)
                } else if (isBucketAggregation(className)) {
                    extractBucketAggregation(osAgg, data);
                    // Handle pipeline aggregations
                } else if (isPipelineAggregation(className)) {
                    extractPipelineAggregation(osAgg, data, className);
                    // Handle specialized aggregations
                } else if (isSpecializedAggregation(className)) {
                    extractSpecializedAggregation(osAgg, data, className);
                    // Generic fallback - try common methods
                } else {
                    extractGenericAggregation(osAgg, data);
                }

            } catch (Exception e) {
                LOGGER.debug("Error extracting aggregation data for: " + osAgg.getName() + " (class: "
                        + className + ")", e);
            }

            return data;
        }

        /**
         * Checks if this is a single-value metric aggregation
         */
        private boolean isSingleValueMetricAggregation(String className) {
            return className.contains("Avg") || className.contains("Sum")
                    || className.contains("Min") || className.contains("Max")
                    || className.contains("ValueCount") || className.contains("Cardinality")
                    || className.contains("WeightedAvg");
        }

        /**
         * Checks if this is a multi-value metric aggregation
         */
        private boolean isMultiValueMetricAggregation(String className) {
            return className.contains("Stats") || className.contains("Percentiles")
                    || className.contains("PercentileRanks") || className.contains("GeoBounds")
                    || className.contains("GeoCentroid") || className.contains("TopHits");
        }

        /**
         * Checks if this is a bucket aggregation
         */
        private boolean isBucketAggregation(String className) {
            return className.contains("Terms") || className.contains("Histogram")
                    || className.contains("Range") || className.contains("Filter")
                    || className.contains("Nested") || className.contains("Global")
                    || className.contains("Missing") || className.contains("Sampler")
                    || className.contains("Composite");
        }

        /**
         * Checks if this is a pipeline aggregation
         */
        private boolean isPipelineAggregation(String className) {
            return className.contains("Bucket") || className.contains("Derivative")
                    || className.contains("MovingAvg") || className.contains("MovingFn")
                    || className.contains("CumulativeSum") || className.contains("SerialDiff");
        }

        /**
         * Checks if this is a specialized aggregation
         */
        private boolean isSpecializedAggregation(String className) {
            return className.contains("Significant") || className.contains("Rare")
                    || className.contains("Matrix") || className.contains("Categorize");
        }

        /**
         * Extracts data from single-value metric aggregations
         */
        private void extractSingleValueMetric(org.opensearch.search.aggregations.Aggregation osAgg, Map<String,
                Object> data) {
            // Try multiple method names for getValue()
            Object value = tryInvokeMethod(osAgg, "getValue", "value", "getCount", "count");
            if (value != null) {
                data.put("value", value);
            }

            // Try to get value_as_string
            Object valueAsString = tryInvokeMethod(osAgg, "getValueAsString", "valueAsString");
            if (valueAsString != null) {
                data.put("value_as_string", valueAsString);
            }
        }

        /**
         * Extracts data from multi-value metric aggregations
         */
        private void extractMultiValueMetric(org.opensearch.search.aggregations.Aggregation osAgg, Map<String,
                Object> data, String className) {
            if (className.contains("Stats")) {
                // For stats aggregations, we might want to extract specific values
                // For now, just try to get a primary value
                Object value = tryInvokeMethod(osAgg, "getAvg", "avg", "getSum", "sum");
                if (value != null) {
                    data.put("value", value);
                }
            } else {
                // For other multi-value aggregations, try to get a representative value
                Object value = tryInvokeMethod(osAgg, "getValue", "value");
                if (value != null) {
                    data.put("value", value);
                }
            }

            // Try to get value_as_string for any multi-value aggregation
            Object valueAsString = tryInvokeMethod(osAgg, "getValueAsString", "valueAsString");
            if (valueAsString != null) {
                data.put("value_as_string", valueAsString);
            }
        }

        /**
         * Extracts data from bucket aggregations
         */
        private void extractBucketAggregation(org.opensearch.search.aggregations.Aggregation osAgg, Map<String,
                Object> data) {
            // For bucket aggregations, we typically don't have a single value
            // But some might have doc counts or other summary values
            Object docCount = tryInvokeMethod(osAgg, "getDocCount", "docCount");
            if (docCount != null) {
                data.put("value", docCount);
            }
        }

        /**
         * Extracts data from pipeline aggregations
         */
        private void extractPipelineAggregation(org.opensearch.search.aggregations.Aggregation osAgg, Map<String,
                Object> data, String className) {
            // Most pipeline aggregations have a value
            Object value = tryInvokeMethod(osAgg, "getValue", "value");
            if (value != null) {
                data.put("value", value);
            }

            Object valueAsString = tryInvokeMethod(osAgg, "getValueAsString", "valueAsString");
            if (valueAsString != null) {
                data.put("value_as_string", valueAsString);
            }
        }

        /**
         * Extracts data from specialized aggregations
         */
        private void extractSpecializedAggregation(org.opensearch.search.aggregations.Aggregation osAgg, Map<String,
                Object> data, String className) {
            // Try to get a representative value for specialized aggregations
            Object value = tryInvokeMethod(osAgg, "getValue", "value", "getResult", "result");
            if (value != null) {
                data.put("value", value);
            }

            Object valueAsString = tryInvokeMethod(osAgg, "getValueAsString", "valueAsString");
            if (valueAsString != null) {
                data.put("value_as_string", valueAsString);
            }
        }

        /**
         * Generic fallback extraction - tries common method patterns
         */
        private void extractGenericAggregation(org.opensearch.search.aggregations.Aggregation osAgg, Map<String,
                Object> data) {
            // Try common value methods
            Object value = tryInvokeMethod(osAgg, "getValue", "value", "getResult", "result");
            if (value != null) {
                data.put("value", value);
            }

            // Try common string value methods
            Object valueAsString = tryInvokeMethod(osAgg, "getValueAsString", "valueAsString");
            if (valueAsString != null) {
                data.put("value_as_string", valueAsString);
            }
        }

        /**
         * Utility method to try invoking multiple method names and return the first successful result
         */
        private Object tryInvokeMethod(org.opensearch.search.aggregations.Aggregation osAgg, String... methodNames) {
            for (String methodName : methodNames) {
                try {
                    java.lang.reflect.Method method = osAgg.getClass().getMethod(methodName);
                    return method.invoke(osAgg);
                } catch (Exception e) {
                    // Try next method name
                }
            }
            return null;
        }
    }

    private static Suggest convertSuggest(org.opensearch.search.suggest.Suggest osSuggest) {
        if (osSuggest == null) {
            return null;
        }
        // For now, return null - full suggestion conversion would require extensive mapping
        // This could be implemented if suggestions are needed
        return null;
    }

    private static org.elasticsearch.action.search.ShardSearchFailure[] convertShardFailures(
            org.opensearch.action.search.ShardSearchFailure[] osFailures) {
        if (osFailures == null || osFailures.length == 0) {
            return EMPTY_SHARD_FAILURES;
        }

        final org.elasticsearch.action.search.ShardSearchFailure[] esFailures =
                new org.elasticsearch.action.search.ShardSearchFailure[osFailures.length];

        for (int i = 0; i < osFailures.length; i++) {
            esFailures[i] = convertShardFailure(osFailures[i]);
        }

        return esFailures;
    }

    private static org.elasticsearch.action.search.ShardSearchFailure convertShardFailure(
            org.opensearch.action.search.ShardSearchFailure osFailure) {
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
                osShard.getClusterAlias(),
                null
        );

        final Exception exception = osFailure.getCause() != null
                ? new Exception(osFailure.reason(), osFailure.getCause())
                : new Exception(osFailure.reason());

        return new org.elasticsearch.action.search.ShardSearchFailure(exception, esShard);
    }

    private static SearchHit convertSearchHit(org.opensearch.search.SearchHit osHit) {
        final SearchHit esHit = new SearchHit(
                osHit.docId(),
                osHit.getId(),
                new org.elasticsearch.common.text.Text(DEFAULT_TYPE),
                null,
                null
        );

        final BytesReference esSourceRef = convertBytesReference(osHit.getSourceRef());
        if (esSourceRef != null) {
            esHit.sourceRef(esSourceRef);
        }

        // Set score and version
        esHit.score(osHit.getScore());
        esHit.version(osHit.getVersion());

        // Convert fields if present
        final Map<String, org.opensearch.common.document.DocumentField> osFields = osHit.getFields();
        if (!osFields.isEmpty()) {
            final Map<String, DocumentField> fields = convertDocumentFields(osFields);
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
                esHighlights.put(entry.getKey(), convertHighlightField(entry.getValue()));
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
            org.opensearch.search.fetch.subphase.highlight.HighlightField osHighlight) {
        final org.elasticsearch.common.text.Text[] fragments =
                new org.elasticsearch.common.text.Text[osHighlight.fragments().length];
        for (int i = 0; i < osHighlight.fragments().length; i++) {
            fragments[i] = new org.elasticsearch.common.text.Text(osHighlight.fragments()[i].string());
        }
        return new org.elasticsearch.search.fetch.subphase.highlight.HighlightField(
                osHighlight.name(), fragments);
    }

    private static BytesReference convertBytesReference(org.opensearch.core.common.bytes.BytesReference osSourceRef) {
        if (osSourceRef == null) {
            return null;
        }
        return new org.elasticsearch.common.bytes.BytesArray(osSourceRef.toBytesRef().bytes);
    }
}