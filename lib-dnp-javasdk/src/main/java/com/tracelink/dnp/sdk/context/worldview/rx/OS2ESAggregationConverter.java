package com.tracelink.dnp.sdk.context.worldview.rx;

import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.sdk.logging.DnpLoggerFactory;
import org.elasticsearch.search.aggregations.Aggregation;
import org.elasticsearch.search.aggregations.Aggregations;
import org.elasticsearch.search.aggregations.bucket.terms.Terms;
import org.elasticsearch.search.aggregations.bucket.histogram.Histogram;
import org.elasticsearch.search.aggregations.metrics.Avg;
import org.elasticsearch.search.aggregations.metrics.Sum;
import org.elasticsearch.search.aggregations.metrics.Min;
import org.elasticsearch.search.aggregations.metrics.Max;
import org.elasticsearch.search.aggregations.metrics.ValueCount;
import org.elasticsearch.search.aggregations.metrics.Cardinality;
import org.elasticsearch.search.aggregations.bucket.range.Range;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;


/**
 * Utility class to convert OpenSearch aggregations into Elasticsearch aggregations
 * with proper handling of different aggregation types.
 */
public final class OS2ESAggregationConverter {

    // Private constructor to prevent instantiation
    private OS2ESAggregationConverter() {
        throw new UnsupportedOperationException("Utility class");
    }

    /**
     * Converts OpenSearch aggregations into equivalent Elasticsearch aggregations,
     * preserving aggregation type and nested bucket structure.
     *
     * @param osAggs the OpenSearch {@link org.opensearch.search.aggregations.Aggregations} to convert
     * @param contextLogger contextLogger
     * @return converted Elasticsearch {@link Aggregations}, or {@code null} if the input is {@code null}
     */
    public static Aggregations convertAggregations(org.opensearch.search.aggregations.Aggregations osAggs,
                                                   ContextLogger contextLogger) {
        if (osAggs == null) {
            contextLogger.debug("OS2ESAggregationConverter.convertAggregations called with null aggregations");
            return null;
        }

        contextLogger.debug("OS2ESAggregationConverter.convertAggregations started, aggCount={}",
                osAggs.asList().size());

        List<Aggregation> esAggList = new ArrayList<>();

        for (org.opensearch.search.aggregations.Aggregation osAgg : osAggs) {
            contextLogger.debug("Converting aggregation name={}, type={}",
                    osAgg.getName(), osAgg.getType());

            org.elasticsearch.search.aggregations.Aggregation esAgg =
                    createTypedAggregationWrapper(osAgg, contextLogger);

            esAggList.add(esAgg);
        }

        contextLogger.debug("OS2ESAggregationConverter.convertAggregations completed, convertedCount={}",
                esAggList.size());

        return new Aggregations(esAggList);
    }

    /**
     * Creates the appropriate wrapper based on the OpenSearch aggregation type
     */
    private static org.elasticsearch.search.aggregations.Aggregation createTypedAggregationWrapper(
            org.opensearch.search.aggregations.Aggregation osAgg,
            ContextLogger contextLogger) {

        String className = osAgg.getClass().getSimpleName();
        contextLogger.debug("Resolving aggregation wrapper for class={}", className);

        // Handle Terms aggregations
        if (className.contains("Terms") || osAgg instanceof org.opensearch.search.aggregations.bucket.terms.Terms) {
            return new TermsAggregationWrapper((org.opensearch.search.aggregations.bucket.terms.Terms) osAgg,
                    contextLogger);
        }

        // Handle Histogram aggregations
        if (className.contains("Histogram")
                || osAgg instanceof org.opensearch.search.aggregations.bucket.histogram.Histogram) {
            return new HistogramAggregationWrapper(
                    (org.opensearch.search.aggregations.bucket.histogram.Histogram) osAgg,
                    contextLogger);
        }

        // Handle Range aggregations
        if (className.contains("Range")
                || osAgg instanceof org.opensearch.search.aggregations.bucket.range.Range) {
            return new RangeAggregationWrapper(
                    (org.opensearch.search.aggregations.bucket.range.Range) osAgg,
                    contextLogger);
        }

        // Handle specific metric aggregations
        if (className.contains("Avg")) {
            return new AvgAggregationWrapper(osAgg);
        }
        if (className.contains("Sum")) {
            return new SumAggregationWrapper(osAgg);
        }
        if (className.contains("Min")) {
            return new MinAggregationWrapper(osAgg);
        }
        if (className.contains("Max")) {
            return new MaxAggregationWrapper(osAgg);
        }
        if (className.contains("ValueCount")) {
            return new ValueCountAggregationWrapper(osAgg);
        }
        if (className.contains("Cardinality")) {
            return new CardinalityAggregationWrapper(osAgg);
        }
        if (className.contains("Stats")) {
            return new StatsAggregationWrapper(osAgg);
        }

        contextLogger.debug("Falling back to GenericAggregationWrapper for class={}", className);
        // Fallback to generic wrapper
        return new GenericAggregationWrapper(osAgg);
    }

    /**
     * Base wrapper class for all aggregations
     */
    private abstract static class BaseAggregationWrapper implements org.elasticsearch.search.aggregations.Aggregation {
        protected final org.opensearch.search.aggregations.Aggregation osAggregation;

        public BaseAggregationWrapper(org.opensearch.search.aggregations.Aggregation osAggregation) {
            this.osAggregation = osAggregation;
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
            Map<String, Object> metadata = osAggregation.getMetadata();
            return (metadata != null && !metadata.isEmpty()) ? metadata : null;
        }

        @Override
        public org.elasticsearch.common.xcontent.XContentBuilder toXContent(
                org.elasticsearch.common.xcontent.XContentBuilder builder,
                org.elasticsearch.common.xcontent.ToXContent.Params params) throws java.io.IOException {

            builder.startObject(getName());

            // Add metadata
            Map<String, Object> metadata = getMetadata();
            if (metadata == null || metadata.isEmpty()) {
                builder.nullField("meta");
            } else {
                builder.field("meta", metadata);
            }

            // Let subclasses add their specific content
            addSpecificContent(builder, params);

            builder.endObject();
            return builder;
        }

        protected abstract void addSpecificContent(
                org.elasticsearch.common.xcontent.XContentBuilder builder,
                org.elasticsearch.common.xcontent.ToXContent.Params params) throws java.io.IOException;

        /**
         * Utility method to safely invoke methods using reflection
         */
        protected Object tryInvokeMethod(String... methodNames) {
            for (String methodName : methodNames) {
                try {
                    java.lang.reflect.Method method = osAggregation.getClass().getMethod(methodName);
                    return method.invoke(osAggregation);
                } catch (Exception e) {
                    // Try next method name
                }
            }
            return null;
        }
    }

    /**
     * Wrapper for Terms aggregations
     */
    private static class TermsAggregationWrapper extends BaseAggregationWrapper implements Terms {
        private final org.opensearch.search.aggregations.bucket.terms.Terms osTerms;
        private final List<? extends Terms.Bucket> buckets;

        public TermsAggregationWrapper(org.opensearch.search.aggregations.bucket.terms.Terms osTerms,
                                       ContextLogger contextLogger) {
            super(osTerms);
            contextLogger.debug("Creating TermsAggregationWrapper, bucketCount={}",
                    osTerms.getBuckets().size());
            this.osTerms = osTerms;
            this.buckets = convertTermsBuckets(osTerms.getBuckets(), contextLogger);
        }

        @Override
        public List<? extends Terms.Bucket> getBuckets() {
            return buckets;
        }

        @Override
        public Terms.Bucket getBucketByKey(String term) {
            return buckets.stream()
                    .filter(bucket -> bucket.getKeyAsString().equals(term))
                    .findFirst()
                    .orElse(null);
        }

        @Override
        public long getDocCountError() {
            return osTerms.getDocCountError();
        }

        @Override
        public long getSumOfOtherDocCounts() {
            return osTerms.getSumOfOtherDocCounts();
        }

        @Override
        protected void addSpecificContent(
                org.elasticsearch.common.xcontent.XContentBuilder builder,
                org.elasticsearch.common.xcontent.ToXContent.Params params) throws java.io.IOException {

            builder.field("doc_count_error_upper_bound", getDocCountError());
            builder.field("sum_other_doc_count", getSumOfOtherDocCounts());

            builder.startArray("buckets");
            for (Terms.Bucket bucket : getBuckets()) {
                bucket.toXContent(builder, params);
            }
            builder.endArray();
        }

        private List<Terms.Bucket> convertTermsBuckets(
                List<? extends org.opensearch.search.aggregations.bucket.terms.Terms.Bucket> osBuckets,
                ContextLogger contextLogger) {

            contextLogger.debug("Converting Terms buckets, count={}", osBuckets.size());

            List<Terms.Bucket> esBuckets = new ArrayList<>();
            for (org.opensearch.search.aggregations.bucket.terms.Terms.Bucket osBucket : osBuckets) {
                esBuckets.add(new TermsBucketWrapper(osBucket, contextLogger));
            }
            return esBuckets;
        }

        /**
         * Wrapper for individual Terms buckets
         */
        private static class TermsBucketWrapper implements Terms.Bucket {
            private final org.opensearch.search.aggregations.bucket.terms.Terms.Bucket osBucket;
            private final Aggregations subAggregations;

            public TermsBucketWrapper(org.opensearch.search.aggregations.bucket.terms.Terms.Bucket osBucket,
                                      ContextLogger contextLogger) {
                this.osBucket = osBucket;
                contextLogger.debug("Converting Terms bucket key={}", osBucket.getKeyAsString());
                this.subAggregations = convertAggregations(osBucket.getAggregations(), contextLogger);
            }

            @Override
            public Object getKey() {
                return osBucket.getKey();
            }

            @Override
            public String getKeyAsString() {
                return osBucket.getKeyAsString();
            }

            @Override
            public long getDocCount() {
                return osBucket.getDocCount();
            }

            @Override
            public Aggregations getAggregations() {
                return subAggregations;
            }

            @Override
            public Number getKeyAsNumber() {
                Object key = getKey();
                if (key instanceof Number) {
                    return (Number) key;
                }
                return null;
            }

            @Override
            public long getDocCountError() {
                // Try to get doc count error from the original bucket, default to 0
                try {
                    java.lang.reflect.Method method = osBucket.getClass().getMethod("getDocCountError");
                    Object result = method.invoke(osBucket);
                    return result instanceof Number ? ((Number) result).longValue() : 0L;
                } catch (Exception e) {
                    return 0L;
                }
            }

            @Override
            public org.elasticsearch.common.xcontent.XContentBuilder toXContent(
                    org.elasticsearch.common.xcontent.XContentBuilder builder,
                    org.elasticsearch.common.xcontent.ToXContent.Params params) throws java.io.IOException {

                builder.startObject();
                builder.field("key", getKey());
                builder.field("doc_count", getDocCount());

                if (subAggregations != null && !subAggregations.asList().isEmpty()) {
                    subAggregations.toXContent(builder, params);
                }

                builder.endObject();
                return builder;
            }
        }
    }

    /**
     * Wrapper for Histogram aggregations
     */
    private static class HistogramAggregationWrapper extends BaseAggregationWrapper implements Histogram {
        private final org.opensearch.search.aggregations.bucket.histogram.Histogram osHistogram;
        private final List<? extends Histogram.Bucket> buckets;

        public HistogramAggregationWrapper(
                org.opensearch.search.aggregations.bucket.histogram.Histogram osHistogram,
                ContextLogger contextLogger) {
            super(osHistogram);
            contextLogger.debug("Creating HistogramAggregationWrapper, bucketCount={}",
                    osHistogram.getBuckets().size());
            this.osHistogram = osHistogram;
            this.buckets = convertHistogramBuckets(osHistogram.getBuckets(), contextLogger);
        }

        @Override
        public List<? extends Histogram.Bucket> getBuckets() {
            return buckets;
        }

        @Override
        protected void addSpecificContent(
                org.elasticsearch.common.xcontent.XContentBuilder builder,
                org.elasticsearch.common.xcontent.ToXContent.Params params) throws java.io.IOException {

            builder.startArray("buckets");
            for (Histogram.Bucket bucket : getBuckets()) {
                bucket.toXContent(builder, params);
            }
            builder.endArray();
        }

        private List<Histogram.Bucket> convertHistogramBuckets(
                List<? extends org.opensearch.search.aggregations.bucket.histogram.Histogram.Bucket> osBuckets,
                ContextLogger contextLogger) {

            contextLogger.debug("Converting Histogram buckets, count={}", osBuckets.size());

            List<Histogram.Bucket> esBuckets = new ArrayList<>();
            for (org.opensearch.search.aggregations.bucket.histogram.Histogram.Bucket osBucket : osBuckets) {
                esBuckets.add(new HistogramBucketWrapper(osBucket, contextLogger));
            }
            return esBuckets;
        }

        /**
         * Wrapper for individual Histogram buckets
         */
        private static class HistogramBucketWrapper implements Histogram.Bucket {
            private final org.opensearch.search.aggregations.bucket.histogram.Histogram.Bucket osBucket;
            private final Aggregations subAggregations;

            public HistogramBucketWrapper(
                    org.opensearch.search.aggregations.bucket.histogram.Histogram.Bucket osBucket,
                    ContextLogger contextLogger) {
                this.osBucket = osBucket;
                contextLogger.debug("Converting Histogram bucket key={}", osBucket.getKeyAsString());
                this.subAggregations = convertAggregations(osBucket.getAggregations(), contextLogger);
            }

            @Override
            public Object getKey() {
                Object key = osBucket.getKey();

                // Never expose Java Time types to Jackson
                if (key instanceof java.time.ZonedDateTime) {
                    return ((java.time.ZonedDateTime) key).toInstant().toEpochMilli();
                }
                if (key instanceof java.time.Instant) {
                    return ((java.time.Instant) key).toEpochMilli();
                }

                return key;
            }

            @Override
            public String getKeyAsString() {
                return osBucket.getKeyAsString();
            }

            @Override
            public long getDocCount() {
                return osBucket.getDocCount();
            }

            @Override
            public Aggregations getAggregations() {
                return subAggregations;
            }

            @Override
            public org.elasticsearch.common.xcontent.XContentBuilder toXContent(
                    org.elasticsearch.common.xcontent.XContentBuilder builder,
                    org.elasticsearch.common.xcontent.ToXContent.Params params) throws java.io.IOException {

                builder.startObject();
                builder.field("key", getKey());

                // REQUIRED for date_histogram ES compatibility
                builder.field("key_as_string", getKeyAsString());

                builder.field("doc_count", getDocCount());

                if (subAggregations != null && !subAggregations.asList().isEmpty()) {
                    subAggregations.toXContent(builder, params);
                }

                builder.endObject();
                return builder;
            }
        }
    }

    /**
     * Wrapper for Range aggregations
     */
    private static class RangeAggregationWrapper extends BaseAggregationWrapper implements Range {

        private final org.opensearch.search.aggregations.bucket.range.Range osRange;
        private final List<? extends Range.Bucket> buckets;

        public RangeAggregationWrapper(
                org.opensearch.search.aggregations.bucket.range.Range osRange,
                ContextLogger contextLogger) {
            super(osRange);
            contextLogger.debug("Creating RangeAggregationWrapper, bucketCount={}",
                    osRange.getBuckets().size());
            this.osRange = osRange;
            this.buckets = convertRangeBuckets(osRange.getBuckets(), contextLogger);
        }

        @Override
        public List<? extends Range.Bucket> getBuckets() {
            return buckets;
        }

        @Override
        protected void addSpecificContent(
                org.elasticsearch.common.xcontent.XContentBuilder builder,
                org.elasticsearch.common.xcontent.ToXContent.Params params) throws java.io.IOException {

            builder.startArray("buckets");
            for (Range.Bucket bucket : getBuckets()) {
                bucket.toXContent(builder, params);
            }
            builder.endArray();
        }

        private List<Range.Bucket> convertRangeBuckets(
                List<? extends org.opensearch.search.aggregations.bucket.range.Range.Bucket> osBuckets,
                ContextLogger contextLogger) {

            contextLogger.debug("Converting Range buckets, count={}", osBuckets.size());

            List<Range.Bucket> esBuckets = new ArrayList<>();
            for (org.opensearch.search.aggregations.bucket.range.Range.Bucket osBucket : osBuckets) {
                esBuckets.add(new RangeBucketWrapper(osBucket, contextLogger));
            }
            return esBuckets;
        }

        /**
         * Wrapper for individual Range buckets
         */
        private static class RangeBucketWrapper implements Range.Bucket {

            private final org.opensearch.search.aggregations.bucket.range.Range.Bucket osBucket;
            private final Aggregations subAggregations;

            public RangeBucketWrapper(
                    org.opensearch.search.aggregations.bucket.range.Range.Bucket osBucket,
                    ContextLogger contextLogger) {
                this.osBucket = osBucket;
                contextLogger.debug("Converting Range bucket key={}", osBucket.getKeyAsString());
                this.subAggregations = convertAggregations(osBucket.getAggregations(), contextLogger);
            }

            @Override
            public Object getKey() {
                return osBucket.getKey();
            }

            @Override
            public String getKeyAsString() {
                return osBucket.getKeyAsString();
            }

            @Override
            public long getDocCount() {
                return osBucket.getDocCount();
            }

            @Override
            public Aggregations getAggregations() {
                return subAggregations;
            }

            @Override
            public Double getFrom() {
                Object from = osBucket.getFrom();
                return (from instanceof Number) ? ((Number) from).doubleValue() : null;
            }

            @Override
            public String getFromAsString() {
                return osBucket.getFromAsString();
            }

            @Override
            public Double getTo() {
                Object to = osBucket.getTo();
                return (to instanceof Number) ? ((Number) to).doubleValue() : null;
            }

            @Override
            public String getToAsString() {
                return osBucket.getToAsString();
            }

            @Override
            public org.elasticsearch.common.xcontent.XContentBuilder toXContent(
                    org.elasticsearch.common.xcontent.XContentBuilder builder,
                    org.elasticsearch.common.xcontent.ToXContent.Params params) throws java.io.IOException {

                builder.startObject();
                builder.field("key", getKeyAsString());
                builder.field("doc_count", getDocCount());

                if (getFrom() != null) {
                    builder.field("from", getFrom());
                }
                if (getTo() != null) {
                    builder.field("to", getTo());
                }

                if (subAggregations != null && !subAggregations.asList().isEmpty()) {
                    subAggregations.toXContent(builder, params);
                }

                builder.endObject();
                return builder;
            }
        }
    }


    /**
     * Wrapper for Avg aggregations
     */
    private static class AvgAggregationWrapper extends BaseAggregationWrapper implements Avg {
        private final double value;
        private final String valueAsString;

        public AvgAggregationWrapper(org.opensearch.search.aggregations.Aggregation osAgg) {
            super(osAgg);
            Object val = tryInvokeMethod("getValue", "value");
            this.value = (val instanceof Number) ? ((Number) val).doubleValue() : Double.NaN;
            this.valueAsString = (String) tryInvokeMethod("getValueAsString", "valueAsString");
        }

        @Override
        public double getValue() {
            return value;
        }

        @Override
        public double value() {
            return getValue();
        }

        @Override
        public String getValueAsString() {
            return valueAsString;
        }

        @Override
        protected void addSpecificContent(
                org.elasticsearch.common.xcontent.XContentBuilder builder,
                org.elasticsearch.common.xcontent.ToXContent.Params params) throws java.io.IOException {
            builder.field("value", getValue());
            if (getValueAsString() != null) {
                builder.field("value_as_string", getValueAsString());
            }
        }
    }

    /**
     * Wrapper for Sum aggregations
     */
    private static class SumAggregationWrapper extends BaseAggregationWrapper implements Sum {
        private final double value;
        private final String valueAsString;

        public SumAggregationWrapper(org.opensearch.search.aggregations.Aggregation osAgg) {
            super(osAgg);
            Object val = tryInvokeMethod("getValue", "value");
            this.value = (val instanceof Number) ? ((Number) val).doubleValue() : Double.NaN;
            this.valueAsString = (String) tryInvokeMethod("getValueAsString", "valueAsString");
        }

        @Override
        public double getValue() {
            return value;
        }

        @Override
        public double value() {
            return getValue();
        }

        @Override
        public String getValueAsString() {
            return valueAsString;
        }

        @Override
        protected void addSpecificContent(
                org.elasticsearch.common.xcontent.XContentBuilder builder,
                org.elasticsearch.common.xcontent.ToXContent.Params params) throws java.io.IOException {
            builder.field("value", getValue());
            if (getValueAsString() != null) {
                builder.field("value_as_string", getValueAsString());
            }
        }
    }

    /**
     * Wrapper for Min aggregations
     */
    private static class MinAggregationWrapper extends BaseAggregationWrapper implements Min {
        private final double value;
        private final String valueAsString;

        public MinAggregationWrapper(org.opensearch.search.aggregations.Aggregation osAgg) {
            super(osAgg);
            Object val = tryInvokeMethod("getValue", "value");
            this.value = (val instanceof Number) ? ((Number) val).doubleValue() : Double.NaN;
            this.valueAsString = (String) tryInvokeMethod("getValueAsString", "valueAsString");
        }

        @Override
        public double getValue() {
            return value;
        }

        @Override
        public double value() {
            return getValue();
        }

        @Override
        public String getValueAsString() {
            return valueAsString;
        }

        @Override
        protected void addSpecificContent(
                org.elasticsearch.common.xcontent.XContentBuilder builder,
                org.elasticsearch.common.xcontent.ToXContent.Params params) throws java.io.IOException {
            builder.field("value", getValue());
            if (getValueAsString() != null) {
                builder.field("value_as_string", getValueAsString());
            }
        }
    }

    /**
     * Wrapper for Max aggregations
     */
    private static class MaxAggregationWrapper extends BaseAggregationWrapper implements Max {
        private final double value;
        private final String valueAsString;

        public MaxAggregationWrapper(org.opensearch.search.aggregations.Aggregation osAgg) {
            super(osAgg);
            Object val = tryInvokeMethod("getValue", "value");
            this.value = (val instanceof Number) ? ((Number) val).doubleValue() : Double.NaN;
            this.valueAsString = (String) tryInvokeMethod("getValueAsString", "valueAsString");
        }

        @Override
        public double getValue() {
            return value;
        }

        @Override
        public double value() {
            return getValue();
        }

        @Override
        public String getValueAsString() {
            return valueAsString;
        }

        @Override
        protected void addSpecificContent(
                org.elasticsearch.common.xcontent.XContentBuilder builder,
                org.elasticsearch.common.xcontent.ToXContent.Params params) throws java.io.IOException {
            builder.field("value", getValue());
            if (getValueAsString() != null) {
                builder.field("value_as_string", getValueAsString());
            }
        }
    }

    /**
     * Wrapper for ValueCount aggregations
     */
    private static class ValueCountAggregationWrapper extends BaseAggregationWrapper implements ValueCount {
        private final long value;

        public ValueCountAggregationWrapper(org.opensearch.search.aggregations.Aggregation osAgg) {
            super(osAgg);
            Object val = tryInvokeMethod("getValue", "value", "getCount", "count");
            this.value = (val instanceof Number) ? ((Number) val).longValue() : 0L;
        }

        @Override
        public long getValue() {
            return value;
        }

        @Override
        public double value() {
            return (double) getValue();
        }

        @Override
        public String getValueAsString() {
            return String.valueOf(value);
        }

        @Override
        protected void addSpecificContent(
                org.elasticsearch.common.xcontent.XContentBuilder builder,
                org.elasticsearch.common.xcontent.ToXContent.Params params) throws java.io.IOException {
            builder.field("value", getValue());
        }
    }

    /**
     * Wrapper for Cardinality aggregations
     */
    private static class CardinalityAggregationWrapper extends BaseAggregationWrapper implements Cardinality {
        private final long value;

        public CardinalityAggregationWrapper(org.opensearch.search.aggregations.Aggregation osAgg) {
            super(osAgg);
            Object val = tryInvokeMethod("getValue", "value");
            this.value = (val instanceof Number) ? ((Number) val).longValue() : 0L;
        }

        @Override
        public long getValue() {
            return value;
        }

        @Override
        public double value() {
            return (double) getValue();
        }

        @Override
        public String getValueAsString() {
            return String.valueOf(value);
        }

        @Override
        protected void addSpecificContent(
                org.elasticsearch.common.xcontent.XContentBuilder builder,
                org.elasticsearch.common.xcontent.ToXContent.Params params) throws java.io.IOException {
            builder.field("value", getValue());
        }
    }

    /**
     * Generic wrapper for unsupported aggregation types
     */
    private static class GenericAggregationWrapper extends BaseAggregationWrapper {
        private final Object value;
        private final String valueAsString;

        public GenericAggregationWrapper(org.opensearch.search.aggregations.Aggregation osAgg) {
            super(osAgg);
            this.value = tryInvokeMethod("getValue", "value", "getResult", "result");
            this.valueAsString = (String) tryInvokeMethod("getValueAsString", "valueAsString");
        }

        public Object getValue() {
            return value;
        }

        public String getValueAsString() {
            return valueAsString;
        }

        @Override
        protected void addSpecificContent(
                org.elasticsearch.common.xcontent.XContentBuilder builder,
                org.elasticsearch.common.xcontent.ToXContent.Params params) throws java.io.IOException {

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

            if (valueAsString != null) {
                builder.field("value_as_string", valueAsString);
            }
        }
    }

    /**
     * Wrapper for Stats aggregations
     */
    private static class StatsAggregationWrapper extends BaseAggregationWrapper
            implements org.elasticsearch.search.aggregations.metrics.Stats {

        private final double min;
        private final double max;
        private final double avg;
        private final double sum;
        private final long count;

        public StatsAggregationWrapper(org.opensearch.search.aggregations.Aggregation osAgg) {
            super(osAgg);

            this.min = getDouble("getMin", "min");
            this.max = getDouble("getMax", "max");
            this.avg = getDouble("getAvg", "avg");
            this.sum = getDouble("getSum", "sum");
            this.count = getLong("getCount", "count");
        }

        private double getDouble(String... methods) {
            Object val = tryInvokeMethod(methods);
            return (val instanceof Number) ? ((Number) val).doubleValue() : Double.NaN;
        }

        private long getLong(String... methods) {
            Object val = tryInvokeMethod(methods);
            return (val instanceof Number) ? ((Number) val).longValue() : 0L;
        }

        @Override
        public double getMin() {
            return min;
        }

        @Override
        public double getMax() {
            return max;
        }

        @Override
        public double getAvg() {
            return avg;
        }

        @Override
        public double getSum() {
            return sum;
        }

        @Override
        public long getCount() {
            return count;
        }

        // ✅ REQUIRED string methods (FIX for your error)
        @Override
        public String getMinAsString() {
            return String.valueOf(min);
        }

        @Override
        public String getMaxAsString() {
            return String.valueOf(max);
        }

        @Override
        public String getAvgAsString() {
            return String.valueOf(avg);
        }

        @Override
        public String getSumAsString() {
            return String.valueOf(sum);
        }

        @Override
        protected void addSpecificContent(
                org.elasticsearch.common.xcontent.XContentBuilder builder,
                org.elasticsearch.common.xcontent.ToXContent.Params params)
                throws java.io.IOException {

            builder.field("min", getMin());
            builder.field("max", getMax());
            builder.field("avg", getAvg());
            builder.field("sum", getSum());
            builder.field("count", getCount());
        }
    }
}