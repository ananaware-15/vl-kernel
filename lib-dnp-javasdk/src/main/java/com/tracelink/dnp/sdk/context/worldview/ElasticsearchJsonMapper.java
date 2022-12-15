package com.tracelink.dnp.sdk.context.worldview;

import com.fasterxml.jackson.annotation.JsonIgnore;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.tracelink.dnp.utils.exceptions.EncodeException;
import com.tracelink.dnp.utils.functional.Try;
import org.elasticsearch.search.aggregations.bucket.terms.ParsedStringTerms;

public class ElasticsearchJsonMapper {
    private static final ObjectMapper IMPL = createObjectMapper();

    private static ObjectMapper createObjectMapper() {
        var objectMapper = new ObjectMapper();
        objectMapper.addMixIn(ParsedStringTerms.ParsedBucket.class, BucketMixIn.class);
        return objectMapper;
    }

    public static Try<String> encode(Object obj) {
        return Try.of(() -> IMPL.writeValueAsString(obj))
                .mapException(ElasticsearchJsonMapper::createEncodeException);
    }

    private static EncodeException createEncodeException(Throwable throwable) {
        return new EncodeException("Failed to encode", throwable);
    }

    abstract static class BucketMixIn {
        @JsonIgnore
        public abstract Number getKeyAsNumber();
    }
}
