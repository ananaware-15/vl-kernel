package com.tracelink.dnp.sdk.utils.serializers.json;

import com.fasterxml.jackson.core.JsonGenerator;
import com.fasterxml.jackson.databind.JsonSerializer;
import com.fasterxml.jackson.databind.SerializerProvider;

import java.io.IOException;
import java.util.Optional;

/**
 * Optional string serializer. Serializes optional of string as string.
 * <p>
 * Usage:
 * {@code @JsonSerialize[(using = OptionalStringSerializer.class)}
 *
 */
public class OptionalStringSerializer extends JsonSerializer<Optional<String>> {
    @Override
    public void serialize(Optional<String> optionalString,
                          JsonGenerator jsonGenerator,
                          SerializerProvider serializerProvider) throws IOException {

        if (optionalString.isPresent()) {
            jsonGenerator.writeString(optionalString.get());
        } else {
            jsonGenerator.writeNull();
        }
    }
}
