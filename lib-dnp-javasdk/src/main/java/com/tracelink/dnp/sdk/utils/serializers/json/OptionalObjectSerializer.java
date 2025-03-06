package com.tracelink.dnp.sdk.utils.serializers.json;

import com.fasterxml.jackson.core.JsonGenerator;
import com.fasterxml.jackson.databind.JsonSerializer;
import com.fasterxml.jackson.databind.SerializerProvider;

import java.io.IOException;
import java.util.Optional;

/**
 * Optional object serializer. Serializes optional of object as object.
 * <p>
 * Usage:
 * {@code @JsonSerialize(using = OptionalObjectSerializer.class)}
 *
 */
public class OptionalObjectSerializer<T> extends JsonSerializer<Optional<T>> {
    @Override
    public void serialize(Optional<T> optionalObject,
                          JsonGenerator jsonGenerator,
                          SerializerProvider serializerProvider) throws IOException {

        if (optionalObject.isPresent()) {
            jsonGenerator.writeObject(optionalObject.get());
        } else {
            jsonGenerator.writeNull();
        }
    }
}
