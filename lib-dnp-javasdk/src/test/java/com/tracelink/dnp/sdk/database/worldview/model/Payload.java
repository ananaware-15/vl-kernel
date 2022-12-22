package com.tracelink.dnp.sdk.database.worldview.model;

import io.vertx.core.json.Json;

import java.io.Serializable;

/**
 * An object to be persisted; often, but not necessarily a representation of a real-world
 * business document or entity
 * <p>
 * Note: Implementers must override equals() and hashcode()
 */
public interface Payload extends Serializable {

    /**
     * Returns a json-formatted String representation of this payload
     */
    default String toJson() {
        return Json.encode(this);
    }

    /**
     * Returns a byte array that uniquely identifies this object, in the context of the document
     * type.
     * If the value returned is null (as in the default implementation), then a byte
     * encoded version 1 UUID is used.
     * <p>
     * The value returned by primaryKey() should be immutable over the lifetime of this
     * object. If you modify the payload in such a way that value of primaryKey() changes,
     * the behavior of the system is undefined.
     */
    default byte[] key() {
        return null;
    }
}
