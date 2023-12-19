/*
 * Copyright 2019 Red Hat, Inc.
 *
 *  All rights reserved. This program and the accompanying materials
 *  are made available under the terms of the Eclipse Public License v1.0
 *  and Apache License v2.0 which accompanies this distribution.
 *
 *  The Eclipse Public License is available at
 *  http://www.eclipse.org/legal/epl-v10.html
 *
 *  The Apache License v2.0 is available at
 *  http://www.opensource.org/licenses/apache2.0.php
 *
 *  You may elect to redistribute this code under either of these licenses.
 */

package com.tracelink.dnp.sdk.polyglot;

import io.vertx.core.buffer.Buffer;
import io.vertx.core.json.JsonArray;
import io.vertx.core.json.JsonObject;
import org.graalvm.polyglot.Value;

import java.nio.ByteBuffer;
import java.util.HashMap;
import java.util.Map;
import java.util.regex.Pattern;

public class StructuredClone {

    public static Object cloneObject(Value objToBeCloned) {
        return cloneObject(objToBeCloned, new HashMap<>());
    }

    private static Object cloneObject(Value objToBeCloned, Map<Object, Object> dejaVu) {
        // null
        if (objToBeCloned == null || objToBeCloned.isNull()) {
            return null;
        }

        // circular
        if (dejaVu.containsKey(objToBeCloned)) {
            return dejaVu.get(objToBeCloned);
        }

        // primitives

        if (objToBeCloned.isNumber()) {
            return objToBeCloned.as(Number.class);
        }

        if (objToBeCloned.isBoolean()) {
            return objToBeCloned.asBoolean();
        }

        if (objToBeCloned.isString()) {
            return objToBeCloned.asString();
        }

        // temporal types

        if (objToBeCloned.isDate()) {
            return objToBeCloned.asDate();
        }

        if (objToBeCloned.isDuration()) {
            return objToBeCloned.asDuration();
        }

        if (objToBeCloned.isInstant()) {
            return objToBeCloned.asInstant();
        }

        if (objToBeCloned.isTime()) {
            return objToBeCloned.asTime();
        }

        if (objToBeCloned.isTimeZone()) {
            return objToBeCloned.asTimeZone();
        }

        // others

        Value constructor = objToBeCloned.getMember("constructor");
        String constructorName = constructor.getMember("name").asString();
        Object clone;

        switch (constructorName) {
            case "Object":
                clone = new JsonObject();
                dejaVu.put(objToBeCloned, clone);
                for (String key : objToBeCloned.getMemberKeys()) {
                    ((JsonObject) clone).put(key, cloneObject(objToBeCloned.getMember(key), dejaVu));
                }
                break;

            case "Array":
                clone = new JsonArray();
                dejaVu.put(objToBeCloned, clone);
                for (long l = 0; l < objToBeCloned.getArraySize(); l++) {
                    ((JsonArray) clone).add(cloneObject(objToBeCloned.getArrayElement(l), dejaVu));
                }
                break;

            case "RegExp":
                int flags = 0;
                if (objToBeCloned.getMember("global").asBoolean()) {
                    flags |= Pattern.DOTALL;
                }
                if (objToBeCloned.getMember("ignoreCase").asBoolean()) {
                    flags |= Pattern.CASE_INSENSITIVE;
                }
                if (objToBeCloned.getMember("multiline").asBoolean()) {
                    flags |= Pattern.MULTILINE;
                }
                clone = flags != 0 ? Pattern.compile(objToBeCloned.getMember("source").asString(), flags) :
                        Pattern.compile(objToBeCloned.getMember("source").asString());
                dejaVu.put(objToBeCloned, clone);
                break;

            case "ArrayBuffer":
            case "EArrayBuffer":
                clone = extractArrayBuffer(objToBeCloned);
                if (clone != null) {
                    dejaVu.put(objToBeCloned, clone);
                    break;
                }
                throw new IllegalStateException("ArrayBuffer not backed by j.n.ByteBuffer not allowed, use a "
                        + "TypedArray instead!");

            case "Int8Array":
                clone = extractTypedArray(objToBeCloned);
                if (clone != null) {
                    dejaVu.put(objToBeCloned, clone);
                } else {
                    long size = objToBeCloned.getArraySize();
                    clone = Buffer.buffer((int) size);
                    dejaVu.put(objToBeCloned, clone);
                    for (int i = 0; i < (int) size; i++) {
                        ((Buffer) clone).setByte(i, objToBeCloned.getArrayElement(i).asByte());
                    }
                }
                break;

            case "Uint8Array":
            case "Uint8ClampedArray":
                clone = extractTypedArray(objToBeCloned);
                if (clone != null) {
                    dejaVu.put(objToBeCloned, clone);
                } else {
                    long size = objToBeCloned.getArraySize();
                    clone = Buffer.buffer((int) size);
                    dejaVu.put(objToBeCloned, clone);
                    for (int i = 0; i < (int) size; i++) {
                        ((Buffer) clone).setUnsignedByte(i, objToBeCloned.getArrayElement(i).asShort());
                    }
                }
                break;

            case "Int16Array":
                clone = extractTypedArray(objToBeCloned);
                if (clone != null) {
                    dejaVu.put(objToBeCloned, clone);
                } else {
                    long size = objToBeCloned.getArraySize();
                    clone = Buffer.buffer((int) size * 2);
                    dejaVu.put(objToBeCloned, clone);
                    for (int i = 0; i < (int) size; i++) {
                        ((Buffer) clone).setShort(i, objToBeCloned.getArrayElement(i).asShort());
                    }
                }
                break;

            case "Uint16Array":
                clone = extractTypedArray(objToBeCloned);
                if (clone != null) {
                    dejaVu.put(objToBeCloned, clone);
                } else {
                    long size = objToBeCloned.getArraySize();
                    clone = Buffer.buffer((int) size * 2);
                    dejaVu.put(objToBeCloned, clone);
                    for (int i = 0; i < (int) size; i++) {
                        ((Buffer) clone).setUnsignedShort(i, objToBeCloned.getArrayElement(i).asInt());
                    }
                }
                break;

            case "Int32Array":
                clone = extractTypedArray(objToBeCloned);
                if (clone != null) {
                    dejaVu.put(objToBeCloned, clone);
                } else {
                    long size = objToBeCloned.getArraySize();
                    clone = Buffer.buffer((int) size * 4);
                    dejaVu.put(objToBeCloned, clone);
                    for (int i = 0; i < (int) size; i++) {
                        ((Buffer) clone).setInt(i, objToBeCloned.getArrayElement(i).asInt());
                    }
                }
                break;

            case "Uint32Array":
                clone = extractTypedArray(objToBeCloned);
                if (clone != null) {
                    dejaVu.put(objToBeCloned, clone);
                } else {
                    long size = objToBeCloned.getArraySize();
                    clone = Buffer.buffer((int) size * 4);
                    dejaVu.put(objToBeCloned, clone);
                    for (int i = 0; i < (int) size; i++) {
                        ((Buffer) clone).setUnsignedInt(i, objToBeCloned.getArrayElement(i).asLong());
                    }
                }
                break;

            case "Float32Array":
                clone = extractTypedArray(objToBeCloned);
                if (clone != null) {
                    dejaVu.put(objToBeCloned, clone);
                } else {
                    long size = objToBeCloned.getArraySize();
                    clone = Buffer.buffer((int) size * 4);
                    dejaVu.put(objToBeCloned, clone);
                    for (int i = 0; i < (int) size; i++) {
                        ((Buffer) clone).setFloat(i, objToBeCloned.getArrayElement(i).asFloat());
                    }
                }
                break;

            case "Float64Array":
                clone = extractTypedArray(objToBeCloned);
                if (clone != null) {
                    dejaVu.put(objToBeCloned, clone);
                } else {
                    long size = objToBeCloned.getArraySize();
                    clone = Buffer.buffer((int) size * 8);
                    dejaVu.put(objToBeCloned, clone);
                    for (int i = 0; i < (int) size; i++) {
                        ((Buffer) clone).setDouble(i, objToBeCloned.getArrayElement(i).asDouble());
                    }
                }
                break;

            case "BigInt64Array":
            case "BigUint64Array":
                clone = extractTypedArray(objToBeCloned);
                if (clone != null) {
                    dejaVu.put(objToBeCloned, clone);
                } else {
                    long size = objToBeCloned.getArraySize();
                    clone = Buffer.buffer((int) size * 8);
                    dejaVu.put(objToBeCloned, clone);
                    for (int i = 0; i < (int) size; i++) {
                        ((Buffer) clone).setLong(i, objToBeCloned.getArrayElement(i).asLong());
                    }
                }
                break;

            case "Error":
                clone = new RuntimeException(objToBeCloned.getMember("message").asString());
                dejaVu.put(objToBeCloned, clone);
                break;

            default:
                //          oClone = new fConstr();
                //          for (var sProp in oToBeCloned) { oClone[sProp] = clone(oToBeCloned[sProp], cloned,
                //          clonedpairs); }
                throw new IllegalStateException("Type not allowed: " + constructorName);
        }
        return clone;
    }

    private static ByteBuffer extractArrayBuffer(Value arrayBuffer) {
        // null
        if (arrayBuffer == null || arrayBuffer.isNull()) {
            return null;
        }

        if (arrayBuffer.hasMember("__jbuffer")) {
            Value buffer = arrayBuffer.getMember("__jbuffer");
            if (buffer == null || buffer.isNull()) {
                return null;
            }

            // extract the j.n.ByteBuffer
            return buffer.as(ByteBuffer.class);
        }

        return null;
    }

    private static ByteBuffer extractTypedArray(Value typedArray) {
        ByteBuffer buffer = extractArrayBuffer(typedArray.getMember("buffer"));
        if (buffer != null) {
            int offset = typedArray.getMember("byteOffset").asInt();
            int length = typedArray.getMember("byteLength").asInt();

            if (buffer.position() != offset || buffer.limit() != length) {
                buffer
                        // reset read index
                        .position(offset)
                        // reset the capacity
                        .limit(length);
            }

            return buffer;
        }

        return null;
    }
}