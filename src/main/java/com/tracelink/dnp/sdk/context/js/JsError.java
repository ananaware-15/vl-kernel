package com.tracelink.dnp.sdk.context.js;

import com.tracelink.dnp.api.exceptions.InternalServerErrorException;
import com.tracelink.dnp.utils.functional.Try;
import io.vertx.core.json.Json;
import io.vertx.core.json.JsonObject;
import org.apache.commons.collections4.MapUtils;

import java.util.Map;

@SuppressWarnings("unused")
public class JsError {
    private String id;
    private String name;
    private String message;

    public JsError() {
        this.id = JsPromiseImpl.SIG;
    }

    /**
     * Create a new JsError that wraps a Java exception.
     *
     * @param ex - Exception to wrap
     */
    public JsError(Throwable ex) {
        this.id = JsPromiseImpl.SIG;
        this.name = ex.getClass().getName();
        this.message = ex.getMessage();
    }

    /**
     * Create a JsError using values in a Map.
     *
     * @param map - Error map
     * @return New JsError
     */
    public static JsError fromMap(Map<String, Object> map) {
        return new JsError()
                .withId(MapUtils.getString(map, "id", JsPromiseImpl.SIG))
                .withName(MapUtils.getString(map, "name", ""))
                .withMessage(MapUtils.getString(map, "message", ""));
    }

    public String getId() {
        return id;
    }

    public void setId(String id) {
        this.id = id;
    }

    public JsError withId(String id) {
        this.id = id;
        return this;
    }

    public String getName() {
        return name;
    }

    public void setName(String name) {
        this.name = name;
    }

    public JsError withName(String name) {
        this.name = name;
        return this;
    }

    public String getMessage() {
        return message;
    }

    public void setMessage(String message) {
        this.message = message;
    }

    public JsError withMessage(String message) {
        this.message = message;
        return this;
    }

    @Override
    public String toString() {
        return Json.encode(this);
    }

    /**
     * Convert JsError to Map.
     *
     * @return Map
     */
    public Map<String, Object> toMap() {
        return new JsonObject(toString()).getMap();
    }

    /**
     * Convert JsError to Throwable.
     *
     * @return Throwable
     */
    public Throwable toThrowable() {
        return Try.of(() -> Class.forName(name))
                .mapTry(cls -> cls.getConstructor(String.class))
                .mapTry(con -> con.newInstance(message))
                .mapTry(Throwable.class::cast)
                .getOrElseGet(ex -> new InternalServerErrorException("Failed to convert JS error", ex));
    }
}
