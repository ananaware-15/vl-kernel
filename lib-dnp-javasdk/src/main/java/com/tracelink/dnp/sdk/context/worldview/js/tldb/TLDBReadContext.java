package com.tracelink.dnp.sdk.context.worldview.js.tldb;

import com.tracelink.dnp.api.context.worldview.tldb.context.ReadContext;
import com.tracelink.dnp.polyglot.docs.annotations.JsFunction;
import com.tracelink.dnp.polyglot.docs.annotations.JsParameter;
import com.tracelink.dnp.polyglot.docs.annotations.JsReturnType;
import org.graalvm.polyglot.HostAccess;

import java.util.Set;

/**
 * The TLDB read context.
 */
public class TLDBReadContext {
    private Set<String> resultFields;
    private boolean keyOnly = false;
    private boolean luceneFieldsOnly = false;

    /**
     * Read context constructor.
     */
    @HostAccess.Export
    public TLDBReadContext() {}

    /**
     * Gets isKeyOnly.
     * @return - value of keyOnly.
     */
    @JsFunction(description = "Gets the is key only flag.",
            parameters = {},
            returnType = @JsReturnType(
                    type = boolean.class,
                    description = "The is key only flag."))
    @HostAccess.Export
    public boolean isKeyOnly() {
        return this.keyOnly;
    }

    /**
     * Sets keyOnly.
     * @param value - value to set keyOnly.
     */
    @JsFunction(description = "Sets the is key only flag.", parameters = {
            @JsParameter(
                    type = boolean.class,
                    name = "value",
                    description = "The is key only flag."
            )
            }, returnType =
            @JsReturnType(type = void.class))
    @HostAccess.Export
    public void setKeyOnly(boolean value) {
        this.keyOnly = value;
    }

    /**
     * Builds TLDBReadContext keyOnly parameter.
     * @param value - The value to set keyOnly
     * @return TLDBReadContext
     */
    @JsFunction(description = "Builds TraceLink database read context with the is key only flag.",
            parameters = {
                    @JsParameter(
                            type = boolean.class,
                            name = "value",
                            description = "The is key only flag to set."
                    )
            },
            returnType = @JsReturnType(
                    type = TLDBReadContext.class,
                    description = "Returns this instance of TraceLink DB read context."))
    @HostAccess.Export
    public TLDBReadContext withKeyOnly(boolean value) {
        this.setKeyOnly(value);
        return this;
    }

    /**
     * Gets isLuceneFieldsOnly.
     * @return - value of luceneFieldsOnly.
     */
    @JsFunction(description = "Gets the is lucene fields only flag.",
            parameters = {},
            returnType = @JsReturnType(
                    type = boolean.class,
                    description = "The is lucene fields flag."))
    @HostAccess.Export
    public boolean isLuceneFieldsOnly() {
        return this.luceneFieldsOnly;
    }

    /**
     * Sets luceneFieldsOnly.
     * @param value - value to set luceneFieldsOnly.
     */
    @JsFunction(description = "Builds TraceLink database read context with the is lucene fields only flag.",
            parameters = {
                    @JsParameter(
                            type = boolean.class,
                            name = "value",
                            description = "The is lucene fields only flag to set."
                    )
            },
            returnType = @JsReturnType(
                    type = TLDBReadContext.class,
                    description = "Returns this instance of TraceLink DB read context."))
    @HostAccess.Export
    public void setLuceneFieldsOnly(boolean value) {
        this.luceneFieldsOnly = value;
    }

    /**
     * Builds TLDBReadContext luceneFieldsOnly parameter.
     * @param value - The value to set luceneFieldsOnly
     * @return TLDBReadContext
     */
    @JsFunction(description = "Builds TraceLink database read context with the is lucene fields only flag.",
            parameters = {
                    @JsParameter(
                            type = boolean.class,
                            name = "value",
                            description = "The is lucene fields only flag to set."
                    )
            },
            returnType = @JsReturnType(
                    type = TLDBReadContext.class,
                    description = "Returns this instance of TraceLink DB read context."))
    @HostAccess.Export
    public TLDBReadContext withLuceneFieldsOnly(boolean value) {
        this.setLuceneFieldsOnly(value);
        return this;
    }

    /**
     * Gets the result fields.
     * @return - set of result fields.
     */
    @JsFunction(description = "Gets the result fields.",
            parameters = {},
            returnType = @JsReturnType(
                    type = String.class,
                    isArray = true,
                    description = "The result fields."))
    @HostAccess.Export
    public Set<String> getResultFields() {
        return this.resultFields;
    }

    /**
     * Sets the result fields.
     * @param resultFields - The result fields.
     */
    @JsFunction(description = "Sets the result fields.", parameters = {
            @JsParameter(
                    type = String.class,
                    isArray = true,
                    name = "resultFields",
                    description = "The result fields to set."
            )
            }, returnType =
            @JsReturnType(type = void.class))
    @HostAccess.Export
    public void setResultFields(Set<String> resultFields) {
        this.resultFields = resultFields;
    }

    /**
     * Builds TLDBReadContext resultFields parameter.
     * @param resultFields - The value to set resultFields
     * @return TLDBReadContext
     */
    @JsFunction(description = "Builds TraceLink database read context with the result fields.",
            parameters = {
                    @JsParameter(
                            type = String.class,
                            isArray = true,
                            name = "resultFields",
                            description = "The result fields to set."
                    )
            },
            returnType = @JsReturnType(
                    type = TLDBReadContext.class,
                    description = "Returns this instance of TraceLink DB read context."))
    @HostAccess.Export
    public TLDBReadContext withResultFields(Set<String> resultFields) {
        this.setResultFields(resultFields);
        return this;
    }

    /**
     * Converts external TLDB Read Context to internal.
     * @return ReadContext
     */
    public ReadContext toInternal() {
        return ReadContext.builder()
                .setKeyOnly(this.isKeyOnly())
                .setLuceneFieldsOnly(this.isLuceneFieldsOnly())
                .setResultFields(this.getResultFields())
                .build();
    }
}
