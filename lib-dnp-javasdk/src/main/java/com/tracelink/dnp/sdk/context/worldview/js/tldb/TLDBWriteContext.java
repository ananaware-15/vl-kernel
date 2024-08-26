package com.tracelink.dnp.sdk.context.worldview.js.tldb;

import com.tracelink.dnp.api.context.worldview.tldb.context.WriteContext;
import com.tracelink.dnp.api.context.worldview.tldb.request.WriteOptions;
import com.tracelink.dnp.polyglot.docs.annotations.JsFunction;
import com.tracelink.dnp.polyglot.docs.annotations.JsParameter;
import com.tracelink.dnp.polyglot.docs.annotations.JsReturnType;
import org.graalvm.polyglot.HostAccess;

/**
 * TLDB Write Context
 */
public class TLDBWriteContext {
    private boolean createIfNotExist;
    private boolean skipVerChk = false;
    private boolean skipDerivedFieldWithRelationShipLookup = false;

    /**
     * Write context constructor.
     */
    @HostAccess.Export
    public TLDBWriteContext() {}

    /**
     * Is skip version check.
     * @return true if skipping version check. Defaults to false.
     */
    @JsFunction(description = "Gets the is skip version check flag.",
            parameters = {},
            returnType = @JsReturnType(
                    type = boolean.class,
                    description = "The is skip version check flag."))
    @HostAccess.Export
    public boolean isSkipVerChk() {
        return this.skipVerChk;
    }

    /**
     * Sets skip version check.
     * @param value - The value.
     */
    @JsFunction(description = "Sets the is skip version check flag.", parameters = {
            @JsParameter(
                    type = boolean.class,
                    name = "value",
                    description = "The is skip version check flag."
            )
            }, returnType =
            @JsReturnType(type = void.class))
    @HostAccess.Export
    public void setSkipVerChk(boolean value) {
        this.skipVerChk = value;
    }

    /**
     * Builds TLDBWriteContext skipVerChk parameter.
     * @param value - The value to set skipVerChk
     * @return TLDBWriteContext
     */
    @JsFunction(description = "Builds TraceLink database write context with the skip version check flag.",
            parameters = {
                    @JsParameter(
                            type = boolean.class,
                            name = "value",
                            description = "The skip version check flag to set."
                    )
            },
            returnType = @JsReturnType(
                    type = TLDBWriteContext.class,
                    description = "Returns this instance of TraceLink DB write context."))
    @HostAccess.Export
    public TLDBWriteContext withSkipVerChk(boolean value) {
        this.setSkipVerChk(value);
        return this;
    }

    /**
     * Is create if not exist.
     * @return true if creating if not exist.
     */
    @JsFunction(description = "Gets the is create if not exist flag.",
            parameters = {},
            returnType = @JsReturnType(
                    type = boolean.class,
                    description = "The is create if not exist flag."))
    @HostAccess.Export
    public boolean isCreateIfNotExist() {
        return this.createIfNotExist;
    }

    /**
     * Sets create if not exist.
     * @param createIfNotExist - The value to set createIfNotExist.
     */
    @JsFunction(description = "Sets the createIfNotExist flag.", parameters = {
            @JsParameter(
                    type = boolean.class,
                    name = "createIfNotExist",
                    description = "The createIfNotExist value flag."
            )
            }, returnType =
            @JsReturnType(type = void.class))
    @HostAccess.Export
    public void setCreateIfNotExist(boolean createIfNotExist) {
        this.createIfNotExist = createIfNotExist;
    }

    /**
     * Builds TLDBWriteContext createIfNotExist parameter.
     * @param value - The value to set createIfNotExist.
     * @return TLDBWriteContext
     */
    @JsFunction(description = "Builds TraceLink database write context with the create if not exist flag.",
            parameters = {
                    @JsParameter(
                            type = boolean.class,
                            name = "value",
                            description = "The create if not exist flag to set."
                    )
            },
            returnType = @JsReturnType(
                    type = TLDBWriteContext.class,
                    description = "Returns this instance of TraceLink DB write context."))
    @HostAccess.Export
    public TLDBWriteContext withCreateIfNotExist(boolean value) {
        this.setCreateIfNotExist(value);
        return this;
    }

    /**
     * Is skip the process to look up relationships when generate derived fields.
     * @return true if skipping the process to look up relationship when generate derived fields. Defaults to false.
     */
    @JsFunction(description = "Gets the skipDerivedFieldWithRelationShipLookup flag.",
            parameters = {},
            returnType = @JsReturnType(
                    type = boolean.class,
                    description = "The skipDerivedFieldWithRelationShipLookup flag."))
    @HostAccess.Export
    public boolean isSkipDerivedFieldWithRelationShipLookup() {
        return this.skipDerivedFieldWithRelationShipLookup;
    }

    /**
     * Sets skipDerivedFieldWithRelationShipLookup flag.
     * @param value - The value to set skipDerivedFieldWithRelationShipLookup.
     */
    @JsFunction(description = "Sets the skipDerivedFieldWithRelationShipLookup flag.", parameters = {
            @JsParameter(
                    type = boolean.class,
                    name = "value",
                    description = "The skipDerivedFieldWithRelationShipLookup flag."
            )
            }, returnType =
            @JsReturnType(type = void.class))
    @HostAccess.Export
    public void setSkipDerivedFieldWithRelationShipLookup(boolean value) {
        this.skipDerivedFieldWithRelationShipLookup = value;
    }

    /**
     * Builds TLDBWriteContext skipDerivedFieldWithRelationShipLookup parameter.
     * @param value - The value to set skipDerivedFieldWithRelationShipLookup
     * @return TLDBWriteContext
     */
    @JsFunction(description = "Builds TLDB write context with the skipDerivedFieldWithRelationShipLookup flag.",
            parameters = {
                    @JsParameter(
                            type = boolean.class,
                            name = "value",
                            description = "The skipDerivedFieldWithRelationShipLookup flag to set."
                    )
            },
            returnType = @JsReturnType(
                    type = TLDBWriteContext.class,
                    description = "Returns this instance of TraceLink DB write context."))
    @HostAccess.Export
    public TLDBWriteContext withSkipDerivedFieldWithRelationShipLookup(boolean value) {
        this.setSkipDerivedFieldWithRelationShipLookup(value);
        return this;
    }

    /**
     * Converts external TLDB Write Context to internal.
     * @return WriteContext
     */
    public WriteContext toInternal() {
        return WriteContext.builder()
                .setSkipVerChk(this.isSkipVerChk())
                .setSkipDerivedFieldWithRelationshipLookup(this.isSkipDerivedFieldWithRelationShipLookup())
                .build();
    }

    /**
     * Converts external TLDB Write Context to WriteOptions.
     * @return WriteOptions
     */
    public WriteOptions toWriteOptions() {
        WriteOptions writeOptions = new WriteOptions();
        writeOptions.setCreateIfNotExist(this.createIfNotExist);
        writeOptions.setSkipVerChk(this.skipVerChk);
        return  writeOptions;
    }
}
