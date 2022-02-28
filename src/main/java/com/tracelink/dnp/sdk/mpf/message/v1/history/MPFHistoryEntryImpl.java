/*
 *
 *  * Copyright (C) 2020. TraceLink Inc.
 *  * All rights reserved.
 *  * www.tracelink.com
 *
 */

package com.tracelink.dnp.sdk.mpf.message.v1.history;

import com.tracelink.dnp.api.context.messages.MPFHeader;
import com.tracelink.dnp.api.context.messages.MPFHistoryEntry;
import com.tracelink.dnp.sdk.annotations.js.JsClass;
import com.tracelink.dnp.sdk.annotations.js.JsFunction;
import com.tracelink.dnp.sdk.annotations.js.JsReturnType;
import com.tracelink.dnp.sdk.mpf.message.v1.MPFHeaderImpl;
import org.graalvm.polyglot.HostAccess;

/**
 * Implementation class for MPFHistoryEntry.
 * Created on 09JUN2020
 *
 * @author Alex Stucki
 */
@JsClass(displayName = "MPFHistoryEntry", description = "MPF history entry")
public class MPFHistoryEntryImpl implements MPFHistoryEntry {
    private final int sequenceNumber;
    private final MPFHeader mpfHeader;
    private final long publishTime;
    private final long consumedTime;
    private final long processTime;

    /**
     * Constructor.
     *
     * @param builder Object to build from
     */
    private MPFHistoryEntryImpl(MPFHistoryEntryBuilder builder) {
        this.sequenceNumber = builder.sequenceNumber;
        this.mpfHeader = builder.mpfHeader;
        this.publishTime = builder.publishTime;
        this.consumedTime = builder.consumedTime;
        this.processTime = builder.processTime;
    }

    @Override
    @JsFunction(description = "Get the sequence number",
            parameters = {},
            returnType = @JsReturnType(type = Integer.class, description = "Sequence number"))
    @HostAccess.Export
    public int sequenceNumber() {
        return sequenceNumber;
    }

    @Override
    @JsFunction(description = "Get the MPF header",
            parameters = {},
            returnType = @JsReturnType(type = MPFHeaderImpl.class, description = "Messaging header"))
    @HostAccess.Export
    public MPFHeader mpfHeader() {
        return mpfHeader;
    }

    @Override
    @JsFunction(description = "Get the publish time",
            parameters = {},
            returnType = @JsReturnType(type = Long.class, description = "Publish timestamp"))
    @HostAccess.Export
    public long publishTime() {
        return publishTime;
    }

    @Override
    @JsFunction(description = "Get the consumed time",
            parameters = {},
            returnType = @JsReturnType(type = Long.class, description = "Consumed timestamp"))
    @HostAccess.Export
    public long consumedTime() {
        return consumedTime;
    }

    @Override
    @JsFunction(description = "Get the processing time",
            parameters = {},
            returnType = @JsReturnType(type = Long.class, description = "Processing time"))
    @HostAccess.Export
    public long processTime() {
        return processTime;
    }

    /**
     * Get the builder.
     *
     * @return MPFHistoryEntryBuilder
     */
    public static MPFHistoryEntryBuilder builder() {
        return new MPFHistoryEntryBuilder();
    }

    /**
     * Builder class for MPFHistoryEntryImpl
     */
    public static class MPFHistoryEntryBuilder {
        private int sequenceNumber;
        private MPFHeader mpfHeader;
        private long publishTime;
        private long consumedTime;
        private long processTime;

        public MPFHistoryEntryBuilder withSequenceNumber(int sequenceNumber) {
            this.sequenceNumber = sequenceNumber;
            return this;
        }

        public MPFHistoryEntryBuilder withMpfHeader(MPFHeader mpfHeader) {
            this.mpfHeader = mpfHeader;
            return this;
        }

        public MPFHistoryEntryBuilder withPublishTime(long publishTime) {
            this.publishTime = publishTime;
            return this;
        }

        public MPFHistoryEntryBuilder withConsumedTime(long consumedTime) {
            this.consumedTime = consumedTime;
            return this;
        }

        public MPFHistoryEntryBuilder withProcessTime(long processTime) {
            this.processTime = processTime;
            return this;
        }

        public MPFHistoryEntryImpl build() {
            return new MPFHistoryEntryImpl(this);
        }
    }
}
