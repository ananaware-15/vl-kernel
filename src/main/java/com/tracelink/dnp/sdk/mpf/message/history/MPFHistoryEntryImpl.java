/*
 *
 *  * Copyright (C) 2020. TraceLink Inc.
 *  * All rights reserved.
 *  * www.tracelink.com
 *
 */

package com.tracelink.dnp.sdk.mpf.message.history;

import com.tracelink.dnp.api.context.messages.MPFHeader;
import com.tracelink.dnp.api.context.messages.MPFHistoryEntry;
import com.tracelink.dnp.sdk.mpf.message.MPFHeaderInternal;

/**
 * Implementation class for MPFHistoryEntry.
 * Created on 09JUN2020
 * @author Alex Stucki
 */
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
    public int sequenceNumber() {
        return sequenceNumber;
    }

    @Override
    public MPFHeader mpfHeader() {
        return mpfHeader;
    }

    @Override
    public long publishTime() {
        return publishTime;
    }

    @Override
    public long consumedTime() {
        return consumedTime;
    }

    @Override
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
