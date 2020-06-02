/*
 *
 *  * Copyright (C) 2020. TraceLink Inc.
 *  * All rights reserved.
 *  * www.tracelink.com
 *
 */

package com.tracelink.dnp.sdk.mpf.message.history;

import com.tracelink.dnp.api.TLObject;
import com.tracelink.dnp.sdk.mpf.message.MPFHeaderInternal;

/**
 * The class for MPF history entry
 */
public class MPFHistoryEntryInternal {
    private int sequenceNumber;
    private MPFHeaderInternal mpfHeader;
    private long publishTime;
    private long consumedTime;
    private long processTime;

    public int getSequenceNumber() {
        return sequenceNumber;
    }

    public void setSequenceNumber(int sequenceNumber) {
        this.sequenceNumber = sequenceNumber;
    }

    public MPFHeaderInternal getMpfHeader() {
        return mpfHeader;
    }

    public void setMpfHeader(MPFHeaderInternal mpfHeader) {
        this.mpfHeader = mpfHeader;
    }

    public long getPublishTime() {
        return publishTime;
    }

    public void setPublishTime(long publishTime) {
        this.publishTime = publishTime;
    }

    public long getConsumedTime() {
        return consumedTime;
    }

    public void setConsumedTime(long consumedTime) {
        this.consumedTime = consumedTime;
    }

    public long getProcessTime() {
        return processTime;
    }

    public void setProcessTime(long processTime) {
        this.processTime = processTime;
    }
}
