/*
 *
 *  * Copyright (C) 2020. TraceLink Inc.
 *  * All rights reserved.
 *  * www.tracelink.com
 *
 */

package com.tracelink.dnp.sdk.mpf.message.v1.stack;

import java.util.ArrayList;
import java.util.List;

/**
 * The class for MPF stack
 */
public class MPFStackInternal {
    private List<MPFStackEntryInternal> stack = new ArrayList<>();

    public List<MPFStackEntryInternal> getStack() {
        return stack;
    }

    public void setStack(List<MPFStackEntryInternal> stack) {
        this.stack = stack;
    }
}
