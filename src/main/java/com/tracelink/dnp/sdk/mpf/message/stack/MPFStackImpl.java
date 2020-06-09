/*
 *
 *  * Copyright (C) 2020. TraceLink Inc.
 *  * All rights reserved.
 *  * www.tracelink.com
 *
 */

package com.tracelink.dnp.sdk.mpf.message.stack;

import com.tracelink.dnp.api.context.messages.MPFStack;
import com.tracelink.dnp.api.context.messages.MPFStackEntry;

import java.util.ArrayList;
import java.util.List;

/**
 * Implementation class for MPFStack.
 * Created on 09JUN2020
 * @author Alex Stucki
 */
public class MPFStackImpl implements MPFStack {
    private final List<MPFStackEntry> stack;

    /**
     * Constructor.
     *
     * @param builder Object to build from.
     */
    private MPFStackImpl(MPFStackBuilder builder) {
        this.stack = builder.stack;
    }

    @Override
    public MPFStackEntry peek() {
        return stack.get(stack.size() - 1);
    }

    @Override
    public boolean isEmpty() {
        return null == stack || stack.isEmpty();
    }

    @Override
    public MPFStackEntry pop() {
        return stack.remove(stack.size() - 1);
    }

    /**
     * Get a builder object.
     *
     * @return MPFStackBuilder
     */
    public static MPFStackBuilder builder() {
        return new MPFStackBuilder();
    }

    /**
     * Builder class for MPFStackImpl.
     */
    public static class MPFStackBuilder {
        private List<MPFStackEntry> stack = new ArrayList<>();

        public MPFStackBuilder withStack(List<MPFStackEntry> stack) {
            this.stack = stack;
            return this;
        }

        public MPFStackImpl build() {
            return new MPFStackImpl(this);
        }
    }
}
