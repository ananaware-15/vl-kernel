/*
 * Copyright (c) 2011-2020 Contributors to the Eclipse Foundation
 *
 * This program and the accompanying materials are made available under the
 * terms of the Eclipse Public License 2.0 which is available at
 * http://www.eclipse.org/legal/epl-2.0, or the Apache License, Version 2.0
 * which is available at https://www.apache.org/licenses/LICENSE-2.0.
 *
 * SPDX-License-Identifier: EPL-2.0 OR Apache-2.0
 */

package io.vertx.core.spi.cluster.impl.selector;

import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.IntUnaryOperator;

/**
 * @author Thomas Segismont
 * @author Chris Driscoll
 * @author Joe Bremner
 */
class TLIndex implements IntUnaryOperator {

    private final int max;
    private final AtomicInteger idx = new AtomicInteger(0);

    TLIndex(int max) {
        this.max = max;
    }

    int nextVal() {
        return idx.getAndUpdate(this);
    }

    @Override
    public int applyAsInt(int value) {
        return value == max - 1 ? 0 : value + 1;
    }
}
