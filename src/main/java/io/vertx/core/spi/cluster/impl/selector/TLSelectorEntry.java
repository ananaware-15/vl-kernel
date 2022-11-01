/*
 * Copyright (c) 2011-2021 Contributors to the Eclipse Foundation
 *
 * This program and the accompanying materials are made available under the
 * terms of the Eclipse Public License 2.0 which is available at
 * http://www.eclipse.org/legal/epl-2.0, or the Apache License, Version 2.0
 * which is available at https://www.apache.org/licenses/LICENSE-2.0.
 *
 * SPDX-License-Identifier: EPL-2.0 OR Apache-2.0
 */

package io.vertx.core.spi.cluster.impl.selector;

import io.vertx.core.Promise;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

/**
 * @author Thomas Segismont
 * @author Chris Driscoll
 * @author Joe Bremner
 */
class TLSelectorEntry {

    final TLRoundRobinSelector selector;
    final Promise<TLRoundRobinSelector> selectorPromise;
    final int counter;
    final Logger logger = LoggerFactory.getLogger(TLSelectorEntry.class);

    TLSelectorEntry() {
        selector = null;
        selectorPromise = Promise.promise();
        counter = 0;
    }

    private TLSelectorEntry(TLRoundRobinSelector selector, Promise<TLRoundRobinSelector> selectorPromise, int counter) {
        this.selector = selector;
        this.selectorPromise = selectorPromise;
        this.counter = counter;
    }

    TLSelectorEntry increment() {
        return new TLSelectorEntry(null, selectorPromise, counter + 1);
    }

    TLSelectorEntry data(List<String> nodeIds) {
        if (nodeIds == null || nodeIds.isEmpty()) {
            return null;
        }
        Map<String, TLWeight> weights = computeWeights(nodeIds);
        TLRoundRobinSelector selector;
        if (isEvenlyDistributed(weights)) {
            logger.trace("OCM: Creating Simple Round Robin Selector");
            selector = new TLSimpleRoundRobinSelector(new ArrayList<>(weights.keySet()));
        } else {
            logger.trace("OCM: Creating Weighted Round Robin Selector");
            selector = new TLWeightedRoundRobinSelector(weights);
        }
        return new TLSelectorEntry(selector, selectorPromise, counter);
    }

    private Map<String, TLWeight> computeWeights(List<String> nodeIds) {
        Map<String, TLWeight> weights = new HashMap<>();
        for (String nodeId : nodeIds) {
            weights.compute(nodeId, (id, weight) -> weight == null ? new TLWeight(0) : weight.increment());
        }
        return weights;
    }

    private boolean isEvenlyDistributed(Map<String, TLWeight> weights) {
        if (weights.size() > 1) {
            TLWeight previous = null;
            for (TLWeight weight : weights.values()) {
                if (previous != null && previous.value() != weight.value()) {
                    return false;
                }
                previous = weight;
            }
        }
        return true;
    }

    boolean shouldInitialize() {
        return counter == 0;
    }

    boolean isNotReady() {
        return selector == null;
    }
}
