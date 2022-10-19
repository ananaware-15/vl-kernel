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

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.Collections;
import java.util.List;

/**
 * @author Thomas Segismont
 * @author Chris Driscoll
 * @author Joe Bremner
 */
class TLSimpleRoundRobinSelector implements TLRoundRobinSelector {

    private final List<String> nodeIds;
    private final TLIndex index;
    private final Logger logger = LoggerFactory.getLogger(TLSimpleRoundRobinSelector.class);

    TLSimpleRoundRobinSelector(List<String> nodeIds) {
        if (nodeIds.size() > 1) {
            this.nodeIds = Collections.unmodifiableList(nodeIds);
            index = new TLIndex(nodeIds.size());
        } else {
            this.nodeIds = Collections.singletonList(nodeIds.get(0));
            index = null;
        }
    }

    @Override
    public String selectForSend() {
        logger.trace("OCM: IN SELECT FOR SEND, NODES: " + generateNodeListString(nodeIds));
        if (index == null) {
            logger.trace("OCM: INDEX IS NULL");
            var nodeId = nodeIds.get(0);
            logger.trace("OCM: FOUND NODE ID " + nodeId);
            return nodeId;
        }
        return nodeIds.get(index.nextVal());
    }

    private String generateNodeListString(List<String> nodeIds) {
        var builder = new StringBuilder("[");
        nodeIds.forEach(id -> {
            builder.append(id);
            builder.append(",");
        });
        builder.append("]");
        return builder.toString();
    }

    @Override
    public Iterable<String> selectForPublish() {
        logger.trace("OCM: IN SELECT FOR PUBLISH, NODES: " + generateNodeListString(nodeIds));
        return nodeIds;
    }
}
