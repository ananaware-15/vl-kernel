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

import com.tracelink.dnp.utils.functional.Try;
import io.vertx.core.Promise;
import io.vertx.core.eventbus.Message;
import io.vertx.core.json.Json;
import io.vertx.core.spi.cluster.ClusterManager;
import io.vertx.core.spi.cluster.RegistrationInfo;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentMap;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.BiConsumer;

/**
 * @author Thomas Segismont
 */
public class TLSelectors {

    private final ConcurrentMap<String, TLSelectorEntry> map = new ConcurrentHashMap<>(0);
    private final ClusterManager clusterManager;
    private final Logger logger = LoggerFactory.getLogger(TLSelectors.class);

    public TLSelectors(ClusterManager clusterManager) {
        this.clusterManager = clusterManager;
    }


    /**
     * Choose a selector.
     *
     * @param message - Incoming message
     * @param promise - Promise to complete
     * @param task    - Task to execute when selector is chosen
     * @param <T>     - Type to return
     */
    public <T> void withSelector(Message<?> message,
                                 Promise<T> promise,
                                 BiConsumer<Promise<T>, TLRoundRobinSelector> task) {
        String address = message.address();
        TLSelectorEntry entry = map.compute(address, (addr, curr) -> {
            if (curr == null) {
                logger.info("OCM: New Selector Entry: " + addr);
                return new TLSelectorEntry();
            } else {
                logger.info("OCM: Existing Selector [" + map.size() + "] Entry: " + addr);
                if (curr.isNotReady()) {
                    logger.info("OCM: Existing Selector [" + map.size() + "]  is not ready [" + curr.counter + "]: "
                            + addr);
                }
                return (curr.isNotReady() ? curr.increment() : curr);
            }
        });
        if (entry.isNotReady()) {
            if (entry.shouldInitialize()) {
                initialize(address);
            }
            entry.selectorPromise.future().onComplete(ar -> {
                if (ar.succeeded()) {
                    task.accept(promise, ar.result());
                } else {
                    promise.fail(ar.cause());
                }
            });
        } else {
            task.accept(promise, entry.selector);
        }
    }

    private void initialize(String address) {
        logger.info("OCM: INIT SELECTOR [" + address + "]");
        Promise<List<RegistrationInfo>> getPromise = Promise.promise();
        clusterManager.getRegistrations(address, getPromise);
        getPromise.future().onComplete(ar -> {
            if (ar == null) {
                logger.error("OCM: HOUSTON WE HAVE A PROBLEM");
            }
            logger.info("OCM: INIT REGISTRATIONS GOT: " + address + " : " + Json.encode(ar));

            if (ar.succeeded()) {
                logger.info("OCM: INIT REGISTRATIONS GOT SUCCESS: " + address);
                logger.info("OCM: INIT REGISTRATIONS GOT SUCCESS RESULT: " + address + " : "
                        + convertToString(ar.result()));
                dataReceived(address, ar.result(), false);
            } else {
                logger.info("OCM: FAILED TO GET REGISTRATIONS");
                TLSelectorEntry entry = map.remove(address);
                if (entry != null && entry.isNotReady()) {
                    entry.selectorPromise.fail(ar.cause());
                }
            }
        });
    }

    /**
     * Handle updated or received registration data.
     *
     * @param address       - Address
     * @param registrations - Registrations
     * @param isUpdate      - true if registration is being updated
     */
    public void dataReceived(String address, List<RegistrationInfo> registrations, boolean isUpdate) {
        logger.info(String.format("OCM: DATA RECEIVED REGISTRATIONS [%s]: %s", address,
                convertToString(registrations)));
        List<String> accessible = computeAccessible(registrations);
        logger.info(String.format("OCM: ACCESSIBLE REGISTRATIONS [%s]: %s", address, Json.encode(accessible)));
        while (true) {
            TLSelectorEntry previous = map.get(address);
            if (previous == null || (isUpdate && previous.isNotReady())) {
                break;
            }
            TLSelectorEntry next = previous.data(accessible);
            if (next == null) {
                if (map.remove(address, previous)) {
                    if (previous.isNotReady()) {
                        previous.selectorPromise.complete(TLNullRoundRobinSelector.INSTANCE);
                    }
                    break;
                }
            } else {
                if (map.replace(address, previous, next)) {
                    if (previous.isNotReady()) {
                        previous.selectorPromise.complete(next.selector);
                    }
                    break;
                }
            }
        }
    }

    private String convertToString(List<RegistrationInfo> registrationInfo) {
        AtomicReference<String> string = new AtomicReference<>("[");
        registrationInfo.forEach(info ->
                string.set(string.get().concat(
                        "{nodeId=" + info.nodeId() + ",seq=" + info.seq() + ",localOnly=" + info.localOnly() + "}")));
        string.set(string.get().concat("]"));
        return string.get();
    }

    private List<String> computeAccessible(List<RegistrationInfo> registrations) {
        if (registrations == null || registrations.isEmpty()) {
            return Collections.emptyList();
        }
        ArrayList<String> list = new ArrayList<>(registrations.size());
        for (RegistrationInfo registration : registrations) {
            if (isAccessible(registration)) {
                String nodeId = registration.nodeId();
                list.add(nodeId);
            }
        }
        list.trimToSize();
        return list;
    }

    private boolean isAccessible(RegistrationInfo registrationInfo) {
        return !registrationInfo.localOnly() || clusterManager.getNodeId().equals(registrationInfo.nodeId());
    }

    /**
     * Handle lost registration data.
     */
    public void dataLost() {
        for (String address : map.keySet()) {
            TLSelectorEntry entry = map.remove(address);
            if (entry.isNotReady()) {
                entry.selectorPromise.complete(TLNullRoundRobinSelector.INSTANCE);
            }
        }
    }

    public boolean hasEntryFor(String address) {
        return map.containsKey(address);
    }
}
