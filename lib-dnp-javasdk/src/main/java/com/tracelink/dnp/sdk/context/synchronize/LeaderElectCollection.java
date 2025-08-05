package com.tracelink.dnp.sdk.context.synchronize;

import com.google.common.collect.Maps;
import com.tracelink.dnp.api.context.synchronize.LeaderElectClient;
import com.tracelink.dnp.utils.functional.Try;

import java.io.Closeable;
import java.util.Collection;
import java.util.Map;
import java.util.function.Function;

public class LeaderElectCollection implements Closeable {

    private final Map<String, LeaderElectClient> clients = Maps.newConcurrentMap();

    /**
     * Get the LeaderElectClient, creating it if it does not exist.
     *
     * @param name           - Client name
     * @param clientSupplier - Client factory
     * @return LeaderElectClient
     */
    public LeaderElectClient computeIfAbsent(String name, Function<String, LeaderElectClient> clientSupplier) {
        return clients.computeIfAbsent(name, clientSupplier);
    }

    /**
     * Close the collection, closing all clients.
     */
    @Override
    public void close() {
        clients.values().forEach(client -> Try.run(client::close));
        clients.clear();
    }

    /**
     * Get the set of clients.  Used by unit tests.
     *
     * @return Clients
     */
    public Collection<LeaderElectClient> clients() {
        return clients.values();
    }
}
