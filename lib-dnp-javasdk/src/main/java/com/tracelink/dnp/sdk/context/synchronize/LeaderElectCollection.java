package com.tracelink.dnp.sdk.context.synchronize;

import com.google.common.collect.Sets;
import com.tracelink.dnp.api.context.synchronize.LeaderElectClient;
import io.vavr.control.Try;

import java.io.Closeable;
import java.util.Set;

public class LeaderElectCollection implements Closeable {

    private final Set<LeaderElectClient> clients = Sets.newConcurrentHashSet();

    /**
     * Add a leader elect client to the colletion.
     *
     * @param client - Client to add
     */
    public void add(LeaderElectClient client) {
        clients.add(client);
    }

    /**
     * Close the collection, closing all clients.
     */
    @Override
    public void close() {
        clients.forEach(client -> Try.run(client::close));
        clients.clear();
    }

    /**
     * Get the set of clients.  Used by unit tests.
     *
     * @return Clients
     */
    Set<LeaderElectClient> clients() {
        return clients;
    }
}
