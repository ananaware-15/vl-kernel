package com.tracelink.dnp.sdk.context;

import com.tracelink.dnp.api.context.AWSClient;
import com.tracelink.dnp.api.context.Clients;
import com.tracelink.dnp.api.context.Events;
import com.tracelink.dnp.api.database.Database;

public class DefaultClients implements Clients {

    private Events events;
    private Database database;
    private AWSClient awsClient;

    /**
     * Create the default clients
     * @param events - The events
     * @param awsClient - The aws client
     * @param database - The database
     */
    public DefaultClients(Events events, AWSClient awsClient, Database database) {
        this.events = events;
        this.database = database;
        this.awsClient = awsClient;
    }

    @Override
    public Events events() {
        return events;
    }

    @Override
    public AWSClient awsClient() {
        return awsClient;
    }

    @Override
    public Database database() {
        return database;
    }
}
