package com.tracelink.tde.sdk.context;

import com.tracelink.tde.api.context.AWSClient;
import com.tracelink.tde.api.context.Clients;
import com.tracelink.tde.api.context.Context;
import com.tracelink.tde.api.context.Database;
import com.tracelink.tde.api.context.EventHeaders;
import com.tracelink.tde.api.context.Events;
import com.tracelink.tde.api.context.S3Client;
import com.tracelink.tde.pojos.headers.internalrequestheaderv1.HeadersInternalRequestHeaderV1;

import java.util.Map;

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
