package com.tracelink.tde.sdk.context;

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
    private S3Client s3client;

    public DefaultClients(Events events, S3Client s3client, Database database) {
        this.events = events;
        this.database = database;
    }

    @Override
    public Events events() {
        return events;
    }

    @Override
    public S3Client s3Client() {
        return s3client;
    }

    @Override
    public Database database() {
        return null;
    }
}
