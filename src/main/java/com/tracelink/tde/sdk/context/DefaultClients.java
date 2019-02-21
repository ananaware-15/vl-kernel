package com.tracelink.tde.sdk.context;

import com.tracelink.tde.api.context.Clients;
import com.tracelink.tde.api.context.Context;
import com.tracelink.tde.api.context.Database;
import com.tracelink.tde.api.context.EventHeaders;
import com.tracelink.tde.api.context.Events;
import com.tracelink.tde.pojos.headers.internalrequestheaderv1.HeadersInternalRequestHeaderV1;

import java.util.Map;

public class DefaultClients implements Clients {

    private Events events;
    private Database database;

    public DefaultClients(Events events, Database database) {
        this.events = events;
        this.database = database;
    }

    @Override
    public Events events() {
        return events;
    }

    @Override
    public Database database() {
        return null;
    }
}
