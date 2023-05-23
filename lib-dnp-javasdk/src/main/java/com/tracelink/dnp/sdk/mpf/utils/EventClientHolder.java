/*
 * Copyright (C) 2022. TraceLink Inc.
 * All rights reserved.
 * www.tracelink.com
 */

package com.tracelink.dnp.sdk.mpf.utils;

import com.tracelink.dnp.api.context.DnpContext;
import com.tracelink.dnp.api.context.TLContext;
import com.tracelink.dnp.api.context.rx.DnpContextRx;
import com.tracelink.dnp.api.context.transport.EventClient;
import com.tracelink.dnp.api.context.transport.rx.EventClientRx;
import com.tracelink.dnp.sdk.context.js.DnpContextJs;

import java.util.Optional;

/**
 * Object to hold Optional Rx and Non-Rx event client impls.
 */
public class EventClientHolder {
    private final Optional<EventClientRx> eventClientRx;
    private final Optional<EventClient> eventClient;

    /**
     * Instantiate holder with empty clients. (No URL replacement will take place)
     */
    public EventClientHolder() {
        eventClientRx = Optional.empty();
        eventClient = Optional.empty();
    }

    /**
     * Use context to instantiate holder. URL replacement will take place if context is non-null.
     *
     * @param context TLContext instance
     */
    public EventClientHolder(TLContext context) {
        if (context instanceof DnpContextRx) {
            eventClientRx = Optional.of(((DnpContextRx) context).transport().events());
            eventClient = Optional.empty();
        } else if (context instanceof DnpContextJs) {
            eventClientRx = Optional.of(((DnpContextJs) context).contextRx().transport().events());
            eventClient = Optional.empty();
        } else if (context instanceof DnpContext) {
            eventClientRx = Optional.empty();
            eventClient = Optional.of(((DnpContext) context).transport().events());
        } else {
            eventClientRx = Optional.empty();
            eventClient = Optional.empty();
        }
    }

    /**
     * Instantiate holder with Rx event client.
     *
     * @param eventClientRx Event Client Rx instance
     */
    public EventClientHolder(EventClientRx eventClientRx) {
        this.eventClient = Optional.empty();
        this.eventClientRx = Optional.of(eventClientRx);
    }

    /**
     * Determine if the holder has an event client instance.
     *
     * @return true if an instance exists, else false
     */
    public boolean clientExists() {
        return eventClientRx.isPresent() || eventClient.isPresent();
    }

    /**
     * Indicate if the RX event client is present
     *
     * @return true if client exists, else false
     */
    public boolean rxClientExists() {
        return eventClientRx.isPresent();
    }

    /**
     * Get the Optional EventClientRx
     *
     * @return Optional of EventClientRx
     */
    public Optional<EventClientRx> getEventClientRx() {
        return eventClientRx;
    }

    /**
     * Get the Optional EventClient
     *
     * @return Optional of EventClient
     */
    public Optional<EventClient> getEventClient() {
        return eventClient;
    }
}
