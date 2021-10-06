package com.tracelink.dnp.sdk.handlers.events;

import com.tracelink.dnp.api.context.TLContext;
import io.reactivex.Completable;

public interface TLEventProcessor {

    /**
     * Register with the event bus.
     *
     * @param context - TL Context
     * @return Completable
     */
    Completable register(TLContext context);

    /**
     * Unregister from the event bus.
     *
     * @param context - TL Context
     * @return Completable
     */
    Completable unregister(TLContext context);

    /**
     * Get event prefix.
     *
     * @return Event prefix
     */
    String getPrefix();

    /**
     * Get input event name.
     *
     * @return Input event
     */
    String getInput();
}
