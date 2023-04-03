package com.tracelink.dnp.sdk.handlers.events;

import com.tracelink.dnp.api.context.TLContext;
import io.reactivex.Completable;

public interface TLEventProcessor {

    /**
     * Register with the event bus as a local consumer.
     *
     * @param context - TL Context
     * @return Completable
     */
    Completable localRegister(TLContext context);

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
     * Get if the event is currently registered on the event bus.
     * @return <c>true</c> if the event handler is registered. Otherwise <c>false</c>
     */
    boolean isRegistered();

    /**
     * Get event prefix.
     *
     * @return Event prefix
     */
    String getPrefix();

    /**
     * Get the event topic.
     * @return Event topic
     */
    String getEventTopic();

    /**
     * Get input event name.
     *
     * @return Input event
     */
    String getInput();
}
