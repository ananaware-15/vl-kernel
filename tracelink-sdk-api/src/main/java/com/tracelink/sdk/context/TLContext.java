package com.tracelink.sdk.context;

/**
 * TL Context information.
 * This is constructed and passed to the client api calls.
 */
public interface TLContext {

    EventHeaders eventHeaders();

    Configuration configuration();

    Container container();


    // client
    // routing

}
