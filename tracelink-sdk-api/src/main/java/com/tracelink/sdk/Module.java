package com.tracelink.sdk;

import com.tracelink.sdk.context.TLContext;

/***
 * The main module class.  Has life cycle hooks.
 */
public interface Module {

    /**
     * Called once on start
     *
     * @param context
     */
    void onStart(TLContext context);

    /**
     * Called once on finish
     *
     * @param context
     */
    void onFinish(TLContext context);

}
