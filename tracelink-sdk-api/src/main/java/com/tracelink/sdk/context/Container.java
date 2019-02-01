package com.tracelink.sdk.context;

import com.tracelink.sdk.TLObject;
import io.reactivex.Observable;

/**
 * Container level access.
 */
public interface Container {

    void sendMessage(String eventName, TLObject data);

    Observable<TLObject> sendASyncMessage(String eventName, TLObject data);

}
