package com.sdk.context;

import com.sdk.TLObject;
import io.reactivex.Observable;

/**
 * Container level access.
 */
public interface Container {

    void sendMessage(String eventName, TLObject data);

    Observable<TLObject> sendASyncMessage(String eventName, TLObject data);

}
