package com.tracelink.dsnp.kernal;

import io.reactivex.Observable;
import io.vertx.core.json.JsonObject;

/**
 * @author schitnis on 2019-02-01
 */
public interface Pod {

    public Observable<JsonObject> getPodInfo();

    public void killPod(String id);

}
