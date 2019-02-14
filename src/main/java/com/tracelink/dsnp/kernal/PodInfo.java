package com.tracelink.dsnp.kernal;

import io.reactivex.Observable;
import io.vertx.core.json.JsonObject;

/**
 * @author schitnis on 2019-02-01
 */
public class PodInfo implements Pod {
    @Override
    public Observable<JsonObject> getPodInfo() {
        return null;
    }

    @Override
    public void killPod(String id) {

    }
}
