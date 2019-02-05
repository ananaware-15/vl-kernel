package com.tracelink.dsnp.kernal;

import io.reactivex.Observable;
import io.vertx.core.json.JsonObject;

/**
 * @author schitnis on 2019-02-01
 */
public class HealthImpl implements   Health{


    @Override
    public Observable<JsonObject> getHealthCheck() {
        return null;
    }
}
