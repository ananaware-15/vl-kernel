package com.tracelink.tde.kernel;

import io.reactivex.Observable;
import io.vertx.core.json.JsonObject;

/**
 * @author schitnis on 2019-02-01
 */
public interface Health {


    public Observable<JsonObject> getHealthCheck();


}
