package com.tracelink.dsnp.kernal.factory;

import com.tracelink.dsnp.kernal.Storage;
import io.reactivex.Observable;
import io.vertx.core.json.JsonObject;

/**
 * @author schitnis on 2019-01-31
 */
public class VerticalInfo {

    public Observable<JsonObject> getDeployments() {
        return null;
    }

    public Observable<JsonObject> deployVertical(VerticalInfo info) {
        return null;
    }

    public Observable<Boolean> undeployVertical(String deploymentID) {
        return null;
    }

    public Observable<Boolean> saveVerticalInfo(Storage storeInfo) {
        return null;
    }

    public Observable<JsonObject> findVerticalInfo(String key) {
        return null;
    }
}
