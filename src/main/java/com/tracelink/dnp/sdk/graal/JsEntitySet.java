package com.tracelink.dnp.sdk.graal;

import java.util.ArrayList;

public class JsEntitySet extends ArrayList<JsEntity> {

    /**
     * Notify all of the entities in the set that a file has changed.
     *
     * @param name - Name of the file what has changed
     */
    public void onFileChange(String name) {
        this.forEach(entity -> entity.onFileChange(name));
    }
}
