package com.tracelink.dnp.sdk.graal;

import java.util.ArrayList;
import java.util.Collections;
import java.util.List;

public class JsEntitySet extends ArrayList<JsEntity> {

    /**
     * Make default constructor private to force caller to use {@code newInstance()}.
     */
    private JsEntitySet() {
        super();
    }

    /**
     * Create a new JsEntitySet.  Use this instead of calling {@code new JsEntitySet()} directly.
     *
     * @return Thread-safe {@code List<JsEntity>}.
     */
    public static List<JsEntity> newInstance() {
        return Collections.synchronizedList(new ArrayList<>());
    }
}
