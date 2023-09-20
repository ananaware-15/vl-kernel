package com.tracelink.dnp.sdk.polyglot;

import java.util.ArrayList;
import java.util.Objects;

public class ApplicationEntitySet extends ArrayList<ApplicationEntity<?>> {

    private final Object lock = new Object();

    @Override
    public boolean add(ApplicationEntity<?> entity) {
        synchronized (lock) {
            return Objects.nonNull(entity) && super.add(entity);
        }
    }
}
