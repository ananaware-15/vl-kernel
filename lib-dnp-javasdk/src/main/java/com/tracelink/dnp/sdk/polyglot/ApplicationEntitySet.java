package com.tracelink.dnp.sdk.polyglot;

import java.util.ArrayList;
import java.util.Objects;

public class ApplicationEntitySet extends ArrayList<ApplicationEntity<?>> {

    @Override
    public boolean add(ApplicationEntity<?> entity) {
        return Objects.nonNull(entity) && super.add(entity);
    }
}
