package com.tracelink.dnp.sdk.module;

import com.tracelink.dnp.api.module.TLCollection;
import org.graalvm.polyglot.HostAccess;

import java.util.List;
import java.util.stream.Stream;

public class TLCollectionImpl<T> implements TLCollection<T> {

    private final List<T> list;

    public TLCollectionImpl(List<T> list) {
        this.list = list;
    }

    @Override
    @HostAccess.Export
    public T get(int index) {
        return list.get(index);
    }

    @Override
    @HostAccess.Export
    public int size() {
        return list.size();
    }

    @Override
    public Stream<T> stream() {
        return list.stream();
    }
}
