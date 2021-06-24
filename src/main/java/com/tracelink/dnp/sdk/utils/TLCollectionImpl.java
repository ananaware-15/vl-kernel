package com.tracelink.dnp.sdk.utils;

import com.google.common.collect.ImmutableList;
import com.tracelink.dnp.api.util.TLCollection;
import org.graalvm.polyglot.HostAccess;
import org.graalvm.polyglot.Value;

import java.util.Iterator;
import java.util.List;
import java.util.Optional;
import java.util.function.Predicate;
import java.util.stream.Collectors;
import java.util.stream.Stream;

public class TLCollectionImpl<T> implements TLCollection<T> {

    private final List<T> source;
    private final JsWrapper jsWrapper;

    public TLCollectionImpl(List<T> source) {
        this(source, null);
    }

    public TLCollectionImpl(List<T> source, JsWrapper jsWrapper) {
        this.source = ImmutableList.copyOf(source);
        this.jsWrapper = jsWrapper;
    }

    public TLCollectionImpl(TLCollectionImpl<T> sourceCollection, JsWrapper jsWrapper) {
        this.source = sourceCollection.source;
        this.jsWrapper = jsWrapper;
    }

    @Override
    @HostAccess.Export
    public int size() {
        return source.size();
    }

    @Override
    @HostAccess.Export
    public boolean isEmpty() {
        return source.isEmpty();
    }

    @Override
    @HostAccess.Export
    public T get(int index) {
        return source.get(index);
    }

    @Override
    @HostAccess.Export
    public TLCollection<T> subset(Predicate<T> filter) {
        var list = source.stream().filter(filter).collect(Collectors.toList());
        return new TLCollectionImpl<>(list);
    }

    @Override
    public Optional<T> findFirst(Predicate<T> filter) {
        return source.stream().filter(filter).findFirst();
    }

    @Override
    @HostAccess.Export
    public T findFirstOrDefault(Predicate<T> filter, T defaultValue) {
        return findFirst(filter).orElse(defaultValue);
    }

    @HostAccess.Export
    public Value toArray() {
        return jsWrapper.wrapForJavaScript(source, false);
    }

    @Override
    public Iterator<T> iterator() {
        return source.iterator();
    }

    @Override
    public Stream<T> stream() {
        return source.stream();
    }

    @Override
    public Stream<T> parallelStream() {
        return source.parallelStream();
    }
}