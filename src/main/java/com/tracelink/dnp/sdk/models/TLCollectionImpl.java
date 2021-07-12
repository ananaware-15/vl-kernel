package com.tracelink.dnp.sdk.models;

import com.google.common.collect.ImmutableList;
import com.tracelink.dnp.api.util.TLCollection;
import com.tracelink.dnp.sdk.annotations.js.JsClass;
import com.tracelink.dnp.sdk.annotations.js.JsFunction;
import com.tracelink.dnp.sdk.annotations.js.JsParameter;
import com.tracelink.dnp.sdk.annotations.js.JsReturnType;
import com.tracelink.dnp.sdk.models.js.JsGeneric;
import com.tracelink.dnp.sdk.utils.JsWrapper;
import org.graalvm.polyglot.HostAccess;
import org.graalvm.polyglot.Value;

import java.util.Iterator;
import java.util.List;
import java.util.Optional;
import java.util.function.Predicate;
import java.util.stream.Collectors;
import java.util.stream.Stream;

@JsClass(displayName = "TLCollection",
        isGeneric = true,
        description = "An ordered collection of items")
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

    @JsFunction(description = "Get the collection size",
            parameters = {},
            returnType = @JsReturnType(type = Integer.class, description = "Collection size"))
    @Override
    @HostAccess.Export
    public int size() {
        return source.size();
    }

    @JsFunction(description = "Returns true if the collection is emtpy",
            parameters = {},
            returnType = @JsReturnType(type = Boolean.class, description = "Collection empty or not"))
    @Override
    @HostAccess.Export
    public boolean isEmpty() {
        return source.isEmpty();
    }

    @JsFunction(description = "Returns the element at the specified position in the collection",
            parameters = {
                    @JsParameter(type = Integer.class,
                            name = "index",
                            description = "Index of the element to return ")
            },
            returnType = @JsReturnType(type = GenericTLObject.class, description = "Item from the collection"))
    @Override
    @HostAccess.Export
    public T get(int index) {
        return source.get(index);
    }

    @JsFunction(description = "Return a subset of elements in the collection",
            parameters = {
                    @JsParameter(type = JsPredicate.class,
                            name = "predicate",
                            description = "A non-interfering, stateless predicate to apply to each element to "
                                    + "determine if it should be included")
            },
            returnType = @JsReturnType(type = TLCollectionImpl.class,
                    genericType = JsGeneric.class,
                    description = "Elements in the collection which pass the given predicate"))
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

    @JsFunction(description = "Find the first item that satisfies the predicate; if none found returns the default",
            parameters = {
                    @JsParameter(type = JsPredicate.class,
                            name = "predicate",
                            description = "A non-interfering, stateless predicate to apply to each element to "
                                    + "determine if it should be included"),
                    @JsParameter(type = JsGeneric.class,
                            name = "defaultValue",
                            description = "Value to return if no elements satisfy the predicate")
            },
            returnType = @JsReturnType(type = JsGeneric.class,
                    description = "First element in the collection that satisfied the predicate; defaultValue if"
                            + " none found"))
    @Override
    @HostAccess.Export
    public T findFirstOrDefault(Predicate<T> filter, T defaultValue) {
        return findFirst(filter).orElse(defaultValue);
    }

    @JsFunction(description = "Convert the collection to a native JavaScript array",
            parameters = {},
            returnType = @JsReturnType(type = JsGeneric.class,
                    isArray = true,
                    description = "Collection as an array"))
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

    @JsClass(displayName = "(T objToTest) => boolean")
    private static class JsPredicate {
    }
}