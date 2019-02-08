package com.tracelink.tde.sdk.functional;

import java.util.NoSuchElementException;

abstract class AbstractIterator<T> implements FunctionalIterator<T> {

    @Override
    public String toString() {
        return stringPrefix() + "(" + (isEmpty() ? "" : "?") + ")";
    }

    protected abstract T getNext();

    @Override
    public final T next() {
        if (!hasNext()) {
            throw new NoSuchElementException("next() on empty iterator");
        }
        return getNext();
    }
}
