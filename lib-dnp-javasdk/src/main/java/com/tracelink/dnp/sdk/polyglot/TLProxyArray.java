package com.tracelink.dnp.sdk.polyglot;

import com.google.common.collect.ImmutableList;
import org.graalvm.polyglot.Value;
import org.graalvm.polyglot.proxy.ProxyArray;

import java.util.List;

public class TLProxyArray implements ProxyArray {

    private final List<Object> values;

    public TLProxyArray(List<Object> values) {
        this.values = values;
    }

    @Override
    public Object get(long index) {
        return values.get((int) index);
    }

    @Override
    public void set(long index, Value value) {
        Object element = value.isHostObject() ? value.asHostObject() : value;
        if (index < values.size()) {
            values.set((int) index, element);
        } else if (index == values.size()) {
            values.add(element);
        } else {
            throw new ArrayIndexOutOfBoundsException("Invalid index [" + index + "]");
        }
    }

    @Override
    public boolean remove(long index) {
        values.remove((int) index);
        return true;
    }

    @Override
    public long getSize() {
        return values.size();
    }

    public List<Object> raw() {
        return ImmutableList.copyOf(values);
    }
}
