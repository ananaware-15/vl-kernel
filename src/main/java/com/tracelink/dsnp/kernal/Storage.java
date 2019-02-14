package com.tracelink.dsnp.kernal;

/**
 * @author schitnis on 2019-01-31
 */
public interface Storage {
    public void update(Object key,Object value);

    public Object get(Object key);

    public void delete(Object key);

    public void create(Object key, Object value);
}
