package com.tracelink.tde.kernel.factory;

import com.tracelink.tde.kernel.ConfigMapImpl;

/**
 * @author schitnis on 2019-02-01
 */
public class ConfigMapFactory {

    public String uri = null;

    public ConfigMapImpl createConfigMapFactory() {
        return new ConfigMapImpl(uri);
    }
}
