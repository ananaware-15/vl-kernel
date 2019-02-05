package com.tracelink.dsnp.kernal.factory;

import com.tracelink.dsnp.kernal.ConfigMapImpl;

/**
 * @author schitnis on 2019-02-01
 */
public class ConfigMapFactory {

    public String URI=null;

      public ConfigMapImpl createConfigMapFactory()
      {
          return new ConfigMapImpl(URI);
      }
}
