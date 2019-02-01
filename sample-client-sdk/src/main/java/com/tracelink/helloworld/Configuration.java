package com.tracelink.helloworld;

import com.sdk.annotation.TLConfiguration;
import com.sdk.annotation.Value;

@TLConfiguration
public class Configuration {

    @Value( key="a.b.c" )
    String name = "defaultValue";

}
