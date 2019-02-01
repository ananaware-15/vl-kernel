package com.tracelink.helloworld;

import com.tracelink.sdk.annotation.TLConfiguration;
import com.tracelink.sdk.annotation.Value;

@TLConfiguration
public class Configuration {

    @Value( key="a.b.c" )
    String name = "defaultValue";

}
