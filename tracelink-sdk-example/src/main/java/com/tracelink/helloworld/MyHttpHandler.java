package com.tracelink.helloworld;

import com.tracelink.sdk.HttpRequest;
import com.tracelink.sdk.HttpServerResponse;
import com.tracelink.sdk.annotation.Methods;
import com.tracelink.sdk.annotation.TLHttpHandler;
import com.tracelink.sdk.annotation.TLPath;
import com.tracelink.sdk.context.TLContext;

@TLHttpHandler(
    path="/schema",
    circuitBreaker=true
)
public class MyHttpHandler {

    @TLPath(
            path = "/hello",
            method= Methods.GET)
    public void sayHello(TLContext context, HttpRequest request, HttpServerResponse response){
        response.end( "HelloWorld: " + request.getQueryParameter("name") );
    }


    @TLPath(
            path = "/save",
            method= Methods.POST)
    public void sayHello2( TLContext context, HttpRequest request, HttpServerResponse response ){
        response.end("Saved");
    }

}
