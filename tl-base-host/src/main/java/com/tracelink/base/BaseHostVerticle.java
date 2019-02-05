package com.tracelink.base;

import com.tracelink.ade.sdk.TLBaseVerticle;
import com.tracelink.ade.sdk.http.HttpMixin;
import com.tracelink.ade.sdk.http.HttpMixinDelegate;
import com.tracelink.ade.sdk.http.HttpTrait;
import io.vertx.reactivex.core.Future;

public class BaseHostVerticle extends TLBaseVerticle implements HttpTrait {

    HttpMixin httpMixinDelegate = new HttpMixinDelegate();

    public BaseHostVerticle() {

    }

    @Override
    protected String getVerticleName() {
        return "BaseHostVerticle";
    }

    @Override
    protected void run() {
        logger.info(getVerticleName());
    }

    @Override
    protected void stopDelegates() throws Exception {
        getHttpMixinDelegate().stop((io.vertx.core.Future<Void>) Future.<Object>future());
    }

    @Override
    protected void initializeDelegates() {
        getHttpMixinDelegate().initialize(vertx, config());
    }

    @Override
    public void registerConsumers() {

    }

    @Override
    public HttpMixin getHttpMixinDelegate() {
        return httpMixinDelegate;
    }
}
