package com.tracelink.dnp.sdk.featureflags;

import com.tracelink.dnp.api.context.DnpContext;
import com.tracelink.dnp.api.context.rx.DnpContextRx;
import com.tracelink.dnp.featureflags.FeatureFlagClient;
import io.reactivex.Single;

class LocalFeatureFlagClient implements FeatureFlagClient {
    static final boolean IS_EXIST = true;

    @Override
    public Single<Boolean> checkRx(String flag, boolean defaultValue) {
        return Single.just(defaultValue);
    }

    @Override
    public Single<Boolean> checkRx(String flag, boolean defaultValue, DnpContextRx context) {
        context.log().info("FeatureToggleClient: running locally, returning default value [{}] for flag [{}]",
                defaultValue, flag);
        return Single.just(defaultValue);
    }

    @Override
    public boolean check(String flag, boolean defaultValue) {
        return defaultValue;
    }

    @Override
    public boolean check(String flag, boolean defaultValue, DnpContextRx context) {
        context.log().info("FeatureToggleClient: running locally, returning default value [{}] for flag [{}]",
                defaultValue, flag);
        return defaultValue;
    }

    @Override
    public boolean check(String flag, boolean defaultValue, DnpContext context) {
        context.log().info("FeatureToggleClient: running locally, returning default value [{}] for flag [{}]",
                defaultValue, flag);
        return defaultValue;
    }

    @Override
    public Single<Boolean> isExistRx(String flag) {
        return Single.just(IS_EXIST);
    }

    @Override
    public Single<Boolean> isExistRx(DnpContextRx context, String flag) {
        context.log().info("FeatureToggleClient: running locally, returning [{}] for flag [{}]",
                IS_EXIST, flag);
        return Single.just(IS_EXIST);
    }

    @Override
    public boolean isExist(String flag) {
        return IS_EXIST;
    }

    @Override
    public boolean isExist(DnpContextRx context, String flag) {
        context.log().info("FeatureToggleClient: running locally, returning [{}] for flag [{}]",
                IS_EXIST, flag);
        return IS_EXIST;
    }
}
