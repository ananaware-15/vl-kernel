package com.tracelink.dnp.sdk.context.worldview.utils;

import com.tracelink.dnp.sdk.authzclient.token.TLAuthzTokenClient;
import java.util.Set;

public class WvAccessControls {
    private TLAuthzTokenClient tokenClient;
    private boolean isLinkingOn;
    private Set<String> linkingOffObjectTypes;
    private final boolean isAccessControlsDisabled;

    private WvAccessControls(TLAuthzTokenClient tokenClient,
                             boolean isLinkingOn,
                             Set<String> linkingOffObjectTypes,
                             boolean isAccessControlsDisabled) {
        this.tokenClient = tokenClient;
        this.isLinkingOn = isLinkingOn;
        this.linkingOffObjectTypes = linkingOffObjectTypes;
        this.isAccessControlsDisabled = isAccessControlsDisabled;
    }

    /**
     * Create a new instance
     *
     * @param tokenClient           Instance of TLAuthzTokenClient
     * @param isLinkingOn           is linking enabled at module level
     * @param linkingOffObjectTypes objects types for which linking is turned off
     * @return WvAccessControls
     */
    public static WvAccessControls create(TLAuthzTokenClient tokenClient,
                                          boolean isLinkingOn,
                                          Set<String> linkingOffObjectTypes) {
        return new WvAccessControls(tokenClient, isLinkingOn, linkingOffObjectTypes, false);
    }

    /**
     * Create a new instance
     *
     * @param tokenClient              Instance of TLAuthzTokenClient
     * @param isLinkingOn              is linking enabled at module level
     * @param linkingOffObjectTypes    objects types for which linking is turned off
     * @param isAccessControlsDisabled is access control checks turned off
     * @return WvAccessControls
     */
    public static WvAccessControls create(TLAuthzTokenClient tokenClient,
                                          boolean isLinkingOn,
                                          Set<String> linkingOffObjectTypes,
                                          boolean isAccessControlsDisabled) {
        return new WvAccessControls(tokenClient, isLinkingOn, linkingOffObjectTypes, isAccessControlsDisabled);
    }

    public TLAuthzTokenClient getTokenClient() {
        return tokenClient;
    }

    public boolean isLinkingOn() {
        return isLinkingOn;
    }

    public Set<String> getLinkingOffObjectTypes() {
        return linkingOffObjectTypes;
    }

    public boolean isAccessControlsDisabled() {
        return isAccessControlsDisabled;
    }


}