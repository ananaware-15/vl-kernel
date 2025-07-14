package com.tracelink.dnp.sdk.authzclient.opa;

import com.tracelink.dnp.api.TLObject;
import com.tracelink.dnp.api.handlers.events.rx.DnpEventHandlerRx;
import com.tracelink.dnp.sdk.handlers.events.generic.GenericEventHandlerRx;
import com.tracelink.dnp.utils.parser.JsonObject;
import org.apache.commons.lang3.StringUtils;
import org.apache.commons.lang3.tuple.Pair;

import java.util.Objects;

public class VerificationContext extends JsonObject {
    private DnpEventHandlerRx<? extends TLObject, ? extends TLObject> eventHandler;

    /**
     * @param eventHandler the event handler
     * @return this object
     */
    public VerificationContext withEventHandler(DnpEventHandlerRx<? extends TLObject, ? extends TLObject>
                                                        eventHandler) {
        this.eventHandler = eventHandler;
        return this;
    }

    /**
     * @return a pair consisting of the object type name and operation permission name
     */
    public Pair<String, String> getGenericHandlerObjectTypeAndOperationPermission() {
        if (Objects.nonNull(this.eventHandler) && this.eventHandler instanceof GenericEventHandlerRx) {
            var genericEH = (GenericEventHandlerRx) eventHandler;
            var permissionName = genericEH.getEventType().getOperationPermissionName();
            var objectTypeName = genericEH.getObjectTypeName();
            if (!StringUtils.isAnyBlank(objectTypeName, permissionName)) {
                return Pair.of(objectTypeName, permissionName);
            }
        }
        return null;
    }


}
