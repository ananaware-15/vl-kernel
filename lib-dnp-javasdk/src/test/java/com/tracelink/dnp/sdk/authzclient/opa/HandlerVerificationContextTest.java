package com.tracelink.dnp.sdk.authzclient.opa;

import com.tracelink.dnp.api.TLObject;
import com.tracelink.dnp.api.handlers.events.rx.DnpEventHandlerRx;
import com.tracelink.dnp.sdk.handlers.events.generic.GenericAddAttachmentEventHandlerRx;
import com.tracelink.dnp.sdk.handlers.events.generic.GenericBrowseEventHandlerRx;
import com.tracelink.dnp.sdk.handlers.events.generic.GenericBulkReadEventHandlerRx;
import com.tracelink.dnp.sdk.handlers.events.generic.GenericCloneEventHandlerRx;
import com.tracelink.dnp.sdk.handlers.events.generic.GenericCreateEventHandlerRx;
import com.tracelink.dnp.sdk.handlers.events.generic.GenericDeleteEventHandlerRx;
import com.tracelink.dnp.sdk.handlers.events.generic.GenericDownloadEventHandlerRx;
import com.tracelink.dnp.sdk.handlers.events.generic.GenericEventHandlerRx;
import com.tracelink.dnp.sdk.handlers.events.generic.GenericExportEventHandlerRx;
import com.tracelink.dnp.sdk.handlers.events.generic.GenericIdentityEventHandlerRx;
import com.tracelink.dnp.sdk.handlers.events.generic.GenericImportEventHandlerRx;
import com.tracelink.dnp.sdk.handlers.events.generic.GenericQueryEventHandlerRx;
import com.tracelink.dnp.sdk.handlers.events.generic.GenericReadEventHandlerRx;
import com.tracelink.dnp.sdk.handlers.events.generic.GenericUpdateEventHandlerRx;
import com.tracelink.dnp.sdk.utils.EventUtils;
import org.apache.commons.lang3.StringUtils;
import org.junit.Test;

import java.util.Map;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertNotNull;
import static org.junit.Assert.assertNull;

public class HandlerVerificationContextTest {

    @Test
    public void testGetGenericHandlerObjectTypeAndOperationPermission() {
        String dataType = "testapp:testObjectType";
        test(null, null);
        var nonNullTestingData = Map.ofEntries(
                Map.entry(new GenericAddAttachmentEventHandlerRx(dataType), EventUtils.DataObjectEventType.ADD_ATTACHMENT.getOperationPermissionName()),
                Map.entry(new GenericBrowseEventHandlerRx(dataType), EventUtils.DataObjectEventType.BROWSE.getOperationPermissionName()),
                Map.entry(new GenericBulkReadEventHandlerRx(dataType), EventUtils.DataObjectEventType.BULK_READ.getOperationPermissionName()),
                Map.entry(new GenericCloneEventHandlerRx(dataType), EventUtils.DataObjectEventType.CLONE.getOperationPermissionName()),
                Map.entry(new GenericCreateEventHandlerRx(dataType), EventUtils.DataObjectEventType.CREATE.getOperationPermissionName()),
                Map.entry(new GenericDeleteEventHandlerRx(dataType), EventUtils.DataObjectEventType.DELETE.getOperationPermissionName()),
                Map.entry(new GenericDownloadEventHandlerRx(dataType), EventUtils.DataObjectEventType.DOWNLOAD_ATTACHMENT.getOperationPermissionName()),
                Map.entry(new GenericExportEventHandlerRx(dataType), EventUtils.DataObjectEventType.EXPORT.getOperationPermissionName()),
                Map.entry(new GenericIdentityEventHandlerRx(dataType), EventUtils.DataObjectEventType.IDENTITY.getOperationPermissionName()),
                Map.entry(new GenericImportEventHandlerRx(dataType), EventUtils.DataObjectEventType.IMPORT.getOperationPermissionName()),
                Map.entry(new GenericQueryEventHandlerRx(dataType), EventUtils.DataObjectEventType.QUERY.getOperationPermissionName()),
                Map.entry(new GenericReadEventHandlerRx(dataType), EventUtils.DataObjectEventType.READ.getOperationPermissionName()),
                Map.entry(new GenericUpdateEventHandlerRx(dataType), EventUtils.DataObjectEventType.UPDATE.getOperationPermissionName())
        );
        nonNullTestingData.forEach(this::test);
    }

    private void test(DnpEventHandlerRx<? extends TLObject, ? extends TLObject> handler, String expectedOperationPermission) {
        var eventNameInfo = EventUtils.StandardEventNameInfo.parse(((GenericEventHandlerRx)handler).getDataObject());
        if (StringUtils.isBlank(expectedOperationPermission)) {
            assertNull(eventNameInfo);
        } else {
            assertNotNull(eventNameInfo);
            assertEquals(((GenericEventHandlerRx) handler).getObjectTypeName(), eventNameInfo.getObjectTypeName());
            assertEquals(expectedOperationPermission, eventNameInfo.getEventType().getOperationPermissionName());
        }
    }
}