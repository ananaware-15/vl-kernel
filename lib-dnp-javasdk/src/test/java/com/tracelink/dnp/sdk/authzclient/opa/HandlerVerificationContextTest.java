package com.tracelink.dnp.sdk.authzclient.opa;

import com.tracelink.dnp.sdk.handlers.events.generic.GenericAddAttachmentEventHandlerRx;
import com.tracelink.dnp.sdk.handlers.events.generic.GenericBrowseEventHandlerRx;
import com.tracelink.dnp.sdk.handlers.events.generic.GenericBulkReadEventHandlerRx;
import com.tracelink.dnp.sdk.handlers.events.generic.GenericCloneEventHandlerRx;
import com.tracelink.dnp.sdk.handlers.events.generic.GenericCreateEventHandlerRx;
import com.tracelink.dnp.sdk.handlers.events.generic.GenericDeleteEventHandlerRx;
import com.tracelink.dnp.sdk.handlers.events.generic.GenericDownloadEventHandlerRx;
import com.tracelink.dnp.sdk.handlers.events.generic.GenericExportEventHandlerRx;
import com.tracelink.dnp.sdk.handlers.events.generic.GenericIdentityEventHandlerRx;
import com.tracelink.dnp.sdk.handlers.events.generic.GenericImportEventHandlerRx;
import com.tracelink.dnp.sdk.handlers.events.generic.GenericQueryEventHandlerRx;
import com.tracelink.dnp.sdk.handlers.events.generic.GenericReadEventHandlerRx;
import com.tracelink.dnp.sdk.handlers.events.generic.GenericUpdateEventHandlerRx;
import com.tracelink.dnp.sdk.utils.EventUtils;
import org.apache.commons.lang3.StringUtils;
import org.apache.commons.lang3.tuple.Pair;
import org.junit.Test;

import java.util.List;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertNotEquals;
import static org.junit.Assert.assertNotNull;
import static org.junit.Assert.assertNull;

public class HandlerVerificationContextTest {

    @Test
    public void testGetGenericHandlerObjectTypeAndOperationPermission() {
        String dataType = "testapp:testObjectType:v1";
        test(null, null);

        List<Pair<String, String>> testingData = List.of(
                //expected null value
                Pair.of(null, null),
                Pair.of("", null),
                Pair.of("justSomeRandomString", null),
                Pair.of("testapp:upsert-apiKeyCredentials:v1", null),
                //add all generic types to test
                Pair.of(new GenericAddAttachmentEventHandlerRx(dataType).getInput(), EventUtils.DataObjectEventType.ADD_ATTACHMENT.getOperationPermissionName()),
                Pair.of(new GenericBrowseEventHandlerRx(dataType).getInput(), EventUtils.DataObjectEventType.BROWSE.getOperationPermissionName()),
                Pair.of(new GenericBulkReadEventHandlerRx(dataType).getInput(), EventUtils.DataObjectEventType.BULK_READ.getOperationPermissionName()),
                Pair.of(new GenericCloneEventHandlerRx(dataType).getInput(), EventUtils.DataObjectEventType.CLONE.getOperationPermissionName()),
                Pair.of(new GenericCreateEventHandlerRx(dataType).getInput(), EventUtils.DataObjectEventType.CREATE.getOperationPermissionName()),
                Pair.of(new GenericDeleteEventHandlerRx(dataType).getInput(), EventUtils.DataObjectEventType.DELETE.getOperationPermissionName()),
                Pair.of(new GenericDownloadEventHandlerRx(dataType).getInput(), EventUtils.DataObjectEventType.DOWNLOAD_ATTACHMENT.getOperationPermissionName()),
                Pair.of(new GenericExportEventHandlerRx(dataType).getInput(), EventUtils.DataObjectEventType.EXPORT.getOperationPermissionName()),
                Pair.of(new GenericIdentityEventHandlerRx(dataType).getInput(), EventUtils.DataObjectEventType.IDENTITY.getOperationPermissionName()),
                Pair.of(new GenericImportEventHandlerRx(dataType).getInput(), EventUtils.DataObjectEventType.IMPORT.getOperationPermissionName()),
                Pair.of(new GenericQueryEventHandlerRx(dataType).getInput(), EventUtils.DataObjectEventType.QUERY.getOperationPermissionName()),
                Pair.of(new GenericReadEventHandlerRx(dataType).getInput(), EventUtils.DataObjectEventType.READ.getOperationPermissionName()),
                Pair.of(new GenericUpdateEventHandlerRx(dataType).getInput(), EventUtils.DataObjectEventType.UPDATE.getOperationPermissionName()),
                //non-generic standard handlers to test
                Pair.of("testapp:create-apiKey:v1", EventUtils.DataObjectEventType.CREATE.getOperationPermissionName())
        );

        testingData.forEach(pair -> test(pair.getKey(), pair.getValue()));
    }

    private void test(String fqnEventName, String expectedOperationPermission) {
        var eventNameInfo = EventUtils.StandardEventNameInfo.parse(fqnEventName);
        if (StringUtils.isBlank(expectedOperationPermission)) {
            assertNull(eventNameInfo);
        } else {
            assertNotNull(eventNameInfo);
            assertEquals("testapp", eventNameInfo.getAppName());
            assertNotNull(eventNameInfo.getObjectTypeName());
            assertEquals(expectedOperationPermission, eventNameInfo.getEventType().getOperationPermissionName());
            assertNotEquals(eventNameInfo.getObjectTypeName(), eventNameInfo.getEventType().getOperationPermissionName());
        }
    }
}