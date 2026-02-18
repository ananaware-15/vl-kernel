package com.tracelink.dnp.sdk.utils;

import org.junit.Test;
import software.amazon.awssdk.services.s3.model.Tag;

import java.util.Collections;
import java.util.List;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertNull;

public class AVScanTest {

    @Test
    public void testGetClassificationFromTagsNullInput() {
        AVScan.Classification result = AVScan.Classification.getClassificationFromTags(null);
        assertNull("Should return null when tags list is null", result);
    }

    @Test
    public void testGetClassificationFromTagsEmptyList() {
        AVScan.Classification result = AVScan.Classification.getClassificationFromTags(Collections.emptyList());
        assertNull("Should return null when tags list is empty", result);
    }

    @Test
    public void testGetClassificationFromTagsValidTypeAndValue() {
        List<Tag> tags = List.of(
                Tag.builder().key("av-scan").value("clean").build(),
                Tag.builder().key("other-tag").value("other-value").build()
        );

        AVScan.Classification result = AVScan.Classification.getClassificationFromTags(tags);
        assertEquals("Should return CLEAN when av-scan tag has value 'clean'", AVScan.Classification.CLEAN, result);
    }

    @Test
    public void testGetClassificationFromTagsValidTypeButInvalidValue() {
        List<Tag> tags = List.of(
                Tag.builder().key("av-scan").value("unknown-value").build()
        );

        AVScan.Classification result = AVScan.Classification.getClassificationFromTags(tags);
        assertNull("Should return null when tag key matches valid Type but value is not in LOOKUP_MAP", result);
    }

    @Test
    public void testGetClassificationFromTagsNoMatchingTypeEnumValues() {
        List<Tag> tags = List.of(
                Tag.builder().key("unknown-tag").value("some-value").build(),
                Tag.builder().key("another-tag").value("another-value").build()
        );

        AVScan.Classification result = AVScan.Classification.getClassificationFromTags(tags);
        assertNull("Should return null when no tag keys match any valid Type enum values", result);
    }

    @Test
    public void testGetClassificationFromTagsMultipleValidTagsReturnsMostSerious() {
        List<Tag> tags = List.of(
                Tag.builder().key("av-scan").value("clean").build(),
                Tag.builder().key("GuardDutyMalwareScanStatus").value("THREATS_FOUND").build()
        );

        AVScan.Classification result = AVScan.Classification.getClassificationFromTags(tags);
        assertEquals("Should return INFECTED (most serious) when multiple tags have valid Type-value pairs", AVScan.Classification.INFECTED, result);
    }

    @Test
    public void testGetClassificationFromTagsWithNullKeyValues() {
        List<Tag> tags = List.of(
                Tag.builder().key(null).value("some-value").build(),
                Tag.builder().key("av-scan").value("clean").build(),
                Tag.builder().key(null).value("another-value").build()
        );

        AVScan.Classification result = AVScan.Classification.getClassificationFromTags(tags);
        assertEquals("Should handle null key values gracefully and return CLEAN from valid tag", AVScan.Classification.CLEAN, result);
    }

    @Test
    public void testGetClassificationFromTagsWithNullValueHandling() {
        List<Tag> tags = List.of(
                Tag.builder().key("av-scan").value(null).build(),
                Tag.builder().key("av-scan").value("clean").build()
        );

        AVScan.Classification result = AVScan.Classification.getClassificationFromTags(tags);
        assertEquals("Should handle null value and continue processing to find valid tag", AVScan.Classification.CLEAN, result);
    }

    @Test
    public void testGetClassificationFromTagsValidTypeKeysButAllNullValues() {
        List<Tag> tags = List.of(
                Tag.builder().key("av-scan").value(null).build(),
                Tag.builder().key("GuardDutyMalwareScanStatus").value(null).build()
        );

        AVScan.Classification result = AVScan.Classification.getClassificationFromTags(tags);
        assertNull("Should return null when tag keys are valid Type enum values but all corresponding values are null", result);
    }

    @Test
    public void testGetClassificationFromTagsProcessesInOrderAndReturnsMostSerious() {
        List<Tag> tags = List.of(
                Tag.builder().key("invalid-tag").value("some-value").build(),
                Tag.builder().key("av-scan").value("clean").build(),
                Tag.builder().key("GuardDutyMalwareScanStatus").value("THREATS_FOUND").build()
        );

        AVScan.Classification result = AVScan.Classification.getClassificationFromTags(tags);
        assertEquals("Should return INFECTED (most serious) most serious match (THREATS_FOUND) and not process subsequent tags", AVScan.Classification.INFECTED, result);
    }
}
