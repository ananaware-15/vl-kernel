package com.tracelink.dnp.sdk.utils;

import org.apache.commons.lang3.tuple.Pair;
import software.amazon.awssdk.services.s3.model.Tag;

import java.util.HashSet;
import java.util.HashMap;
import java.util.List;
import java.util.Set;
import java.util.Map;

public class AVScan {

    public enum Type {
        CLAM_AV("av-scan"),
        GUARD_DUTY("GuardDutyMalwareScanStatus");

        private final String value;

        Type(String value) {
            this.value = value;
        }

        public String getValue() {
            return value;
        }
    }


    public enum Classification {
        CLEAN(Set.of(
                Pair.of(Type.CLAM_AV, "clean"),
                Pair.of(Type.GUARD_DUTY, "NO_THREATS_FOUND")
        )),
        UNSUPPORTED(Set.of(
                Pair.of(Type.CLAM_AV, "oversized"),
                Pair.of(Type.GUARD_DUTY, "UNSUPPORTED")
        )),
        FAILED(Set.of(
                Pair.of(Type.CLAM_AV, "failed"),
                Pair.of(Type.GUARD_DUTY, "FAILED"),
                Pair.of(Type.GUARD_DUTY, "ACCESS_DENIED")
        )),
        UNSCANNED(Set.of(
                Pair.of(Type.CLAM_AV, "unscanned")
        )),
        INFECTED(Set.of(
                Pair.of(Type.CLAM_AV, "infected"),
                Pair.of(Type.GUARD_DUTY, "THREATS_FOUND")
        ));

        private final Set<Pair<Type, String>> typeValuePairs;

        // Static lookup map for O(1) classification lookup
        private static final Map<Pair<Type, String>, Classification> LOOKUP_MAP = new HashMap<>();
        private static final Map<String, Type> VALUE_TO_TYPE_MAP = new HashMap<>();

        static {
            // Pre-compute all Type+value -> Classification mappings
            for (Classification classification : Classification.values()) {
                for (Pair<Type, String> pair : classification.typeValuePairs) {
                    LOOKUP_MAP.put(pair, classification);
                }
            }
        }

        static {
            // Pre-compute value -> Type mappings
            for (Type type : Type.values()) {
                VALUE_TO_TYPE_MAP.put(type.getValue(), type);
            }

            // Pre-compute all Type+value -> Classification mappings
            for (Classification classification : Classification.values()) {
                for (Pair<Type, String> pair : classification.typeValuePairs) {
                    LOOKUP_MAP.put(pair, classification);
                }
            }
        }

        Classification(Set<Pair<Type, String>> typeValuePairs) {
            this.typeValuePairs = new HashSet<>(typeValuePairs);
        }

        /**
         * Determines the antivirus scan classification based on AWS S3 object tags.
         * This method analyzes tags from S3 objects to identify scan results from various
         * antivirus scanners (ClamAV, GuardDuty) and returns the most severe classification
         * found. When multiple classifications are present, the one with the highest ordinal
         * value (most severe) is returned.
         *
         * @param tags the list of AWS S3 tags to analyze for antivirus scan results.
         *             Each tag contains a key-value pair where the key identifies the
         *             scanner type and the value indicates the scan result. May be null.
         * @return the most severe Classification found in the tags, or null if no tags
         *         are provided or no recognized scan results are found. Classifications
         *         are ordered by severity: CLEAN < UNSUPPORTED < FAILED < INFECTED.
         */
        public static Classification getClassificationFromTags(List<Tag> tags) {
            if (tags == null) {
                return null;
            }

            Classification result = null;

            // Check each tag to see if it matches any known scan type and value
            for (Tag tag : tags) {
                // Find the scan type that matches this tag key
                Type matchingType = VALUE_TO_TYPE_MAP.get(tag.key());

                if (matchingType != null) {
                    // O(1) lookup using pre-computed map
                    Classification classification = LOOKUP_MAP.get(Pair.of(matchingType, tag.value()));
                    if (classification != null && (result == null || classification.ordinal() > result.ordinal())) {
                        result = classification;
                    }
                }
            }

            return result;
        }
    }
}
