package com.tracelink.dnp.sdk.utils;

public class CaseUtils {

    /**
     * Converts camelCase to snake_case
     *
     * @param input camelCase string
     * @return snake_case string
     */
    public static String camelCaseToSnakeCase(String input) {
        StringBuilder builder = new StringBuilder();
        for (int i = 0; i < input.length(); i++) {
            char ch = input.charAt(i);
            if (Character.isUpperCase(ch)) {
                builder.append('_');
                builder.append(Character.toLowerCase(ch));
            } else {
                builder.append(ch);
            }
        }
        return builder.toString();
    }


    /**
     * Converts snake_case to camelCase
     *
     * @param input snake_case string
     * @return camelCase string
     */
    public static String snakeCaseToCamelCase(String input) {
        StringBuilder builder = new StringBuilder();
        String[] subStrings = input.split("_");
        for (int i = 0; i < subStrings.length; i++) {
            for (int j = 0; j < subStrings[i].length(); j++) {
                char ch = subStrings[i].charAt(j);
                if (i != 0 && j == 0) {
                    builder.append(Character.toUpperCase(ch));
                } else {
                    builder.append(ch);
                }
            }
        }
        return builder.toString();
    }

}
