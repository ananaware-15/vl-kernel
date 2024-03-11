package com.tracelink.dnp.sdk.polyglot;

import java.util.function.Function;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

public abstract class AbstractFileAdapter implements FileAdapter {

    /**
     * Find text in source that matches pattern and replace using callback function.
     *
     * @param source  - Source string
     * @param pattern - Pattern to match
     * @param fn      - Replacement function
     * @return Updated source
     */
    protected static String replace(String source, Pattern pattern, Function<Matcher, String> fn) {
        final Matcher matcher = pattern.matcher(source);
        boolean result = matcher.find();
        if (result) {
            StringBuilder sb = new StringBuilder(source.length());
            int pos = 0;
            do {
                sb.append(source, pos, matcher.start());
                sb.append(fn.apply(matcher));
                pos = matcher.end();
            } while (matcher.find());
            sb.append(source, pos, source.length());
            return sb.toString();
        }
        return source;
    }
}
