package io.vertx.core.tracelink.impl.launcher.commands;

import org.junit.Test;
import org.junit.runner.RunWith;
import org.junit.runners.JUnit4;

import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertTrue;

@RunWith(JUnit4.class)
public class TLFileSelectorTest {

    @Test
    public void testMatchPath_exactMatch() {
        assertTrue(TLFileSelector.matchPath("test.txt", "test.txt"));
    }

    @Test
    public void testMatchPath_caseSensitiveMismatch() {
        assertFalse(TLFileSelector.matchPath("Test.txt", "test.txt"));
    }

    @Test
    public void testMatchPath_singleQuestionMark() {
        assertTrue(TLFileSelector.matchPath("t?st.txt", "test.txt"));
    }

    @Test
    public void testMatchPath_multipleQuestionMarks() {
        assertTrue(TLFileSelector.matchPath("t??t.txt", "test.txt"));
    }

    @Test
    public void testMatchPath_singleStar() {
        assertTrue(TLFileSelector.matchPath("*test.txt", "test.txt"));
        assertTrue(TLFileSelector.matchPath("test*.txt", "test.txt"));
        assertTrue(TLFileSelector.matchPath("t*st.txt", "test.txt"));
        assertTrue(TLFileSelector.matchPath("t*e*s*t.txt", "test.txt"));
    }

    @Test
    public void testMatchPath_multipleStars() {
        assertTrue(TLFileSelector.matchPath("**test.txt", "test.txt"));
        assertTrue(TLFileSelector.matchPath("test**.txt", "test.txt"));
        assertTrue(TLFileSelector.matchPath("t**e**s**t.txt", "test.txt"));
    }

    @Test
    public void testMatchPath_starAtBeginningAndEnd() {
        assertTrue(TLFileSelector.matchPath("**test**.txt", "test.txt"));
    }

    @Test
    public void testMatchPath_starInMiddle() {
        assertTrue(TLFileSelector.matchPath("t**e**s**t.txt", "test.txt"));
    }

    @Test
    public void testMatchPath_questionMarkAndStar() {
        assertFalse(TLFileSelector.matchPath("t?*e*s*t.txt", "test.txt"));
    }

    @Test
    public void testMatchPath_questionMarkAndStarAtBeginningAndEnd() {
        assertFalse(TLFileSelector.matchPath("?**t?*e*s*t**.txt", "test.txt"));
    }

    @Test
    public void testMatchPath_questionMarkAndStarInMiddle() {
        assertFalse(TLFileSelector.matchPath("t?*e*s?t.txt", "test.txt"));
    }

    @Test
    public void testMatchPath_multipleStarsAndQuestionMarks() {
        assertTrue(TLFileSelector.matchPath("t**e**s**t.t?t", "test.txt"));
    }

    @Test
    public void testMatchPath_noMatch() {
        assertFalse(TLFileSelector.matchPath("test.txt", "not_test.txt"));
    }

    @Test
    public void testMatchPath_match_singleStar() {
        assertTrue(TLFileSelector.matchPath("*test.txt", "not_test.txt"));
    }

    @Test
    public void testMatchPath_noMatch_multipleStars() {
        assertFalse(TLFileSelector.matchPath("**tst.txt", "not_test.txt"));
    }

    @Test
    public void testMatchPath_match_starAtBeginningAndEnd() {
        assertTrue(TLFileSelector.matchPath("**test**.txt", "not_test.txt"));
    }

    @Test
    public void testMatchPath_match_starsAtEnd() {
        assertTrue(TLFileSelector.matchPath("not_**.**/**", "not_test.txt"));
    }

    @Test
    public void testMatchPath_noMatch_starInMiddle() {
        assertFalse(TLFileSelector.matchPath("t**e**s**t.txt", "not_test.txt"));
    }

    @Test
    public void testMatchPath_noMatch_questionMarkAndStar() {
        assertFalse(TLFileSelector.matchPath("t?*e*s*t.txt", "not_test.txt"));
    }

    @Test
    public void testMatchPath_match_questionMarkAndStarAtBeginningAndEnd() {
        assertTrue(TLFileSelector.matchPath("?**t?*e*s*t**.txt", "not_test.txt"));
    }

    @Test
    public void testMatchPath_noMatch_questionMarkAndStarInMiddle() {
        assertFalse(TLFileSelector.matchPath("t?*e*s?t.txt", "not_test.txt"));
    }

    @Test
    public void testMatchPath_noMatch_multipleStarsAndQuestionMarks() {
        assertFalse(TLFileSelector.matchPath("t**e**s**t.t??t", "not_test.txt"));
    }
}
