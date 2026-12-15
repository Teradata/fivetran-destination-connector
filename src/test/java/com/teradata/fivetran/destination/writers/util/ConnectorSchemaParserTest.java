package com.teradata.fivetran.destination.writers.util;

import org.junit.jupiter.api.Test;

import java.util.Arrays;
import java.util.List;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

class ConnectorSchemaParserTest {

    @Test
    void tokenizeSplitsOnDefaultDelimiters() {
        ConnectorSchemaParser p = new ConnectorSchemaParser();
        assertEquals(Arrays.asList("a", "b", "c"), p.tokenize("a,b;c"));
    }

    @Test
    void tokenizeEmptyAndNullReturnEmptyList() {
        ConnectorSchemaParser p = new ConnectorSchemaParser();
        assertTrue(p.tokenize("").isEmpty());
        assertTrue(p.tokenize(null).isEmpty());
    }

    @Test
    void tokenizeWithMaxTokensOneReturnsWholeText() {
        ConnectorSchemaParser p = new ConnectorSchemaParser();
        assertEquals(Arrays.asList("a,b,c"), p.tokenize("a,b,c", 1, false));
    }

    @Test
    void tokenizeDoesNotSplitInsideQuotes() {
        ConnectorSchemaParser p = new ConnectorSchemaParser();
        List<String> tokens = p.tokenize("\"x,y\",z");
        assertEquals(2, tokens.size());
        assertTrue(tokens.get(0).contains("x,y"));
        assertEquals("z", tokens.get(1));
    }

    @Test
    void tokenizeDoesNotSplitInsideBrackets() {
        ConnectorSchemaParser p = new ConnectorSchemaParser();
        List<String> tokens = p.tokenize("DECIMAL(10,2),INT");
        assertEquals(2, tokens.size());
        assertEquals("DECIMAL(10,2)", tokens.get(0));
        assertEquals("INT", tokens.get(1));
    }

    @Test
    void customDelimiterReplacesDefaults() {
        ConnectorSchemaParser p = new ConnectorSchemaParser();
        p.setDelimChar('|');
        assertEquals(Arrays.asList("a,b", "c"), p.tokenize("a,b|c"));
    }

    @Test
    void addDelimiterKeepsDefaults() {
        ConnectorSchemaParser p = new ConnectorSchemaParser();
        p.addDelimChar('|');
        assertEquals(Arrays.asList("a", "b", "c"), p.tokenize("a|b,c"));
    }

    @Test
    void escapedDelimiterIsNotASplit() {
        ConnectorSchemaParser p = new ConnectorSchemaParser();
        List<String> tokens = p.tokenize("a\\,b,c");
        assertEquals(2, tokens.size());
        assertEquals("c", tokens.get(1));
    }

    @Test
    void isQuotedRecognisesFullyQuotedText() {
        ConnectorSchemaParser p = new ConnectorSchemaParser();
        assertTrue(p.isQuoted("\"hello\""));
        assertTrue(p.isQuoted("'hello'"));
        assertFalse(p.isQuoted("hello"));
        assertFalse(p.isQuoted(""));
        assertFalse(p.isQuoted(null));
    }

    @Test
    void isQuotedRespectsIgnoreQuotes() {
        ConnectorSchemaParser p = new ConnectorSchemaParser();
        p.setIgnoreQuotes(true);
        assertFalse(p.isQuoted("\"hello\""));
    }

    @Test
    void isQuotedTrimsSpacesWhenConfigured() {
        ConnectorSchemaParser p = new ConnectorSchemaParser();
        p.setTrimSpaces(true);
        assertTrue(p.isQuoted("  \"hi\"  "));
        assertFalse(p.isQuoted("  \"hi\"  ", false));
    }

    @Test
    void matchBracketsCanBeDisabled() {
        ConnectorSchemaParser p = new ConnectorSchemaParser();
        p.setMatchBrackets(false);
        assertEquals(Arrays.asList("a(b", "c"), p.tokenize("a(b,c"));
    }

    @Test
    void customQuoteAndBracketChars() {
        ConnectorSchemaParser p = new ConnectorSchemaParser();
        p.setQuoteChar('`');
        p.setBracketChars('[', ']');
        assertTrue(p.isQuoted("`x`"));
        assertEquals(Arrays.asList("[a,b]", "c"), p.tokenize("[a,b],c"));
    }

    @Test
    void ignoreContinuousDelimiterDropsEmptyTokens() {
        ConnectorSchemaParser p = new ConnectorSchemaParser();
        p.setIgnoreContinousDelim(true);
        assertEquals(Arrays.asList("a", "b"), p.tokenize("a,,b"));
    }

    @Test
    void tokenizeKeepEscapeRetainsEscapeCharacter() {
        ConnectorSchemaParser p = new ConnectorSchemaParser();
        List<String> tokens = p.tokenizeKeepEscape("a\\,b,c");
        assertEquals(2, tokens.size());
        assertTrue(tokens.get(0).contains("\\"));
    }

    @Test
    void setEscapeCharacterChangesEscaping() {
        ConnectorSchemaParser p = new ConnectorSchemaParser();
        p.setEscapeChar('!');
        assertEquals(Arrays.asList("a,b", "c"), p.tokenize("a!,b,c"));
    }
}
