package com.teradata.fivetran.destination.writers.util;

import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

class TeradataColumnDescTest {

    private static TeradataColumnDesc column(String name, String typeName, int type, boolean nullable) {
        TeradataColumnDesc c = new TeradataColumnDesc();
        c.setName(name);
        c.setTypeName(typeName);
        c.setType(type);
        c.setNullable(nullable);
        return c;
    }

    @Test
    void settersAndGettersRoundTrip() {
        TeradataColumnDesc c = new TeradataColumnDesc();
        c.setName("col");
        c.setTypeName("VARCHAR");
        c.setClassName("java.lang.String");
        c.setFormat("X(10)");
        c.setType(java.sql.Types.VARCHAR);
        c.setPrecision(10);
        c.setScale(2);
        c.setLength(10L);
        c.setNullable(false);
        c.setCaseSensitive(true);
        c.setCharType(2);

        assertEquals("col", c.getName());
        assertEquals("VARCHAR", c.getTypeName());
        assertEquals("java.lang.String", c.getClassName());
        assertEquals("X(10)", c.getFormat());
        assertEquals(java.sql.Types.VARCHAR, c.getType());
        assertEquals(10, c.getPrecision());
        assertEquals(2, c.getScale());
        assertEquals(10L, c.getLength());
        assertFalse(c.isNullable());
        assertTrue(c.isCaseSensitive());
        assertEquals(2, c.getCharType());
    }

    @Test
    void copyConstructorCopiesFields() {
        TeradataColumnDesc original = column("a", "INTEGER", java.sql.Types.INTEGER, true);
        original.setPrecision(9);
        TeradataColumnDesc copy = new TeradataColumnDesc(original);

        assertEquals("a", copy.getName());
        assertEquals("INTEGER", copy.getTypeName());
        assertEquals(java.sql.Types.INTEGER, copy.getType());
        assertEquals(9, copy.getPrecision());
        assertTrue(copy.isNullable());
    }

    @Test
    void lobLengthUsesKilobyteAndMegabyteSuffixes() {
        TeradataColumnDesc c = new TeradataColumnDesc();
        c.setLength(500L);
        assertEquals("500", c.getLobLengthInKMG());
        c.setLength(2048L);
        assertEquals("2K", c.getLobLengthInKMG());
        c.setLength(2L * 1024 * 1024);
        assertEquals("2M", c.getLobLengthInKMG());
    }

    @Test
    void typeStringIncludesNullability() {
        TeradataColumnDesc nullable = column("a", "INTEGER", java.sql.Types.INTEGER, true);
        TeradataColumnDesc notNull = column("a", "INTEGER", java.sql.Types.INTEGER, false);
        assertTrue(nullable.getTypeString().endsWith(" NULL"));
        assertTrue(notNull.getTypeString().endsWith(" NOT NULL"));
    }

    @Test
    void detectsTimeAndTimestampWithTimeZoneTypeNames() {
        assertTrue(TeradataColumnDesc.isTimeWithTimeZoneType("TIME WITH TIME ZONE"));
        assertFalse(TeradataColumnDesc.isTimeWithTimeZoneType("TIME"));
        assertTrue(TeradataColumnDesc.isTimestampWithTimeZoneType("timestamp with time zone"));
        assertFalse(TeradataColumnDesc.isTimestampWithTimeZoneType("TIMESTAMP"));
    }

    @Test
    void usingStringForVarcharScalesByCharset() {
        TeradataColumnDesc c = column("v", "VARCHAR", java.sql.Types.VARCHAR, true);
        c.setLength(10L);
        assertEquals("VARCHAR(10)", c.getTypeString4Using("LATIN", 6, 6));
        assertEquals("VARCHAR(20)", c.getTypeString4Using("UTF16", 6, 6));
        assertEquals("VARCHAR(30)", c.getTypeString4Using("UTF8", 6, 6));
    }

    @Test
    void usingStringForDecimalAndNumeric() {
        TeradataColumnDesc d = column("d", "DECIMAL", java.sql.Types.DECIMAL, true);
        d.setScale(3);
        assertEquals("DECIMAL (38, 3)", d.getTypeString4Using("LATIN", 6, 6));
    }

    @Test
    void usingStringForTimeAndTimestampAsChar() {
        TeradataColumnDesc t = column("t", "TIME", java.sql.Types.TIME, true);
        assertEquals("CHAR(8)", t.getTypeString4Using("LATIN", 0, 0));
        assertEquals("CHAR(15)", t.getTypeString4Using("LATIN", 6, 0));

        TeradataColumnDesc ts = column("ts", "TIMESTAMP", java.sql.Types.TIMESTAMP, true);
        assertEquals("CHAR(19)", ts.getTypeString4Using("LATIN", 0, 0));
        assertEquals("CHAR(26)", ts.getTypeString4Using("LATIN", 0, 6));
    }

    @Test
    void usingStringForClobUsesLobLength() {
        TeradataColumnDesc c = column("c", "CLOB", java.sql.Types.CLOB, true);
        c.setLength(4096L);
        assertEquals("CLOB(4K)", c.getTypeString4Using("LATIN", 6, 6));
    }

    @Test
    void withoutNullabilityOmitsNullSuffix() {
        TeradataColumnDesc c = column("a", "INTEGER", java.sql.Types.INTEGER, false);
        assertFalse(c.getTypeStringWithoutNullability().contains("NULL"));
    }
}
