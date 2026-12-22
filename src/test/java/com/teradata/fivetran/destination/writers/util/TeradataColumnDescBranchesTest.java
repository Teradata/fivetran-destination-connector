package com.teradata.fivetran.destination.writers.util;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

import org.junit.jupiter.api.Test;

/** Remaining branches of TeradataColumnDesc.getTypeStringWithoutNullability(). */
class TeradataColumnDescBranchesTest {

    private static TeradataColumnDesc col(String typeName, int type) {
        TeradataColumnDesc c = new TeradataColumnDesc();
        c.setName("c");
        c.setTypeName(typeName);
        c.setType(type);
        c.setNullable(true);
        return c;
    }

    @Test
    void blobUsesLobLength() {
        TeradataColumnDesc b = col("BLOB", java.sql.Types.BLOB);
        b.setLength(1024L);
        assertEquals("BLOB(1024)", b.getTypeStringWithoutNullability());
    }

    @Test
    void clobCharacterSetFollowsCharType() {
        TeradataColumnDesc latin = col("CLOB", java.sql.Types.CLOB);
        latin.setLength(100L);
        latin.setCharType(1);
        assertTrue(latin.getTypeStringWithoutNullability().contains("CHARACTER SET LATIN"));

        TeradataColumnDesc uni = col("CLOB", java.sql.Types.CLOB);
        uni.setLength(100L);
        uni.setCharType(2);
        assertTrue(uni.getTypeStringWithoutNullability().contains("CHARACTER SET UNICODE"));
    }

    @Test
    void varcharUnicodeCaseSensitive() {
        TeradataColumnDesc v = col("VARCHAR", java.sql.Types.VARCHAR);
        v.setLength(10L);
        v.setCharType(2);
        v.setCaseSensitive(true);
        String s = v.getTypeStringWithoutNullability();
        assertTrue(s.contains("CHARACTER SET UNICODE"));
        assertTrue(s.contains("CASESPECIFIC"));
        assertFalse(s.contains("NOT CASESPECIFIC"));
    }

    @Test
    void charLatinCharacterSet() {
        TeradataColumnDesc c = col("CHAR", java.sql.Types.CHAR);
        c.setLength(3L);
        c.setCharType(1);
        assertTrue(c.getTypeStringWithoutNullability().contains("CHARACTER SET LATIN"));
    }

    @Test
    void numberWithinPrecisionUsesExplicitPrecisionAndScale() {
        TeradataColumnDesc n = col("NUMBER", java.sql.Types.NUMERIC);
        n.setPrecision(10);
        n.setScale(2);
        assertEquals("NUMBER(10, 2)", n.getTypeStringWithoutNullability());
    }

    @Test
    void numberWithLargePrecisionAndNoScaleUsesStarOnly() {
        TeradataColumnDesc n = col("NUMBER", java.sql.Types.NUMERIC);
        n.setPrecision(50);
        n.setScale(0);
        assertEquals("NUMBER(*)", n.getTypeStringWithoutNullability());
    }

    @Test
    void numericNotNamedNumberUsesNumericKeyword() {
        TeradataColumnDesc n = col("NUMERIC", java.sql.Types.NUMERIC);
        n.setPrecision(12);
        n.setScale(4);
        assertEquals("NUMERIC(12, 4)", n.getTypeStringWithoutNullability());
    }

    @Test
    void periodTypesInStructBranch() {
        assertTrue(col("PERIOD(DATE)", java.sql.Types.STRUCT).getTypeStringWithoutNullability().contains("PERIOD(DATE)"));
        assertTrue(col("PERIOD(TIME(3))", java.sql.Types.STRUCT).getTypeStringWithoutNullability().contains("PERIOD(TIME"));
        assertTrue(col("PERIOD(TIMESTAMP(6))", java.sql.Types.STRUCT).getTypeStringWithoutNullability().contains("PERIOD(TIMESTAMP"));
        assertNotNull(col("ROW_TYPE", java.sql.Types.STRUCT).getTypeStringWithoutNullability());
    }

    @Test
    void intervalAndOtherTypes() {
        TeradataColumnDesc interval = col("INTERVAL DAY TO SECOND", java.sql.Types.OTHER);
        interval.setFormat("-(4)9.99");
        assertTrue(interval.getTypeStringWithoutNullability().startsWith("INTERVAL"));

        TeradataColumnDesc other = col("SOME_OTHER", java.sql.Types.OTHER);
        assertNotNull(other.getTypeStringWithoutNullability());
    }

    @Test
    void timeAndTimestampWithScaleAndTimeZone() {
        TeradataColumnDesc t = col("TIME WITH TIME ZONE", java.sql.Types.TIME);
        t.setScale(3);
        assertTrue(t.getTypeStringWithoutNullability().startsWith("TIME(3)"));

        TeradataColumnDesc ts = col("TIMESTAMP WITH TIME ZONE", java.sql.Types.TIMESTAMP);
        ts.setScale(3);
        assertTrue(ts.getTypeStringWithoutNullability().startsWith("TIMESTAMP(3)"));
    }

    @Test
    void binaryAndLongVarbinaryTypes() {
        TeradataColumnDesc lvb = col("LONG VARBYTE", java.sql.Types.LONGVARBINARY);
        lvb.setLength(64L);
        assertNotNull(lvb.getTypeStringWithoutNullability());

        TeradataColumnDesc bin = col("BYTE", java.sql.Types.BINARY);
        bin.setLength(4L);
        assertEquals("BYTE(4)", bin.getTypeStringWithoutNullability());
    }
}
