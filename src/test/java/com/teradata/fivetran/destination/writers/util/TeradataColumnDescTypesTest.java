package com.teradata.fivetran.destination.writers.util;

import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

/** Covers the per-SQL-type branches of TeradataColumnDesc.getTypeStringWithoutNullability(). */
class TeradataColumnDescTypesTest {

    private static TeradataColumnDesc col(String typeName, int type) {
        TeradataColumnDesc c = new TeradataColumnDesc();
        c.setName("c");
        c.setTypeName(typeName);
        c.setType(type);
        c.setNullable(true);
        return c;
    }

    @Test
    void integerFamilyTypes() {
        assertEquals("INTEGER", col("INTEGER", java.sql.Types.INTEGER).getTypeStringWithoutNullability());
        assertEquals("SMALLINT", col("SMALLINT", java.sql.Types.SMALLINT).getTypeStringWithoutNullability());
        assertEquals("BIGINT", col("BIGINT", java.sql.Types.BIGINT).getTypeStringWithoutNullability());
        assertEquals("BYTEINT", col("BYTEINT", java.sql.Types.TINYINT).getTypeStringWithoutNullability());
    }

    @Test
    void floatingPointTypes() {
        assertEquals("FLOAT", col("FLOAT", java.sql.Types.FLOAT).getTypeStringWithoutNullability());
        assertEquals("REAL", col("REAL", java.sql.Types.REAL).getTypeStringWithoutNullability());
        assertEquals("DOUBLE PRECISION", col("DOUBLE", java.sql.Types.DOUBLE).getTypeStringWithoutNullability());
    }

    @Test
    void decimalNumericWithPrecisionAndScale() {
        TeradataColumnDesc d = col("DECIMAL", java.sql.Types.DECIMAL);
        d.setPrecision(10);
        d.setScale(2);
        assertEquals("DECIMAL(10, 2)", d.getTypeStringWithoutNullability());
    }

    @Test
    void numberTypeWithLargePrecisionUsesStarNotation() {
        TeradataColumnDesc n = col("NUMBER", java.sql.Types.NUMERIC);
        n.setPrecision(50);
        n.setScale(3);
        assertEquals("NUMBER(*, 3)", n.getTypeStringWithoutNullability());
    }

    @Test
    void charVarcharAndLongVarcharAsCharacterSet() {
        TeradataColumnDesc c = col("CHAR", java.sql.Types.CHAR);
        c.setLength(5L);
        assertEquals("CHAR(5) NOT CASESPECIFIC", c.getTypeStringWithoutNullability());

        TeradataColumnDesc v = col("VARCHAR", java.sql.Types.VARCHAR);
        v.setLength(40L);
        assertEquals("VARCHAR(40) NOT CASESPECIFIC", v.getTypeStringWithoutNullability());

        TeradataColumnDesc lv = col("LONG VARCHAR", java.sql.Types.LONGVARCHAR);
        lv.setLength(100L);
        assertTrue(lv.getTypeStringWithoutNullability().startsWith("LONG VARCHAR"));
    }

    @Test
    void binaryTypes() {
        TeradataColumnDesc b = col("BYTE", java.sql.Types.BINARY);
        b.setLength(8L);
        assertEquals("BYTE(8)", b.getTypeStringWithoutNullability());

        TeradataColumnDesc vb = col("VARBYTE", java.sql.Types.VARBINARY);
        vb.setLength(16L);
        assertEquals("VARBYTE(16)", vb.getTypeStringWithoutNullability());
    }

    @Test
    void dateAndTimeTypes() {
        assertEquals("DATE", col("DATE", java.sql.Types.DATE).getTypeStringWithoutNullability());

        TeradataColumnDesc t = col("TIME", java.sql.Types.TIME);
        t.setScale(3);
        assertTrue(t.getTypeStringWithoutNullability().startsWith("TIME"));

        TeradataColumnDesc tz = col("TIME WITH TIME ZONE", java.sql.Types.TIME);
        assertTrue(tz.getTypeStringWithoutNullability().contains("TIME"));

        TeradataColumnDesc ts = col("TIMESTAMP", java.sql.Types.TIMESTAMP);
        ts.setScale(6);
        assertTrue(ts.getTypeStringWithoutNullability().startsWith("TIMESTAMP"));

        TeradataColumnDesc tsz = col("TIMESTAMP WITH TIME ZONE", java.sql.Types.TIMESTAMP);
        assertTrue(tsz.getTypeStringWithoutNullability().contains("TIMESTAMP"));
    }

    @Test
    void lobTypes() {
        TeradataColumnDesc blob = col("BLOB", java.sql.Types.BLOB);
        blob.setLength(2048L);
        assertTrue(blob.getTypeStringWithoutNullability().startsWith("BLOB("));

        TeradataColumnDesc clob = col("CLOB", java.sql.Types.CLOB);
        clob.setLength(4096L);
        assertTrue(clob.getTypeStringWithoutNullability().startsWith("CLOB("));
    }

    @Test
    void booleanBitAndUnknownTypesFallBackToTypeName() {
        assertEquals("BOOLEAN", col("BOOLEAN", java.sql.Types.BOOLEAN).getTypeStringWithoutNullability());
        assertEquals("BIT", col("BIT", java.sql.Types.BIT).getTypeStringWithoutNullability());
        assertEquals("ARRAY", col("ARRAY", java.sql.Types.ARRAY).getTypeStringWithoutNullability());
        assertEquals("JAVA_OBJECT", col("JAVA_OBJECT", java.sql.Types.JAVA_OBJECT).getTypeStringWithoutNullability());
        assertEquals("REF", col("REF", java.sql.Types.REF).getTypeStringWithoutNullability());
    }

    @Test
    void usingStringForOtherSmallTypesFallsBackToNonNullableType() {
        TeradataColumnDesc i = col("INTEGER", java.sql.Types.INTEGER);
        assertEquals("INTEGER", i.getTypeString4Using("LATIN", 6, 6));

        TeradataColumnDesc n = col("NULL", java.sql.Types.NULL);
        assertEquals("NULL", n.getTypeString4Using("LATIN", 6, 6));
    }

    @Test
    void usingStringForUtf8VarcharOther() {
        TeradataColumnDesc o = col("OTHER", java.sql.Types.OTHER);
        o.setLength(5L);
        assertEquals("VARCHAR(15)", o.getTypeString4Using("UTF8", 6, 6));
    }

    @Test
    void usingStringForCharTypeWithUtf16() {
        TeradataColumnDesc c = col("CHAR", java.sql.Types.CHAR);
        c.setLength(4L);
        assertEquals("VARCHAR(8)", c.getTypeString4Using("UTF16", 6, 6));
    }
}
