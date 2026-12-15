package com.teradata.fivetran.destination;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.sql.Timestamp;
import java.util.List;
import java.util.Map;

import org.junit.jupiter.api.Test;

import fivetran_sdk.v2.Column;
import fivetran_sdk.v2.SoftTruncate;
import fivetran_sdk.v2.TruncateRequest;

/** Unit tests for the pure, connection-free helpers in TeradataJDBCUtil. */
class TeradataJDBCUtilHelpersTest {

    private static TeradataConfiguration conf(String database) {
        Map<String, String> m = new java.util.HashMap<>();
        m.put("host", "example.teradata.com");
        m.put("user", "u");
        m.put("td2password", "p");
        if (database != null) {
            m.put("database", database);
        }
        return new TeradataConfiguration(m);
    }

    @Test
    void validateHostAcceptsHostnamesAndIpv6Brackets() {
        TeradataJDBCUtil.validateHost("pe18-tdvm-smp-0053-01.labs.teradata.com");
        TeradataJDBCUtil.validateHost("[::1]:1025");
        assertEquals("example.com", TeradataJDBCUtil.sanitizeHost("example.com"));
    }

    @Test
    void validateHostRejectsEmptyNullAndInjectionCharacters() {
        assertThrows(IllegalArgumentException.class, () -> TeradataJDBCUtil.validateHost(null));
        assertThrows(IllegalArgumentException.class, () -> TeradataJDBCUtil.validateHost(""));
        assertThrows(IllegalArgumentException.class, () -> TeradataJDBCUtil.validateHost("host;drop"));
        assertThrows(IllegalArgumentException.class, () -> TeradataJDBCUtil.sanitizeHost("bad host"));
    }

    @Test
    void driverParameterTokenRejectsLineBreaksAndSemicolons() {
        TeradataJDBCUtil.validateDriverParameterToken("CHARSET=UTF8");
        assertThrows(IllegalArgumentException.class, () -> TeradataJDBCUtil.validateDriverParameterToken("a\nb"));
        assertThrows(IllegalArgumentException.class, () -> TeradataJDBCUtil.validateDriverParameterToken("a\rb"));
        assertThrows(IllegalArgumentException.class, () -> TeradataJDBCUtil.validateDriverParameterToken("a;b"));
    }

    @Test
    void withoutEarliestColumnDropsOnlyTheMarkerColumn() {
        Column keep = Column.newBuilder().setName("id").build();
        Column marker = Column.newBuilder().setName(TeradataJDBCUtil.FIVETRAN_EARLIEST_COLUMN).build();
        List<Column> out = TeradataJDBCUtil.withoutEarliestColumn(List.of(keep, marker));
        assertEquals(1, out.size());
        assertEquals("id", out.get(0).getName());
    }

    @Test
    void escapeIdentifierDoublesQuotesAndBackticks() {
        assertEquals("\"plain\"", TeradataJDBCUtil.escapeIdentifier("plain"));
        assertEquals("\"a\"\"b\"", TeradataJDBCUtil.escapeIdentifier("a\"b"));
        assertEquals("\"a``b\"", TeradataJDBCUtil.escapeIdentifier("a`b"));
    }

    @Test
    void escapeStringDoublesSingleQuotes() {
        assertEquals("'it''s'", TeradataJDBCUtil.escapeString("it's"));
    }

    @Test
    void escapeTableQualifiesDatabaseAndTable() {
        assertEquals("\"db\".\"tbl\"", TeradataJDBCUtil.escapeTable("db", "tbl"));
    }

    @Test
    void databaseNameUsesConfiguredDatabaseOrConfigDefault() {
        assertEquals("configured", TeradataJDBCUtil.getDatabaseName(conf("configured"), "schema"));
        // With no database configured, TeradataConfiguration.database() defaults to the login user.
        assertEquals("u", TeradataJDBCUtil.getDatabaseName(conf(null), "schema"));
    }

    @Test
    void tableNameIsSchemaUnderscoreTable() {
        assertEquals("sch_tbl", TeradataJDBCUtil.getTableName("sch", "tbl"));
    }

    @Test
    void timestampConversionHandlesNullTimestampAndString() {
        assertNull(TeradataJDBCUtil.getTimestampFromObject(null));
        assertNull(TeradataJDBCUtil.getLongFromTimestamp(null));

        Timestamp ts = Timestamp.valueOf("2024-01-02 03:04:05");
        assertEquals(ts, TeradataJDBCUtil.getTimestampFromObject(ts));
        assertEquals(ts.getTime(), TeradataJDBCUtil.getLongFromTimestamp(ts));
        assertEquals(ts, TeradataJDBCUtil.getTimestampFromObject("2024-01-02 03:04:05"));
    }

    @Test
    void truncateQueryForHardDeleteUsesDeleteStatement() {
        TruncateRequest req = TruncateRequest.newBuilder()
                .setSyncedColumn("_fivetran_synced")
                .build();
        String q = TeradataJDBCUtil.generateTruncateTableQuery("db", "tbl", req, "2024-01-01 00:00:00");
        assertTrue(q.startsWith("DELETE FROM \"db\".\"tbl\""));
        assertTrue(q.contains("\"_fivetran_synced\" < TO_TIMESTAMP('2024-01-01 00:00:00')"));
        assertFalse(q.startsWith("UPDATE"));
    }

    @Test
    void truncateQueryForSoftDeleteUsesUpdateStatement() {
        TruncateRequest req = TruncateRequest.newBuilder()
                .setSyncedColumn("_fivetran_synced")
                .setSoft(SoftTruncate.newBuilder().setDeletedColumn("_fivetran_deleted").build())
                .build();
        String q = TeradataJDBCUtil.generateTruncateTableQuery("db", "tbl", req, "2024-01-01 00:00:00");
        assertTrue(q.startsWith("UPDATE \"db\".\"tbl\" SET \"_fivetran_deleted\" = 1"));
    }
}
