package com.teradata.fivetran.destination;

import static org.junit.jupiter.api.Assertions.assertEquals;

import java.nio.file.Files;
import java.nio.file.Path;
import java.sql.Connection;
import java.sql.Statement;
import java.util.Arrays;
import java.util.List;
import java.util.Map;

import org.junit.jupiter.api.Test;

import com.google.protobuf.ByteString;
import com.teradata.fivetran.destination.writers.FastLoadDataWriter;

import fivetran_sdk.v2.FileParams;
import fivetran_sdk.v2.Table;

/**
 * Exercises the FastLoad write path end to end against the test database:
 * CSV header parsing, temp-table creation, FastLoad sessions, and the
 * delete/insert merge into the target table.
 */
public class FastLoadDataWriterTest extends IntegrationTestBase {

    private void createTarget(Connection conn, String table) throws Exception {
        try (Statement st = conn.createStatement()) {
            try {
                st.execute(String.format("DROP TABLE %s.%s", database, table));
            } catch (Exception ignored) {
                // table did not exist
            }
            st.execute(String.format(
                    "CREATE MULTISET TABLE %s.%s (id INTEGER NOT NULL, name VARCHAR(100), PRIMARY KEY (id))",
                    database, table));
        }
    }

    @Test
    public void fastLoadInsertsRowsFromCsv() throws Exception {
        String tableName = schema + "_fastload_basic";
        try (Connection conn = TeradataJDBCUtil.createConnection(conf)) {
            createTarget(conn, tableName);
            Table table = TeradataJDBCUtil.getTable(conf, database, tableName, tableName, testWarningHandle);

            Path csv = Files.createTempFile("fastload_basic", ".csv");
            Files.write(csv, Arrays.asList("id,name", "1,alpha", "2,beta", "3,gamma"));
            try {
                FileParams params = FileParams.newBuilder().setNullString("NULL").build();
                Map<String, ByteString> secretKeys = Map.of();

                FastLoadDataWriter fw = new FastLoadDataWriter(conf, conn, database, tableName,
                        table.getColumnsList(), params, secretKeys, 100);
                fw.writeData(List.of(csv.toAbsolutePath().toString()));
                fw.deleteInsert();
                fw.dropTempTable();
                fw.dropErrorTables();
            } finally {
                Files.deleteIfExists(csv);
            }

            checkResult(String.format("SELECT id, name FROM %s.%s ORDER BY id", database, tableName),
                    List.of(List.of("1", "alpha"), List.of("2", "beta"), List.of("3", "gamma")));
        }
    }

    @Test
    public void fastLoadReplacesExistingRowsByPrimaryKey() throws Exception {
        String tableName = schema + "_fastload_replace";
        try (Connection conn = TeradataJDBCUtil.createConnection(conf)) {
            createTarget(conn, tableName);
            try (Statement st = conn.createStatement()) {
                st.execute(String.format("INSERT INTO %s.%s VALUES (1, 'old')", database, tableName));
            }
            Table table = TeradataJDBCUtil.getTable(conf, database, tableName, tableName, testWarningHandle);

            Path csv = Files.createTempFile("fastload_replace", ".csv");
            Files.write(csv, Arrays.asList("id,name", "1,new"));
            try {
                FileParams params = FileParams.newBuilder().setNullString("NULL").build();
                FastLoadDataWriter fw = new FastLoadDataWriter(conf, conn, database, tableName,
                        table.getColumnsList(), params, Map.of(), 100);
                fw.writeData(List.of(csv.toAbsolutePath().toString()));
                fw.deleteInsert();
                fw.dropTempTable();
                fw.dropErrorTables();
            } finally {
                Files.deleteIfExists(csv);
            }

            checkResult(String.format("SELECT id, name FROM %s.%s", database, tableName),
                    List.of(List.of("1", "new")));
        }
    }
}
