package com.teradata.fivetran.destination;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.nio.file.Files;
import java.nio.file.Path;
import java.sql.Connection;
import java.sql.Statement;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

import org.junit.jupiter.api.Test;

import fivetran_sdk.v2.AlterTableRequest;
import fivetran_sdk.v2.AlterTableResponse;
import fivetran_sdk.v2.BatchFileFormat;
import fivetran_sdk.v2.CapabilitiesRequest;
import fivetran_sdk.v2.CapabilitiesResponse;
import fivetran_sdk.v2.Column;
import fivetran_sdk.v2.CreateTableRequest;
import fivetran_sdk.v2.CreateTableResponse;
import fivetran_sdk.v2.DataType;
import fivetran_sdk.v2.DescribeTableRequest;
import fivetran_sdk.v2.DescribeTableResponse;
import fivetran_sdk.v2.FileParams;
import fivetran_sdk.v2.SoftTruncate;
import fivetran_sdk.v2.Table;
import fivetran_sdk.v2.TestRequest;
import fivetran_sdk.v2.TestResponse;
import fivetran_sdk.v2.TruncateRequest;
import fivetran_sdk.v2.TruncateResponse;
import fivetran_sdk.v2.WriteBatchRequest;
import fivetran_sdk.v2.WriteBatchResponse;
import io.grpc.stub.StreamObserver;

/**
 * Drives the gRPC service handlers directly (no server) against the test database.
 * Each test uses its own table name so tests stay independent.
 */
public class ServiceHandlersTest extends IntegrationTestBase {

    private final TeradataDestinationServiceImpl service = new TeradataDestinationServiceImpl();

    private static <T> StreamObserver<T> collector(List<T> out) {
        return new StreamObserver<T>() {
            @Override
            public void onNext(T value) {
                out.add(value);
            }

            @Override
            public void onError(Throwable t) {
                throw new AssertionError("unexpected onError", t);
            }

            @Override
            public void onCompleted() {
            }
        };
    }

    private static Map<String, String> configWith(String key, String value) {
        Map<String, String> m = new HashMap<>(confMap);
        m.put(key, value);
        return m;
    }

    private static Column col(String name, DataType type, boolean pk) {
        return Column.newBuilder().setName(name).setType(type).setPrimaryKey(pk).build();
    }

    private static Table table(String name, Column... columns) {
        return Table.newBuilder().setName(name).addAllColumns(Arrays.asList(columns)).build();
    }

    private void dropIfExists(String table) throws Exception {
        try (Connection conn = TeradataJDBCUtil.createConnection(conf);
             Statement st = conn.createStatement()) {
            try {
                st.execute(String.format("DROP TABLE %s.%s", database, physical(table)));
            } catch (Exception ignored) {
                // table did not exist
            }
        }
    }

    // Name sent in the request; the service prefixes the schema, so the physical table is physical(name).
    private String tableName(String suffix) {
        return "svc_" + suffix;
    }

    private String physical(String name) {
        return schema + "_" + name;
    }

    @Test
    public void capabilitiesReportsCsvBatchFormat() {
        List<CapabilitiesResponse> out = new ArrayList<>();
        service.capabilities(CapabilitiesRequest.newBuilder().build(), collector(out));
        assertEquals(1, out.size());
        assertEquals(BatchFileFormat.CSV, out.get(0).getBatchFileFormat());
    }

    @Test
    public void connectTestSucceedsWithValidConfiguration() {
        List<TestResponse> out = new ArrayList<>();
        service.test(TestRequest.newBuilder().setName("connect").putAllConfiguration(confMap).build(), collector(out));
        assertEquals(1, out.size());
        assertTrue(out.get(0).getSuccess());
    }

    @Test
    public void connectTestFailsWithInvalidHost() {
        List<TestResponse> out = new ArrayList<>();
        Map<String, String> bad = configWith("host", "no-such-host.invalid");
        service.test(TestRequest.newBuilder().setName("connect").putAllConfiguration(bad).build(), collector(out));
        assertEquals(1, out.size());
        assertFalse(out.get(0).getSuccess());
    }

    @Test
    public void unknownTestNameProducesNoResponse() {
        List<TestResponse> out = new ArrayList<>();
        service.test(TestRequest.newBuilder().setName("something-else").build(), collector(out));
        assertTrue(out.isEmpty());
    }

    @Test
    public void createThenDescribeTable() throws Exception {
        String name = tableName("create");
        dropIfExists(name);

        List<CreateTableResponse> created = new ArrayList<>();
        service.createTable(CreateTableRequest.newBuilder()
                .putAllConfiguration(confMap)
                .setSchemaName(schema)
                .setTable(table(name, col("id", DataType.INT, true), col("name", DataType.STRING, false)))
                .build(), collector(created));
        assertEquals(1, created.size());
        assertTrue(created.get(0).getSuccess());

        List<DescribeTableResponse> described = new ArrayList<>();
        service.describeTable(DescribeTableRequest.newBuilder()
                .putAllConfiguration(confMap)
                .setSchemaName(schema)
                .setTableName(name)
                .build(), collector(described));
        assertEquals(1, described.size());
        assertEquals(2, described.get(0).getTable().getColumnsCount());
        assertTrue(described.get(0).getTable().getColumns(0).getPrimaryKey());
        dropIfExists(name);
    }

    @Test
    public void describeMissingTableReportsNotFound() {
        List<DescribeTableResponse> out = new ArrayList<>();
        service.describeTable(DescribeTableRequest.newBuilder()
                .putAllConfiguration(confMap)
                .setSchemaName(schema)
                .setTableName(tableName("does_not_exist_xyz"))
                .build(), collector(out));
        assertEquals(1, out.size());
        assertTrue(out.get(0).getNotFound());
    }

    @Test
    public void describeWithBadConnectionReportsWarning() {
        List<DescribeTableResponse> out = new ArrayList<>();
        service.describeTable(DescribeTableRequest.newBuilder()
                .putAllConfiguration(configWith("host", "no-such-host.invalid"))
                .setSchemaName(schema)
                .setTableName(tableName("anything"))
                .build(), collector(out));
        assertTrue(out.stream().anyMatch(r -> r.hasWarning()));
    }

    // Cutoff is 2025-01-01 00:00:00 UTC. Rows: id 1 well before (2020), id 2 one second before the cutoff,
    // id 3 one second after it, id 4 well after (2030). Whole-second offsets avoid the sub-second cutoff quirk.
    private static final long CUTOFF_SECONDS = 1735689600L;

    @Test
    public void hardTruncateDeletesOnlyRowsBeforeCutoff() throws Exception {
        String name = tableName("truncate_hard");
        dropIfExists(name);
        try (Connection conn = TeradataJDBCUtil.createConnection(conf);
             Statement st = conn.createStatement()) {
            st.execute(String.format("CREATE MULTISET TABLE %s.%s (id INTEGER NOT NULL, "
                    + "\"_fivetran_synced\" TIMESTAMP(6), PRIMARY KEY (id))", database, physical(name)));
            st.execute(String.format("INSERT INTO %s.%s VALUES (1, TIMESTAMP '2020-01-01 00:00:00')", database, physical(name)));
            // Same server-side conversion the service uses for the cutoff, so this row sits exactly on it in any session time zone.
            st.execute(String.format("INSERT INTO %s.%s SELECT 2, TO_TIMESTAMP(CAST('%d' AS BIGINT)) - INTERVAL '1' SECOND", database, physical(name), CUTOFF_SECONDS));
            st.execute(String.format("INSERT INTO %s.%s SELECT 3, TO_TIMESTAMP(CAST('%d' AS BIGINT)) + INTERVAL '1' SECOND", database, physical(name), CUTOFF_SECONDS));
            st.execute(String.format("INSERT INTO %s.%s VALUES (4, TIMESTAMP '2030-01-01 00:00:00')", database, physical(name)));
            // Exactly on the cutoff: must be kept (the delete uses a strict '<').
            st.execute(String.format("INSERT INTO %s.%s SELECT 5, TO_TIMESTAMP(CAST('%d' AS BIGINT))", database, physical(name), CUTOFF_SECONDS));
        }

        List<TruncateResponse> out = new ArrayList<>();
        service.truncate(TruncateRequest.newBuilder()
                .putAllConfiguration(confMap)
                .setSchemaName(schema)
                .setTableName(name)
                .setSyncedColumn("_fivetran_synced")
                .setUtcDeleteBefore(com.google.protobuf.Timestamp.newBuilder().setSeconds(CUTOFF_SECONDS).build())
                .build(), collector(out));
        assertEquals(1, out.size());
        assertTrue(out.get(0).getSuccess());

        // Rows before the cutoff (ids 1, 2) are removed; the at-cutoff row (5) and rows after it (3, 4) remain.
        checkResult(String.format("SELECT COUNT(*) FROM %s.%s", database, physical(name)),
                List.of(List.of("3")));
        checkResult(String.format("SELECT id FROM %s.%s ORDER BY id", database, physical(name)),
                List.of(List.of("3"), List.of("4"), List.of("5")));
        dropIfExists(name);
    }

    @Test
    public void hardTruncateHonoursSubSecondCutoff() throws Exception {
        String name = tableName("truncate_subsecond");
        dropIfExists(name);
        try (Connection conn = TeradataJDBCUtil.createConnection(conf);
             Statement st = conn.createStatement()) {
            st.execute(String.format("CREATE MULTISET TABLE %s.%s (id INTEGER NOT NULL, "
                    + "\"_fivetran_synced\" TIMESTAMP(6), PRIMARY KEY (id))", database, physical(name)));
            // Cutoff is CUTOFF_SECONDS + 0.500 s. id 1 is 0.2 s before it, id 2 is 0.8 s after it.
            st.execute(String.format("INSERT INTO %s.%s SELECT 1, TO_TIMESTAMP(CAST('%d' AS BIGINT)) + INTERVAL '0.200000' SECOND",
                    database, physical(name), CUTOFF_SECONDS));
            st.execute(String.format("INSERT INTO %s.%s SELECT 2, TO_TIMESTAMP(CAST('%d' AS BIGINT)) + INTERVAL '0.800000' SECOND",
                    database, physical(name), CUTOFF_SECONDS));
            // Exactly on the 0.500 s cutoff: must be kept.
            st.execute(String.format("INSERT INTO %s.%s SELECT 3, TO_TIMESTAMP(CAST('%d' AS BIGINT)) + INTERVAL '0.500000' SECOND",
                    database, physical(name), CUTOFF_SECONDS));
        }

        List<TruncateResponse> out = new ArrayList<>();
        service.truncate(TruncateRequest.newBuilder()
                .putAllConfiguration(confMap)
                .setSchemaName(schema)
                .setTableName(name)
                .setSyncedColumn("_fivetran_synced")
                .setUtcDeleteBefore(com.google.protobuf.Timestamp.newBuilder()
                        .setSeconds(CUTOFF_SECONDS).setNanos(500_000_000).build())
                .build(), collector(out));
        assertEquals(1, out.size());
        assertTrue(out.get(0).getSuccess());

        // id 1 (0.2 s before) is removed; ids 2 (0.8 s after) and 3 (exactly on the cutoff) remain.
        checkResult(String.format("SELECT id FROM %s.%s ORDER BY id", database, physical(name)),
                List.of(List.of("2"), List.of("3")));
        dropIfExists(name);
    }

    @Test
    public void softTruncateFlagsOnlyRowsBeforeCutoff() throws Exception {
        String name = tableName("truncate_soft");
        dropIfExists(name);
        try (Connection conn = TeradataJDBCUtil.createConnection(conf);
             Statement st = conn.createStatement()) {
            st.execute(String.format("CREATE MULTISET TABLE %s.%s (id INTEGER NOT NULL, "
                    + "\"_fivetran_synced\" TIMESTAMP(6), \"_fivetran_deleted\" INTEGER, PRIMARY KEY (id))",
                    database, physical(name)));
            st.execute(String.format("INSERT INTO %s.%s VALUES (1, TIMESTAMP '2020-01-01 00:00:00', 0)", database, physical(name)));
            st.execute(String.format("INSERT INTO %s.%s SELECT 2, TO_TIMESTAMP(CAST('%d' AS BIGINT)) - INTERVAL '1' SECOND, 0", database, physical(name), CUTOFF_SECONDS));
            st.execute(String.format("INSERT INTO %s.%s SELECT 3, TO_TIMESTAMP(CAST('%d' AS BIGINT)) + INTERVAL '1' SECOND, 0", database, physical(name), CUTOFF_SECONDS));
            st.execute(String.format("INSERT INTO %s.%s VALUES (4, TIMESTAMP '2030-01-01 00:00:00', 0)", database, physical(name)));
            // Exactly on the cutoff: must not be flagged.
            st.execute(String.format("INSERT INTO %s.%s SELECT 5, TO_TIMESTAMP(CAST('%d' AS BIGINT)), 0", database, physical(name), CUTOFF_SECONDS));
        }

        List<TruncateResponse> out = new ArrayList<>();
        service.truncate(TruncateRequest.newBuilder()
                .putAllConfiguration(confMap)
                .setSchemaName(schema)
                .setTableName(name)
                .setSyncedColumn("_fivetran_synced")
                .setUtcDeleteBefore(com.google.protobuf.Timestamp.newBuilder().setSeconds(CUTOFF_SECONDS).build())
                .setSoft(SoftTruncate.newBuilder().setDeletedColumn("_fivetran_deleted").build())
                .build(), collector(out));
        assertEquals(1, out.size());
        assertTrue(out.get(0).getSuccess());

        // Rows before the cutoff (1, 2) are flagged; rows at or after it (3, 4, 5) keep _fivetran_deleted = 0.
        checkResult(String.format("SELECT id, \"_fivetran_deleted\" FROM %s.%s ORDER BY id", database, physical(name)),
                List.of(List.of("1", "1"), List.of("2", "1"), List.of("3", "0"), List.of("4", "0"), List.of("5", "0")));
        dropIfExists(name);
    }

    // Cutoff = CUTOFF_SECONDS + 500000001 ns. It is not microsecond-aligned, so it rounds up to .500001 s.
    // id 1 at .500000 s is before the requested cutoff and must be removed; id 2 at .600000 s must remain.
    @Test
    public void hardTruncateRoundsUnalignedCutoffUp() throws Exception {
        String name = tableName("truncate_round_hard");
        dropIfExists(name);
        try (Connection conn = TeradataJDBCUtil.createConnection(conf);
             Statement st = conn.createStatement()) {
            st.execute(String.format("CREATE MULTISET TABLE %s.%s (id INTEGER NOT NULL, "
                    + "\"_fivetran_synced\" TIMESTAMP(6), PRIMARY KEY (id))", database, physical(name)));
            st.execute(String.format("INSERT INTO %s.%s SELECT 1, TO_TIMESTAMP(CAST('%d' AS BIGINT)) + INTERVAL '0.500000' SECOND",
                    database, physical(name), CUTOFF_SECONDS));
            st.execute(String.format("INSERT INTO %s.%s SELECT 2, TO_TIMESTAMP(CAST('%d' AS BIGINT)) + INTERVAL '0.600000' SECOND",
                    database, physical(name), CUTOFF_SECONDS));
        }

        List<TruncateResponse> out = new ArrayList<>();
        service.truncate(TruncateRequest.newBuilder()
                .putAllConfiguration(confMap)
                .setSchemaName(schema)
                .setTableName(name)
                .setSyncedColumn("_fivetran_synced")
                .setUtcDeleteBefore(com.google.protobuf.Timestamp.newBuilder()
                        .setSeconds(CUTOFF_SECONDS).setNanos(500_000_001).build())
                .build(), collector(out));
        assertEquals(1, out.size());
        assertTrue(out.get(0).getSuccess());

        checkResult(String.format("SELECT id FROM %s.%s ORDER BY id", database, physical(name)),
                List.of(List.of("2")));
        dropIfExists(name);
    }

    @Test
    public void softTruncateRoundsUnalignedCutoffUp() throws Exception {
        String name = tableName("truncate_round_soft");
        dropIfExists(name);
        try (Connection conn = TeradataJDBCUtil.createConnection(conf);
             Statement st = conn.createStatement()) {
            st.execute(String.format("CREATE MULTISET TABLE %s.%s (id INTEGER NOT NULL, "
                    + "\"_fivetran_synced\" TIMESTAMP(6), \"_fivetran_deleted\" INTEGER, PRIMARY KEY (id))",
                    database, physical(name)));
            st.execute(String.format("INSERT INTO %s.%s SELECT 1, TO_TIMESTAMP(CAST('%d' AS BIGINT)) + INTERVAL '0.500000' SECOND, 0",
                    database, physical(name), CUTOFF_SECONDS));
            st.execute(String.format("INSERT INTO %s.%s SELECT 2, TO_TIMESTAMP(CAST('%d' AS BIGINT)) + INTERVAL '0.600000' SECOND, 0",
                    database, physical(name), CUTOFF_SECONDS));
        }

        List<TruncateResponse> out = new ArrayList<>();
        service.truncate(TruncateRequest.newBuilder()
                .putAllConfiguration(confMap)
                .setSchemaName(schema)
                .setTableName(name)
                .setSyncedColumn("_fivetran_synced")
                .setUtcDeleteBefore(com.google.protobuf.Timestamp.newBuilder()
                        .setSeconds(CUTOFF_SECONDS).setNanos(500_000_001).build())
                .setSoft(SoftTruncate.newBuilder().setDeletedColumn("_fivetran_deleted").build())
                .build(), collector(out));
        assertEquals(1, out.size());
        assertTrue(out.get(0).getSuccess());

        checkResult(String.format("SELECT id, \"_fivetran_deleted\" FROM %s.%s ORDER BY id", database, physical(name)),
                List.of(List.of("1", "1"), List.of("2", "0")));
        dropIfExists(name);
    }

    // Cutoff = CUTOFF_SECONDS + 999999999 ns rounds up to CUTOFF_SECONDS + 1 s (second carry).
    // id 1 at .999999 s is before that cutoff and must be removed; id 2 exactly at +1 s must remain.
    @Test
    public void hardTruncateCarriesNearWholeSecondCutoff() throws Exception {
        String name = tableName("truncate_carry_hard");
        dropIfExists(name);
        try (Connection conn = TeradataJDBCUtil.createConnection(conf);
             Statement st = conn.createStatement()) {
            st.execute(String.format("CREATE MULTISET TABLE %s.%s (id INTEGER NOT NULL, "
                    + "\"_fivetran_synced\" TIMESTAMP(6), PRIMARY KEY (id))", database, physical(name)));
            st.execute(String.format("INSERT INTO %s.%s SELECT 1, TO_TIMESTAMP(CAST('%d' AS BIGINT)) + INTERVAL '0.999999' SECOND",
                    database, physical(name), CUTOFF_SECONDS));
            st.execute(String.format("INSERT INTO %s.%s SELECT 2, TO_TIMESTAMP(CAST('%d' AS BIGINT)) + INTERVAL '1' SECOND",
                    database, physical(name), CUTOFF_SECONDS));
        }

        List<TruncateResponse> out = new ArrayList<>();
        service.truncate(TruncateRequest.newBuilder()
                .putAllConfiguration(confMap)
                .setSchemaName(schema)
                .setTableName(name)
                .setSyncedColumn("_fivetran_synced")
                .setUtcDeleteBefore(com.google.protobuf.Timestamp.newBuilder()
                        .setSeconds(CUTOFF_SECONDS).setNanos(999_999_999).build())
                .build(), collector(out));
        assertEquals(1, out.size());
        assertTrue(out.get(0).getSuccess());

        checkResult(String.format("SELECT id FROM %s.%s ORDER BY id", database, physical(name)),
                List.of(List.of("2")));
        dropIfExists(name);
    }

    @Test
    public void softTruncateCarriesNearWholeSecondCutoff() throws Exception {
        String name = tableName("truncate_carry_soft");
        dropIfExists(name);
        try (Connection conn = TeradataJDBCUtil.createConnection(conf);
             Statement st = conn.createStatement()) {
            st.execute(String.format("CREATE MULTISET TABLE %s.%s (id INTEGER NOT NULL, "
                    + "\"_fivetran_synced\" TIMESTAMP(6), \"_fivetran_deleted\" INTEGER, PRIMARY KEY (id))",
                    database, physical(name)));
            st.execute(String.format("INSERT INTO %s.%s SELECT 1, TO_TIMESTAMP(CAST('%d' AS BIGINT)) + INTERVAL '0.999999' SECOND, 0",
                    database, physical(name), CUTOFF_SECONDS));
            st.execute(String.format("INSERT INTO %s.%s SELECT 2, TO_TIMESTAMP(CAST('%d' AS BIGINT)) + INTERVAL '1' SECOND, 0",
                    database, physical(name), CUTOFF_SECONDS));
        }

        List<TruncateResponse> out = new ArrayList<>();
        service.truncate(TruncateRequest.newBuilder()
                .putAllConfiguration(confMap)
                .setSchemaName(schema)
                .setTableName(name)
                .setSyncedColumn("_fivetran_synced")
                .setUtcDeleteBefore(com.google.protobuf.Timestamp.newBuilder()
                        .setSeconds(CUTOFF_SECONDS).setNanos(999_999_999).build())
                .setSoft(SoftTruncate.newBuilder().setDeletedColumn("_fivetran_deleted").build())
                .build(), collector(out));
        assertEquals(1, out.size());
        assertTrue(out.get(0).getSuccess());

        checkResult(String.format("SELECT id, \"_fivetran_deleted\" FROM %s.%s ORDER BY id", database, physical(name)),
                List.of(List.of("1", "1"), List.of("2", "0")));
        dropIfExists(name);
    }

    @Test
    public void alterTableAddsColumn() throws Exception {
        String name = tableName("alter");
        dropIfExists(name);
        List<CreateTableResponse> created = new ArrayList<>();
        service.createTable(CreateTableRequest.newBuilder()
                .putAllConfiguration(confMap)
                .setSchemaName(schema)
                .setTable(table(name, col("id", DataType.INT, true)))
                .build(), collector(created));
        assertTrue(created.get(0).getSuccess());

        List<AlterTableResponse> out = new ArrayList<>();
        service.alterTable(AlterTableRequest.newBuilder()
                .putAllConfiguration(confMap)
                .setSchemaName(schema)
                .setTable(table(name, col("id", DataType.INT, true), col("extra", DataType.STRING, false)))
                .build(), collector(out));
        assertFalse(out.stream().anyMatch(r -> r.hasWarning() && r.getWarning().getMessage().contains("Error")));

        List<DescribeTableResponse> described = new ArrayList<>();
        service.describeTable(DescribeTableRequest.newBuilder()
                .putAllConfiguration(confMap)
                .setSchemaName(schema)
                .setTableName(name)
                .build(), collector(described));
        assertEquals(2, described.get(0).getTable().getColumnsCount());
        dropIfExists(name);
    }

    // A successful write ends with setSuccess(true) and never sends a failure task.
    private static void assertWriteBatchSucceeded(List<WriteBatchResponse> out) {
        assertFalse(out.isEmpty(), "writeBatch sent no response");
        assertTrue(out.stream().noneMatch(WriteBatchResponse::hasTask), "writeBatch sent a failure task: " + out);
        assertTrue(out.get(out.size() - 1).getSuccess(), "last writeBatch response was not success: " + out);
    }

    @Test
    public void writeBatchLoadsCsvThroughLoadDataWriter() throws Exception {
        String name = tableName("write_batch");
        dropIfExists(name);
        List<CreateTableResponse> created = new ArrayList<>();
        service.createTable(CreateTableRequest.newBuilder()
                .putAllConfiguration(confMap)
                .setSchemaName(schema)
                .setTable(table(name, col("id", DataType.INT, true), col("name", DataType.STRING, false)))
                .build(), collector(created));
        assertTrue(created.get(0).getSuccess());

        Path csv = Files.createTempFile("svc_write_batch", ".csv");
        Files.write(csv, Arrays.asList("id,name", "1,alpha", "2,beta"));
        List<WriteBatchResponse> out = new ArrayList<>();
        try {
            service.writeBatch(WriteBatchRequest.newBuilder()
                    .putAllConfiguration(confMap)
                    .setSchemaName(schema)
                    .setTable(table(name, col("id", DataType.INT, true), col("name", DataType.STRING, false)))
                    .addReplaceFiles(csv.toAbsolutePath().toString())
                    .setFileParams(FileParams.newBuilder().setNullString("NULL").build())
                    .build(), collector(out));
        } finally {
            Files.deleteIfExists(csv);
        }

        assertWriteBatchSucceeded(out);
        checkResult(String.format("SELECT id, name FROM %s.%s ORDER BY id", database, physical(name)),
                List.of(List.of("1", "alpha"), List.of("2", "beta")));
        dropIfExists(name);
    }

    @Test
    public void writeBatchUsesFastLoadWhenConfigured() throws Exception {
        String name = tableName("write_batch_fl");
        dropIfExists(name);
        Map<String, String> fastLoadConf = configWith("use.fastload", "true");
        List<CreateTableResponse> created = new ArrayList<>();
        service.createTable(CreateTableRequest.newBuilder()
                .putAllConfiguration(fastLoadConf)
                .setSchemaName(schema)
                .setTable(table(name, col("id", DataType.INT, true), col("name", DataType.STRING, false)))
                .build(), collector(created));
        assertTrue(created.get(0).getSuccess());

        Path csv = Files.createTempFile("svc_write_batch_fl", ".csv");
        Files.write(csv, Arrays.asList("id,name", "5,epsilon"));
        List<WriteBatchResponse> out = new ArrayList<>();
        try {
            service.writeBatch(WriteBatchRequest.newBuilder()
                    .putAllConfiguration(fastLoadConf)
                    .setSchemaName(schema)
                    .setTable(table(name, col("id", DataType.INT, true), col("name", DataType.STRING, false)))
                    .addReplaceFiles(csv.toAbsolutePath().toString())
                    .setFileParams(FileParams.newBuilder().setNullString("NULL").build())
                    .build(), collector(out));
        } finally {
            Files.deleteIfExists(csv);
        }

        assertWriteBatchSucceeded(out);
        checkResult(String.format("SELECT id, name FROM %s.%s", database, physical(name)),
                List.of(List.of("5", "epsilon")));
        dropIfExists(name);
    }
}
