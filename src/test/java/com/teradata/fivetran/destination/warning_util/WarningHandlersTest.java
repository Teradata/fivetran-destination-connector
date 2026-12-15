package com.teradata.fivetran.destination.warning_util;

import fivetran_sdk.v2.AlterTableResponse;
import fivetran_sdk.v2.DescribeTableResponse;
import fivetran_sdk.v2.MigrateResponse;
import fivetran_sdk.v2.WriteBatchResponse;
import io.grpc.stub.StreamObserver;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.List;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

class WarningHandlersTest {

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

    @Test
    void warningHandlerLogsWithoutThrowing() {
        WarningHandler handler = new WarningHandler();
        handler.handle("plain message");
        handler.handle("message with cause", new RuntimeException("boom"));
    }

    @Test
    void writeBatchHandlerEmitsWarningForPlainMessage() {
        List<WriteBatchResponse> out = new ArrayList<>();
        WriteBatchWarningHandler handler = new WriteBatchWarningHandler(collector(out));

        handler.handle("disk almost full");

        assertEquals(1, out.size());
        assertEquals("disk almost full", out.get(0).getWarning().getMessage());
    }

    @Test
    void writeBatchHandlerIncludesCauseMessage() {
        List<WriteBatchResponse> out = new ArrayList<>();
        WriteBatchWarningHandler handler = new WriteBatchWarningHandler(collector(out));

        handler.handle("load failed", new IllegalStateException("bad row"));

        assertEquals(1, out.size());
        assertEquals("load failed: bad row", out.get(0).getWarning().getMessage());
    }

    @Test
    void writeBatchCreateWarningBuildsResponse() {
        WriteBatchWarningHandler handler = new WriteBatchWarningHandler(collector(new ArrayList<>()));
        WriteBatchResponse response = handler.createWarning("hello");
        assertTrue(response.hasWarning());
        assertEquals("hello", response.getWarning().getMessage());
    }

    @Test
    void alterTableHandlerEmitsWarnings() {
        List<AlterTableResponse> out = new ArrayList<>();
        AlterTableWarningHandler handler = new AlterTableWarningHandler(collector(out));

        handler.handle("column type changed");
        handler.handle("alter skipped", new RuntimeException("locked"));

        assertEquals(2, out.size());
        assertEquals("column type changed", out.get(0).getWarning().getMessage());
        assertEquals("alter skipped: locked", out.get(1).getWarning().getMessage());
    }

    @Test
    void describeTableHandlerEmitsWarnings() {
        List<DescribeTableResponse> out = new ArrayList<>();
        DescribeTableWarningHandler handler = new DescribeTableWarningHandler(collector(out));

        handler.handle("table not found");
        handler.handle("describe failed", new RuntimeException("timeout"));

        assertEquals(2, out.size());
        assertEquals("table not found", out.get(0).getWarning().getMessage());
        assertEquals("describe failed: timeout", out.get(1).getWarning().getMessage());
    }

    @Test
    void migrateHandlerEmitsWarnings() {
        List<MigrateResponse> out = new ArrayList<>();
        MigrateWarningHandler handler = new MigrateWarningHandler(collector(out));

        handler.handle("migration note");
        handler.handle("migration failed", new RuntimeException("denied"));

        assertEquals(2, out.size());
        assertEquals("migration note", out.get(0).getWarning().getMessage());
        assertEquals("migration failed: denied", out.get(1).getWarning().getMessage());
        assertNotNull(out.get(1));
    }
}
