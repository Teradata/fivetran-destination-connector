package com.teradata.fivetran.destination;

import com.teradata.jdbc.jdbc_4.ifsupport.ClientObject;
import com.teradata.jdbc.jdbc_4.logging.Log;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.sql.SQLException;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

// Exercises the pinned Teradata JDBC driver's own file-resolution code (the code that serves a
// server-sent "elicit file" request) to verify that pointing ELICIT_FILE_PATH at an empty directory
// really prevents reading local files. No Teradata instance required.
class ElicitFileBoundaryTest {

    @TempDir
    Path tmp;

    private void assertRefused(String requestedName, Path elicitDir) {
        // The driver reports refusal as SQLException (TJ494) or IOException; any other type, such as
        // a NullPointerException from our setup, must fail the test.
        Throwable t = assertThrows(Throwable.class,
                () -> new ClientObject(requestedName, elicitDir.toString(), new Log("test")).close(),
                "driver must not open " + requestedName);
        if (!(t instanceof SQLException) && !(t instanceof IOException)) {
            throw new AssertionError("unexpected failure type for " + requestedName, t);
        }
    }

    @Test
    void emptyElicitDirectory_refusesAbsolutePathAndTraversal() throws IOException {
        Path elicitDir = Files.createDirectory(tmp.resolve("empty"));
        Path secret = tmp.resolve("secret.txt");
        Files.write(secret, "top secret".getBytes(StandardCharsets.UTF_8));

        assertRefused(secret.toString(), elicitDir);
        assertRefused("../secret.txt", elicitDir);
        assertRefused("..\\secret.txt", elicitDir);
        assertRefused("missing.txt", elicitDir);
    }

    @Test
    void elicitDirectory_servesOnlyFilesInsideIt() throws Exception {
        Path elicitDir = Files.createDirectory(tmp.resolve("allowed"));
        Files.write(elicitDir.resolve("ok.txt"), "hello".getBytes(StandardCharsets.UTF_8));

        ClientObject inside = new ClientObject("ok.txt", elicitDir.toString(), new Log("test"));
        try {
            assertEquals(5, inside.getLength());
        } finally {
            inside.close();
        }
    }
}
