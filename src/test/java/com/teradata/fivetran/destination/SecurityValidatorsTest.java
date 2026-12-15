package com.teradata.fivetran.destination;

import com.teradata.fivetran.destination.writers.Writer;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;

import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

// Unit tests for the security validators added in ticket IDE-26066 —
// no Teradata instance required.
public class SecurityValidatorsTest {

    // -- Host validator --------------------------------------------------

    @Test
    void hostValidator_acceptsValidHosts() {
        assertDoesNotThrow(() -> TeradataJDBCUtil.validateHost("10.25.56.44"));
        assertDoesNotThrow(() -> TeradataJDBCUtil.validateHost("10.25.56.44:1025"));
        assertDoesNotThrow(() -> TeradataJDBCUtil.validateHost("teradata.example.com"));
        assertDoesNotThrow(() -> TeradataJDBCUtil.validateHost("td-prod.example.com:1025"));
        assertDoesNotThrow(() -> TeradataJDBCUtil.validateHost("localhost"));
        assertDoesNotThrow(() -> TeradataJDBCUtil.validateHost("[::1]:1025"));
    }

    @Test
    void hostValidator_rejectsNullOrEmpty() {
        assertThrows(IllegalArgumentException.class, () -> TeradataJDBCUtil.validateHost(null));
        assertThrows(IllegalArgumentException.class, () -> TeradataJDBCUtil.validateHost(""));
    }

    @Test
    void hostValidator_rejectsControlAndSeparatorChars() {
        assertThrows(IllegalArgumentException.class, () -> TeradataJDBCUtil.validateHost("host\nevil"));
        assertThrows(IllegalArgumentException.class, () -> TeradataJDBCUtil.validateHost("host\revil"));
        assertThrows(IllegalArgumentException.class, () -> TeradataJDBCUtil.validateHost("host;DROP TABLE"));
        assertThrows(IllegalArgumentException.class, () -> TeradataJDBCUtil.validateHost("host with spaces"));
        assertThrows(IllegalArgumentException.class, () -> TeradataJDBCUtil.validateHost("file:///etc/passwd"));
        assertThrows(IllegalArgumentException.class, () -> TeradataJDBCUtil.validateHost("host/../../other"));
    }

    // -- driver.parameters token validator -------------------------------

    @Test
    void driverParameterToken_acceptsPlainValues() {
        assertDoesNotThrow(() -> TeradataJDBCUtil.validateDriverParameterToken("CHARSET"));
        assertDoesNotThrow(() -> TeradataJDBCUtil.validateDriverParameterToken("UTF8"));
    }

    @Test
    void driverParameterToken_rejectsNewlineCarriageReturnSemicolon() {
        assertThrows(IllegalArgumentException.class,
                () -> TeradataJDBCUtil.validateDriverParameterToken("key\nextra"));
        assertThrows(IllegalArgumentException.class,
                () -> TeradataJDBCUtil.validateDriverParameterToken("key\rextra"));
        assertThrows(IllegalArgumentException.class,
                () -> TeradataJDBCUtil.validateDriverParameterToken("key;other"));
    }

    @Test
    void driverParameterKey_allowsKnownAndRejectsDangerousKeys() {
        assertDoesNotThrow(() -> TeradataJDBCUtil.validateDriverParameterKey("CHARSET"));
        assertDoesNotThrow(() -> TeradataJDBCUtil.validateDriverParameterKey("charset"));
        for (String k : new String[]{"ELICIT_FILE_PATH", "elicit_file_path", "CODE_APPEND_FILE", "LOGMECH", "USER",
                "PASSWORD", "TMODE", "SSLMODE", "SSLCA", "SSLTRUSTSTORE", "JWS_PRIVATE_KEY", "DEBUG", "LOGDATA", "XXE_PROCESSING"}) {
            assertThrows(IllegalArgumentException.class,
                    () -> TeradataJDBCUtil.validateDriverParameterKey(k));
        }
    }

    @Test
    void elicitDirectory_isEmptyAndReusedAcrossCalls() throws IOException {
        String first = TeradataJDBCUtil.getEmptyElicitDirectory();
        assertEquals(first, TeradataJDBCUtil.getEmptyElicitDirectory());
        try (java.util.stream.Stream<Path> files = Files.list(Path.of(first))) {
            assertEquals(0, files.count());
        }
    }

    // -- Batch file path validator ---------------------------------------

    @Test
    void batchFilePath_acceptsReadableFile(@TempDir Path tmp) throws IOException {
        Path f = Files.createFile(tmp.resolve("batch.csv"));
        Files.writeString(f, "header\nrow1\n");
        assertDoesNotThrow(() -> Writer.validateBatchFilePath(f.toString()));
    }

    @Test
    void batchFilePath_rejectsNullOrNullByte() {
        assertThrows(IllegalArgumentException.class, () -> Writer.validateBatchFilePath(null));
        assertThrows(IllegalArgumentException.class,
                () -> Writer.validateBatchFilePath("/tmp/batch\0/etc/passwd"));
    }

    @Test
    void batchFilePath_rejectsNonExistentOrDirectory(@TempDir Path tmp) {
        Path missing = tmp.resolve("does-not-exist.csv");
        assertThrows(IllegalArgumentException.class,
                () -> Writer.validateBatchFilePath(missing.toString()));
        assertThrows(IllegalArgumentException.class,
                () -> Writer.validateBatchFilePath(tmp.toString()));
    }

    // -- escapeIdentifier ------------------------------------------------

    @Test
    void escapeIdentifier_wrapsInDoubleQuotes() {
        assertEquals("\"col\"", TeradataJDBCUtil.escapeIdentifier("col"));
    }

    @Test
    void escapeIdentifier_doublesEmbeddedDoubleQuote() {
        // Identifier a"b must not be able to break out of the wrapping quotes.
        assertEquals("\"a\"\"b\"", TeradataJDBCUtil.escapeIdentifier("a\"b"));
        // Full injection attempt: a"; DROP TABLE x; --
        assertEquals("\"a\"\"; DROP TABLE x; --\"",
                TeradataJDBCUtil.escapeIdentifier("a\"; DROP TABLE x; --"));
    }

    @Test
    void escapeIdentifier_doublesEmbeddedBacktick() {
        // Legacy backtick escaping kept for backward compatibility.
        assertEquals("\"a``b\"", TeradataJDBCUtil.escapeIdentifier("a`b"));
    }

    // -- buildConnectionProperties ---------------------------------------

    private static TeradataConfiguration conf(String driverParameters) {
        java.util.Map<String, String> m = new java.util.HashMap<>();
        m.put("host", "dbhost");
        m.put("logmech", "TD2");
        m.put("td2user", "alice");
        m.put("td2password", "secret");
        m.put("tmode", "ANSI");
        if (driverParameters != null) {
            m.put("driver.parameters", driverParameters);
        }
        return new TeradataConfiguration(m);
    }

    @Test
    void connectionProperties_rejectBlockedKeysCaseInsensitively() {
        for (String blocked : new String[] {
                "ELICIT_FILE_PATH=/etc", "elicit_file_path=/etc", "ElIcIt_FiLe_PaTh=/etc",
                "CODE_APPEND_FILE=/tmp/x", "code_append_file=/tmp/x",
                "LOGMECH=LDAP", "logmech=LDAP", "USER=bob", "user=bob",
                "PASSWORD=x", "Password=x", "TMODE=TERA", "SSLMODE=DISABLE"}) {
            assertThrows(IllegalArgumentException.class,
                    () -> TeradataJDBCUtil.buildConnectionProperties(conf("CHARSET=UTF8," + blocked)),
                    blocked);
        }
    }

    @Test
    void connectionProperties_forwardAllowlistedAndKeepConnectorOwnedValues() throws Exception {
        java.util.Properties p = TeradataJDBCUtil.buildConnectionProperties(
                conf("charset=UTF8, DBS_PORT=1026"));

        assertEquals("UTF8", p.getProperty("CHARSET"));
        assertEquals("1026", p.getProperty("DBS_PORT"));
        assertEquals("TD2", p.getProperty("LOGMECH"));
        assertEquals("alice", p.getProperty("USER"));
        assertEquals("secret", p.getProperty("PASSWORD"));
        assertEquals("ANSI", p.getProperty("TMODE"));
        assertEquals("ON", p.getProperty("FLATTEN"));
        assertEquals(TeradataJDBCUtil.getEmptyElicitDirectory(), p.getProperty("ELICIT_FILE_PATH"));
        // Nothing beyond allow-listed keys and connector-owned settings is forwarded.
        java.util.Set<String> expected = new java.util.HashSet<>(java.util.Arrays.asList(
                "CHARSET", "DBS_PORT", "LOGMECH", "USER", "PASSWORD", "TMODE", "FLATTEN",
                "SSLMODE", "ELICIT_FILE_PATH"));
        assertEquals(expected, p.stringPropertyNames());
    }

    @Test
    void fastLoadConnectionProperties_setElicitPathAndCredentialsOnly() {
        java.util.Properties p = TeradataJDBCUtil.fastLoadConnectionProperties("alice", "secret");
        assertEquals("alice", p.getProperty("USER"));
        assertEquals("secret", p.getProperty("PASSWORD"));
        assertEquals(TeradataJDBCUtil.getEmptyElicitDirectory(), p.getProperty("ELICIT_FILE_PATH"));
        assertEquals(3, p.size());

        // Null credentials are omitted, as DriverManager.getConnection(url, user, password) does.
        java.util.Properties noCreds = TeradataJDBCUtil.fastLoadConnectionProperties(null, null);
        assertEquals(java.util.Collections.singleton("ELICIT_FILE_PATH"), noCreds.stringPropertyNames());
    }

    @Test
    void connectionProperties_elicitPathIsAlwaysEmptyDirectory() throws Exception {
        java.util.Properties p = TeradataJDBCUtil.buildConnectionProperties(conf(null));
        Path dir = Path.of(p.getProperty("ELICIT_FILE_PATH"));
        assertTrue(Files.isDirectory(dir));
        try (java.util.stream.Stream<Path> s = Files.list(dir)) {
            assertEquals(0, s.count());
        }
    }
}
