package com.teradata.fivetran.destination;

import com.teradata.fivetran.destination.warning_util.WarningHandler;
import com.teradata.fivetran.destination.writers.util.ColumnMetadata;
import com.teradata.fivetran.destination.writers.util.JSONStruct;
import fivetran_sdk.v2.*;

import java.io.IOException;
import java.math.BigDecimal;
import java.sql.*;
import java.sql.Date;
import java.util.*;
import java.util.regex.Pattern;
import java.util.stream.Collectors;
import java.util.function.Function;

public class TeradataJDBCUtil {

    // Accepts IPv4 / IPv6 / FQDN / hostname, with optional :port. Legitimate
    // Teradata hostnames always match this; anything containing newlines,
    // semicolons, schemes or whitespace is rejected before reaching JDBC.
    private static final Pattern HOST_PATTERN =
            Pattern.compile("^[A-Za-z0-9._\\-\\[\\]:]+$");

    // Per the Fivetran partner SDK history-mode batch file contract,
    // "_fivetran_earliest" is a transient marker that may appear in history-mode
    // batch-file headers and request column lists. History writers skip its value
    // positionally, and it must never be materialized as a physical destination
    // column.
    public static final String FIVETRAN_EARLIEST_COLUMN = "_fivetran_earliest";

    /**
     * Returns {@code columns} with the transient {@link #FIVETRAN_EARLIEST_COLUMN}
     * marker removed, if present. This is the single place that encodes the rule
     * that the column must never be materialized/targeted as a physical
     * destination column; every DDL- or DML-column-list call site (createTable,
     * alterTable, the PK-change recreate path, writeHistoryBatch, etc.) should
     * route through this helper rather than re-implementing the filter.
     */
    static List<Column> withoutEarliestColumn(List<Column> columns) {
        return columns.stream()
                .filter(column -> !FIVETRAN_EARLIEST_COLUMN.equals(column.getName()))
                .collect(Collectors.toList());
    }

    static void validateHost(String host) {
        if (host == null || host.isEmpty() || !HOST_PATTERN.matcher(host).matches()) {
            throw new IllegalArgumentException("Invalid Teradata host: " + host);
        }
    }

    // Allow-list sanitizer — returns the host only after confirming it matches
    // HOST_PATTERN. Structured as a value-rewriting pass-through so taint
    // analyzers recognize it as a sanitizer.
    static String sanitizeHost(String host) {
        validateHost(host);
        return host;
    }

    static void validateDriverParameterToken(String token) {
        if (token.indexOf('\n') >= 0 || token.indexOf('\r') >= 0 || token.indexOf(';') >= 0) {
            throw new IllegalArgumentException("Invalid character in driverParameters token: " + token);
        }
    }

    // Allow-list of the Teradata JDBC connection parameters users may set in "Driver Parameters".
    // Excluded: parameters owned by the connection form (LOGMECH, USER, PASSWORD, TMODE, SSLMODE, SSLCRC,
    // SSLBASE64, DATABASE), file-reading/writing ones (ELICIT_FILE_PATH, CODE_APPEND_FILE, SSL trust/CA/CRL
    // stores, JWS keys, DEBUG/LOG), XML external-entity processing (XXE_PROCESSING), and credential, proxy
    // and browser/OIDC/OAuth logon options.
    private static final Set<String> ALLOWED_DRIVER_PARAMETERS = Collections.unmodifiableSet(
            new HashSet<>(Arrays.asList(
                    "ACCOUNT", "CHARSET", "CLIENT_CHARSET", "CONNECT_FAILURE_TTL", "CONNECT_FUNCTION",
                    "COP", "COPLAST", "DBS_PORT", "DEFAULT_MAX_MESSAGE_BODY", "ENCRYPTDATA",
                    "ERROR_QUERY_COUNT", "ERROR_QUERY_INTERVAL", "FINALIZE_AUTO_CLOSE", "GOVERN",
                    "LITERAL_UNDERSCORE", "LOB_SUPPORT", "LOB_TEMP_TABLE", "MAX_MESSAGE_BODY",
                    "MAYBENULL", "PARTITION", "PREP_SUPPORT", "RECONNECT_COUNT", "RECONNECT_INTERVAL",
                    "REDRIVE", "RUNSTARTUP", "SESSION", "SESSIONS", "SIP_SUPPORT",
                    "SLOB_RECEIVE_THRESHOLD", "SLOB_TRANSMIT_THRESHOLD", "SSLCIPHER", "SSLNAMEDGROUPS",
                    "SSLOCSP", "SSLPROTOCOL", "STRICT_ENCODE", "STRICT_NAMES", "TCP", "TCP_KEEPALIVE",
                    "TNANO", "TRUSTED_SQL", "TSNANO", "TYPE", "USEXVIEWS",
                    "COMPAT_GETSCHEMA", "COMPAT_GETTABLE", "COMPAT_ISAUTOINC", "COMPAT_ISCURRENCY",
                    "COMPAT_ISDEFWRIT", "COMPAT_ISREADONLY", "COMPAT_ISSEARCH", "COMPAT_ISSIGNED",
                    "COMPAT_ISWRITABLE")));

    static void validateDriverParameterKey(String key) {
        if (!ALLOWED_DRIVER_PARAMETERS.contains(key.toUpperCase(Locale.ROOT))) {
            throw new IllegalArgumentException("Driver parameter is not allowed: " + key);
        }
    }

    // One empty directory per JVM, created lazily and retried if creation fails, so connections
    // don't accumulate temp directories and a transient failure stays a catchable exception.
    private static String elicitDirectory;

    static synchronized String getEmptyElicitDirectory() {
        if (elicitDirectory == null) {
            try {
                java.nio.file.Path dir = java.nio.file.Files.createTempDirectory("td-elicit-");
                dir.toFile().deleteOnExit();
                elicitDirectory = dir.toString();
            } catch (IOException e) {
                throw new java.io.UncheckedIOException(e);
            }
        }
        return elicitDirectory;
    }

    /**
     * JDBC properties for the FastLoad control and data sessions. Like createConnection, these always set
     * ELICIT_FILE_PATH to the empty directory: when it is unset the driver serves classpath resources
     * to a server's elicit-file request.
     */
    public static Properties fastLoadConnectionProperties(String user, String password) {
        Properties props = new Properties();
        // Same null handling as DriverManager.getConnection(url, user, password).
        if (user != null) {
            props.put("USER", user);
        }
        if (password != null) {
            props.put("PASSWORD", password);
        }
        props.put("ELICIT_FILE_PATH", getEmptyElicitDirectory());
        return props;
    }

    /**
     * Creates a connection to the Teradata database using the provided configuration.
     *
     * @param conf The Teradata configuration.
     * @return A connection to the Teradata database.
     * @throws SQLException If a database access error occurs.
     * @throws ClassNotFoundException If the JDBC driver class is not found.
     */
    static Connection createConnection(TeradataConfiguration conf) throws Exception {
        String safeHost = sanitizeHost(conf.host());
        Properties connectionProps = buildConnectionProperties(conf);

        String queryBandText = handleQueryBand(conf.queryBand());

        String url = String.format("jdbc:teradata://%s", safeHost);
        Class.forName("com.teradata.jdbc.TeraDriver");
        Connection conn = DriverManager.getConnection(url, connectionProps);
        Statement stmt = conn.createStatement();

        try{
            stmt.execute(String.format("SET QUERY_BAND = '%s' FOR SESSION;", queryBandText));
        } catch (SQLException e) {
            Logger.logMessage(Logger.LogLevel.SEVERE, "Failed to set query band, please check the format for setting query band: " + e.getMessage());
        }

        return conn;
    }

    /** Builds the exact JDBC properties passed to the driver; connector-owned settings always win. */
    static Properties buildConnectionProperties(TeradataConfiguration conf) throws Exception {
        Properties connectionProps = new Properties();

        // User-supplied driver parameters go first so the connector's own settings below always win.
        String driverParameters = conf.driverParameters();
        if (driverParameters != null) {
            for (String parameter : driverParameters.split(",")) {
                String[] keyValue = parameter.split("=");
                if (keyValue.length != 2) {
                    throw new Exception("Invalid value of 'driverParameters' configuration");
                }
                String key = keyValue[0].trim();
                String value = keyValue[1].trim();
                validateDriverParameterToken(key);
                validateDriverParameterToken(value);
                validateDriverParameterKey(key);
                putIfNotEmpty(connectionProps, key.toUpperCase(Locale.ROOT), value);
            }
        }

        // Backstop: even if the driver is asked to send a local file, point it at an empty directory.
        connectionProps.put("ELICIT_FILE_PATH", getEmptyElicitDirectory());

        connectionProps.put("LOGMECH", conf.logmech());
        if (!conf.logmech().equals("BROWSER")) {
            connectionProps.put("USER", conf.user());
            if (conf.password() != null) {
                connectionProps.put("PASSWORD", conf.password());
            }
        }

        connectionProps.put("TMODE", conf.tmode());
        connectionProps.put("FLATTEN","ON");
        connectionProps.put("SSLMODE", conf.sslMode());
        Set<String> cAModes = new HashSet<>(Arrays.asList("DISABLE", "ALLOW", "PREFER", "REQUIRE"));
        if (!cAModes.contains(conf.sslMode())) {
            connectionProps.put("SSLCRC", conf.sslCrc());
            if (conf.sslServerCert() != null) {
                connectionProps.put("SSLBASE64", conf.sslServerCert());
            } else {
                throw new Exception("ssl.server.cert must be provided when ssl.mode is set to " + conf.sslMode());
            }
        }
        return connectionProps;
    }

    public static class QueryWithCleanup {
        private final String query;
        private final String cleanupQuery; // nullable
        private final String warningMessage;
        private final List<String> parameterValues = new ArrayList<>();
        private final List<DataType> parameterTypes = new ArrayList<>();


        public QueryWithCleanup(String query, String cleanupQuery, String warningMessage) {
            this.query = query;
            this.cleanupQuery = cleanupQuery;
            this.warningMessage = warningMessage;
        }

        public QueryWithCleanup addParameter(String value, DataType type) {
            parameterValues.add(value);
            parameterTypes.add(type);
            return this;
        }

        public String getQuery() {
            return query;
        }

        public String getCleanupQuery() {
            return cleanupQuery;
        }

        public String getWarningMessage() {
            return warningMessage;
        }

        public void execute(Connection conn) throws SQLException {
            try (PreparedStatement stmt = conn.prepareStatement(query)) {
                for (int i = 0; i < parameterTypes.size(); i++) {
                    String value = parameterValues.get(i);
                    DataType type = parameterTypes.get(i);
                    TeradataJDBCUtil.setParameter(stmt, i + 1, type, value, "NULL");
                }
                stmt.execute();
            }
        }
    }

    /**
     * Puts a key-value pair in a properties object if the key and value are not empty.
     *
     * @param props The properties object.
     * @param key The key.
     * @param value The value.
     */
    private static void putIfNotEmpty(Properties props, String key, String value) {
        if (key != null && !key.trim().isEmpty() && value != null && !value.trim().isEmpty()) {
            props.put(key.trim(), value.trim());
        }
    }

    /**
     *
     * @param sslCert: The SSL certificate as raw String
     * @return the array of string with ssl certificate file's paths
     * @throws IOException
     */
    /*
    private static String[] writeSslCertToFile(String sslCert) throws IOException {
        File tempFile = File.createTempFile("sslCert", ".pem");
        tempFile.deleteOnExit();
        try (FileWriter writer = new FileWriter(tempFile)) {
            sslCert = sslCert.replace("\\n", "\n" );
            writer.write(sslCert);
        }
        return new String[]{tempFile.getParent(), tempFile.getAbsolutePath()};
    }
     */

    /**
     * Handles and validates the user-defined query band text.
     *
     * @return The validated query band text, ensuring required parameters are presented in required
     * format.
     */
    static String handleQueryBand(String queryBand) {
        if (queryBand == null || queryBand.trim().isEmpty()) {
            queryBand = "";
        }

        // Store values by lowercase key (last one wins)
        Map<String, String> values = new LinkedHashMap<>();
        // Store original key casing
        Map<String, String> originalKeys = new LinkedHashMap<>();

        for (String pair : queryBand.split(";")) {
            if (pair.trim().isEmpty()) continue;

            String[] kv = pair.split("=", 2);
            if (kv.length != 2) continue;

            String key = kv[0].trim();
            if (key.isEmpty()) continue;

            String value = kv[1].trim();
            String lowerKey = key.toLowerCase();

            // Escape single quotes to prevent SQL injection
            values.put(lowerKey, value.replace("'", "''"));
            originalKeys.put(lowerKey, key.replace("'", "''")); // keeps latest casing
        }

        StringBuilder result = new StringBuilder();

        // --- org (always first) ---
        String orgValue = values.getOrDefault("org", "teradata-internal-telem");
        result.append("org=").append(orgValue).append(";");

        // --- appname (always second) ---
        String appname = values.get("appname");
        if (appname == null) {
            appname = "fivetran";
        } else if (!appname.toLowerCase().contains("fivetran")) {
            appname += "_fivetran";
        }
        result.append("appname=").append(appname).append(";");

        // --- remaining keys ---
        for (Map.Entry<String, String> entry : values.entrySet()) {
            String key = entry.getKey();
            if (key.equals("org") || key.equals("appname")) continue;

            result.append(originalKeys.get(key))
                    .append("=")
                    .append(entry.getValue())
                    .append(";");
        }

        return result.toString();
    }

    /**
     * Checks if a table exists in the specified database.
     *
     * @param stmt The SQL statement.
     * @param database The database name.
     * @param table The table name.
     * @return True if the table exists, false otherwise.
     */
    static boolean checkTableExists(Statement stmt, String database, String table) {
        try {
            stmt.executeQuery(String.format("SELECT * FROM %s WHERE 1=0", escapeTable(database, table)));
            return true;
        } catch (SQLException e) {
            return false;
        }
    }

    /**
     * Checks if a database exists.
     *
     * @param stmt The SQL statement.
     * @param database The database name.
     * @return True if the database exists, false otherwise.
     * @throws SQLException If a database access error occurs.
     */
    static boolean checkDatabaseExists(Statement stmt, String database) throws SQLException {
        try (ResultSet rs = stmt.executeQuery(String.format("SELECT DatabaseName FROM DBC.DatabasesV WHERE DatabaseName LIKE %s", escapeString(database)))) {
            return rs.next();
        }
    }

    /**
     * Retrieves the table metadata from the Teradata database.
     *
     * @param conf The Teradata configuration.
     * @param database The database name.
     * @param table The table name.
     * @return The table metadata.
     * @throws SQLException If a database access error occurs.
     * @throws ClassNotFoundException If the JDBC driver class is not found.
     * @throws TableNotExistException If the table does not exist.
     */
    static <T> Table getTable(TeradataConfiguration conf, String database, String table,
                              String originalTableName, WarningHandler warningHandler) throws Exception {
        try (Connection conn = TeradataJDBCUtil.createConnection(conf)) {
            DatabaseMetaData metadata = conn.getMetaData();

            try (ResultSet tables = metadata.getTables(null, database, table, null)) {
                if (!tables.next()) {
                    throw new TableNotExistException(TeradataJDBCUtil.escapeTable(database, table));
                }
                if (tables.next()) {
                    warningHandler.handle(String.format("Found several tables that match %s name",
                            TeradataJDBCUtil.escapeTable(database, table)));
                }
            }

            Set<String> primaryKeys = new HashSet<>();
            try (ResultSet primaryKeysRS = metadata.getPrimaryKeys(database, null, table)) {
                while (primaryKeysRS.next()) {
                    primaryKeys.add(primaryKeysRS.getString("COLUMN_NAME"));
                }
            }

            List<Column> columns = new ArrayList<>();
            try (ResultSet columnsRS = metadata.getColumns(null, database, table, null)) {
                while (columnsRS.next()) {
                    Column.Builder c = Column.newBuilder()
                            .setName(columnsRS.getString("COLUMN_NAME"))
                            .setType(TeradataJDBCUtil.mapDataTypes(columnsRS.getInt("DATA_TYPE"),
                                    columnsRS.getString("TYPE_NAME")))
                            .setPrimaryKey(
                                    primaryKeys.contains(columnsRS.getString("COLUMN_NAME")));
                    if (c.getType() == DataType.DECIMAL) {
                        c.setParams(DataTypeParams.newBuilder()
                                .setDecimal(DecimalParams.newBuilder()
                                        .setScale(columnsRS.getInt("DECIMAL_DIGITS"))
                                        .setPrecision(columnsRS.getInt("COLUMN_SIZE")).build())
                                .build());
                    }
                    if (c.getType() == DataType.STRING) {
                        c.setParams(DataTypeParams.newBuilder()
                                .setStringByteLength(columnsRS.getInt("CHAR_OCTET_LENGTH"))
                                .build());
                    }
                    if (c.getType() == DataType.BINARY) {
                        int columnSize = columnsRS.getInt("COLUMN_SIZE");
                        if (columnSize > 0) {
                            c.setParams(DataTypeParams.newBuilder()
                                    .setStringByteLength(columnSize)
                                    .build());
                        }
                    }
                    columns.add(c.build());
                }
            }

            return Table.newBuilder().setName(originalTableName).addAllColumns(columns).build();
        }
    }

    /**
     * Maps SQL data types to custom data types.
     *
     * @param dataType The SQL data type.
     * @param typeName The SQL type name.
     * @return The custom data type.
     */
    static DataType mapDataTypes(Integer dataType, String typeName) {
        switch (typeName) {
            case "BYTEINT":
                return DataType.BOOLEAN;
            case "SMALLINT":
                return DataType.SHORT;
            case "INTEGER":
                return DataType.INT;
            case "BIGINT":
                return DataType.LONG;
            case "DECIMAL":
                return DataType.DECIMAL;
            case "FLOAT":
            case "DOUBLE PRECISION":
                return DataType.FLOAT;
            case "TIME":
                return DataType.NAIVE_TIME;
            case "DATE":
                return DataType.NAIVE_DATE;
            case "DATETIME":
            case "TIMESTAMP":
                return DataType.NAIVE_DATETIME;
            case "BIT":
            case "BINARY":
            case "VARBINARY":
            case "BYTE":
            case "VARBYTE":
            case "TINYBLOB":
            case "MEDIUMBLOB":
            case "BLOB":
            case "LONGBLOB":
                return DataType.BINARY;
            case "XML":
                return DataType.XML;
            case "CHAR":
            case "VARCHAR":
            case "TINYTEXT":
            case "MEDIUMTEXT":
            case "TEXT":
            case "LONGTEXT":
            case "GEOGRAPHYPOINT":
            case "GEOGRAPHY":
                return DataType.STRING;
            case "JSON":
                return DataType.JSON;
            default:
                return DataType.UNSPECIFIED;
        }
    }

    /**
     * Generates a SQL query to create a table.
     *
     * @param database The database name.
     * @param tableName The table name.
     * @param table The table metadata.
     * @return The SQL query to create the table.
     */
    static String generateCreateTableQuery(String database, String tableName, Table table) {
        List<Column> columns = withoutEarliestColumn(table.getColumnsList());
        String columnDefinitions = getColumnDefinitions(columns);
        return String.format("CREATE MULTISET TABLE %s (%s)", escapeTable(database, tableName), columnDefinitions);
    }

    /**
     * Generates a SQL query to create a table, including database creation if necessary.
     *
     * @param conf The Teradata configuration.
     * @param stmt The SQL statement.
     * @param request The create table request.
     * @return The SQL query to create the table.
     * @throws SQLException If a database access error occurs.
     */
    static String generateCreateTableQuery(TeradataConfiguration conf, Statement stmt, CreateTableRequest request) throws SQLException {
        String database = getDatabaseName(conf, request.getSchemaName());
        String table = getTableName(request.getSchemaName(), request.getTable().getName());

        if(database != null && table != null) {
            return generateCreateTableQuery(database, table, request.getTable());
        } else {
            return null;
        }
    }

    /**
     * Generates the column definitions for a create table query.
     *
     * @param columns The list of columns.
     * @return The column definitions.
     */
    public static String getColumnDefinitions(List<Column> columns) {
        List<String> columnsDefinitions = columns.stream().map(TeradataJDBCUtil::getColumnDefinition).collect(Collectors.toList());

        List<String> primaryKeyColumns = columns.stream().filter(Column::getPrimaryKey)
                .map(column -> escapeIdentifier(column.getName())).collect(Collectors.toList());

        if (!primaryKeyColumns.isEmpty()) {
            columnsDefinitions.add(String.format("PRIMARY KEY (%s)", String.join(", ", primaryKeyColumns)));
        }

        return String.join(",\n", columnsDefinitions);
    }

    /**
     * Maximum byte length for VARBYTE columns used as primary keys.
     * Teradata does not support BLOB as a primary key; BINARY PK columns
     * are auto-converted to VARBYTE if their size is within this limit.
     */
    static final int MAX_VARBYTE_PK_SIZE = 64000;

    /**
     * Generates the column definition for a single column.
     * When a BINARY column is a primary key, it is auto-converted to VARBYTE:
     * - size ≤ 64,000 → VARBYTE(size)
     * - size 64,001–65,536 → VARBYTE(64000) with WARNING (clamped; Fivetran rounds to power of 2)
     * - size > 65,536 or unknown → throws IllegalArgumentException
     *
     * @param col The column.
     * @return The column definition.
     * @throws IllegalArgumentException If a BINARY PK column exceeds the supported size or has unknown size.
     */
    static String getColumnDefinition(Column col) {
        String sqlType;

        if (col.getPrimaryKey() && col.getType() == DataType.BINARY) {
            int byteLength = col.getParams() != null ? col.getParams().getStringByteLength() : 0;
            if (byteLength > 0 && byteLength <= MAX_VARBYTE_PK_SIZE) {
                sqlType = String.format("VARBYTE(%d)", byteLength);
                Logger.logMessage(Logger.LogLevel.INFO,
                        String.format("Auto-converting primary key column '%s' from BLOB to VARBYTE(%d) — Teradata does not support BLOB as PK.",
                                col.getName(), byteLength));
            } else if (byteLength > MAX_VARBYTE_PK_SIZE && byteLength <= 65536) {
                // Fivetran platform rounds string_byte_length to next power of 2.
                // Source columns in the 32,769–64,000 byte range arrive as 65,536.
                // Clamp to Teradata's max VARBYTE size rather than rejecting.
                sqlType = String.format("VARBYTE(%d)", MAX_VARBYTE_PK_SIZE);
                Logger.logMessage(Logger.LogLevel.WARNING,
                        String.format("Primary key column '%s' has byte length %d (likely rounded up from source). " +
                                "Clamping to VARBYTE(%d) — Teradata maximum.",
                                col.getName(), byteLength, MAX_VARBYTE_PK_SIZE));
            } else {
                String errorMsg = String.format(
                        "Teradata does not support BLOB/CLOB as primary keys. Column '%s' (BINARY, size=%d) %s. " +
                        "Alternative: Use VARBYTE with a size ≤ 64000 bytes for primary key columns.",
                        col.getName(), byteLength,
                        byteLength == 0 ? "has unknown size" : "exceeds the maximum supported size for VARBYTE");
                Logger.logMessage(Logger.LogLevel.SEVERE, errorMsg);
                throw new IllegalArgumentException(errorMsg);
            }
        } else {
            sqlType = mapDataTypes(col.getType(), col.getParams());
        }

        String definition = String.format("%s %s", escapeIdentifier(col.getName()), sqlType);

        if (col.getPrimaryKey()) {
            definition += " NOT NULL";
        }
        return definition;
    }

    /**
     * Maps custom data types to SQL data types.
     *
     * @param type The custom data type.
     * @param params The data type parameters.
     * @return The SQL data type.
     */
    static String mapDataTypes(DataType type, DataTypeParams params) {
        switch (type) {
            case BOOLEAN:
                return "BYTEINT";
            case SHORT:
                return "SMALLINT";
            case INT:
                return "INTEGER";
            case LONG:
                return "BIGINT";
            case DECIMAL:
                if (params != null) {
                    // Teradata DECIMAL max precision is 38. The Fivetran tester may send a
                    // precision > 38 when scale grows (to preserve integer digits); cap here
                    // to keep the ALTER/CREATE valid. Scale must also be <= precision.
                    int requestedPrecision = params.getDecimal().getPrecision();
                    int requestedScale = params.getDecimal().getScale();
                    int precision = Math.min(38, requestedPrecision);
                    int scale = Math.min(Math.min(30, precision), requestedScale);
                    if (precision != requestedPrecision || scale != requestedScale) {
                        Logger.logMessage(Logger.LogLevel.WARNING,
                                String.format("Requested DECIMAL(%d, %d) exceeds Teradata limits (max precision 38, max scale 30); using DECIMAL(%d, %d)",
                                        requestedPrecision, requestedScale, precision, scale));
                    }
                    return String.format("DECIMAL (%d, %d)", precision, scale);
                }
                return "DECIMAL";
            case FLOAT:
                return "FLOAT";
            case DOUBLE:
                return "DOUBLE PRECISION";
            case NAIVE_TIME:
                return "TIME(0)";
            case NAIVE_DATE:
                return "DATE FORMAT 'YYYY-MM-DD'";

            case NAIVE_DATETIME:
            case UTC_DATETIME:
                return "TIMESTAMP(6)";
            case BINARY:
                int blobByteLength = params != null ? params.getStringByteLength() : 0;
                Logger.logMessage(Logger.LogLevel.INFO, "Got BINARY Size (stringByteLength): " + blobByteLength);
                return "BLOB";
            case JSON:
                return "JSON";
            case XML:
                return "XML";
            case UNSPECIFIED:
            case STRING:
            default:
                String varcharCharacterSet = Optional.ofNullable(TeradataConfiguration.varcharCharacterSet())
                    .map(String::toUpperCase)
                    .filter(cs -> cs.equals("LATIN") || cs.equals("UNICODE"))
                    .orElseGet(() -> {
                        String cs = TeradataConfiguration.varcharCharacterSet();
                        if (cs != null && !cs.isEmpty()) {

                            Logger.logMessage(Logger.LogLevel.WARNING, "Unsupported VARCHAR character set: " + cs + ". Defaulting to LATIN.");
                        }
                        return "LATIN";
                    });

                int defaultVarcharSize = TeradataConfiguration.defaultVarcharSize();

                if (params != null && params.getStringByteLength() != 0) {
                    int stringByteLength = params.getStringByteLength();
                    Logger.logMessage(Logger.LogLevel.INFO, "Got STRING Size (stringByteLength): " + stringByteLength);
                    if (stringByteLength <= 256) {
                        Logger.logMessage(Logger.LogLevel.INFO, "Because stringByteLength is <=256, setting VARCHAR size to " + stringByteLength);
                        return "VARCHAR(" + stringByteLength + ") CHARACTER SET " + varcharCharacterSet;
                    }
                    else {
                        Logger.logMessage(Logger.LogLevel.INFO, "Because stringByteLength is >256, Default VARCHAR size to " + defaultVarcharSize);
                        return "VARCHAR(" + defaultVarcharSize + ") CHARACTER SET " + varcharCharacterSet;
                    }
                }
                Logger.logMessage(Logger.LogLevel.INFO, "No STRING Size (stringByteLength) provided, defaulting VARCHAR size to " + defaultVarcharSize);
                return "VARCHAR(" + defaultVarcharSize + ") CHARACTER SET " + varcharCharacterSet;
        }
    }

    /**
     * Formats an ISO date-time string for use in SQL queries.
     * Ensures exactly 6 fractional second digits (microsecond precision).
     *
     * @param dateTime The ISO date-time string.
     * @return The formatted date-time string with exactly 6 fractional seconds.
     */
    public static String formatISODateTime(String dateTime) {
        dateTime = dateTime.replace("T", " ").replace("Z", "");
        int dotPos = dateTime.indexOf(".", 0);
        if (dotPos != -1) {
            int endPos = Math.min(dotPos + 7, dateTime.length());
            String result = dateTime.substring(0, endPos);
            // Pad with zeros to ensure exactly 6 fractional digits
            while (result.length() < dotPos + 7) {
                result += "0";
            }
            return result;
        } else {
            // No fractional seconds, add .000000
            return dateTime + ".000000";
        }
    }

    public static Timestamp getTimestampFromObject(Object object) {
        Timestamp obj = null;
        if (object == null)
            return obj;
        if (object instanceof java.sql.Timestamp) {
            obj = (Timestamp) object;
        } else if (object instanceof String) {
            obj = Timestamp.valueOf((String) object);
        }
        return obj;
    }

    public static final Object getLongFromTimestamp(Object object) {
        if (object == null) {
            return null;
        } else
            return (getTimestampFromObject(object)).getTime();
    }

    /**
     * Sets a parameter in a prepared statement.
     *
     * @param stmt The prepared statement.
     * @param id The parameter index.
     * @param type The data type of the parameter.
     * @param value The value of the parameter.
     * @param nullStr The string representing a null value.
     * @throws SQLException If a database access error occurs.
     */
    public static void setParameter(PreparedStatement stmt, Integer id, DataType type, String value,
                                    String nullStr) throws SQLException {
        if (value.equals(nullStr)) {
            stmt.setNull(id, Types.NULL);
        } else {
            switch (type) {
                case BOOLEAN:
                    if (value.equalsIgnoreCase("true")) {
                        stmt.setShort(id, Short.parseShort("1"));
                    } else if (value.equalsIgnoreCase("false")) {
                        stmt.setShort(id, Short.parseShort("0"));
                    } else {
                        stmt.setShort(id, Short.parseShort(value));
                    }
                    break;
                case SHORT:
                    stmt.setShort(id, Short.parseShort(value));
                    break;
                case INT:
                    stmt.setInt(id, Integer.parseInt(value));
                    break;
                case LONG:
                    stmt.setLong(id, Long.parseLong(value));
                    break;
                case DECIMAL:
                    stmt.setBigDecimal(id, new BigDecimal(value));
                case FLOAT:
                    stmt.setFloat(id, Float.parseFloat(value));
                    break;
                case DOUBLE:
                    stmt.setDouble(id, Double.parseDouble(value));
                    break;
                case NAIVE_TIME:
                    stmt.setTime(id, Time.valueOf(value));
                    break;
                case NAIVE_DATE:
                    stmt.setDate(id, Date.valueOf(value));
                    break;
                case NAIVE_DATETIME:
                case UTC_DATETIME:
                    stmt.setTimestamp(id, TeradataJDBCUtil.getTimestampFromObject(formatISODateTime(value)));
                    break;
                case BINARY:
                    stmt.setBytes(id, Base64.getDecoder().decode(value));
                    break;
                case XML:
                    SQLXML sqlxml =  stmt.getConnection().createSQLXML();
                    sqlxml.setString(value);
                    stmt.setSQLXML(id, sqlxml);
                    break;
                case STRING:
                    stmt.setString(id, value);
                    break;
                case JSON:
                    stmt.setObject(id, new JSONStruct("JSON", new Object[] {value}));
                case UNSPECIFIED:
                default:
                    stmt.setString(id, value);
                    break;
            }
        }
    }

    static private Set<String> pkColumnNames(Table table) {
        return table.getColumnsList().stream().filter(column -> column.getPrimaryKey())
                .map(column -> column.getName()).collect(Collectors.toSet());
    }

    static private boolean pkEquals(Table t1, Table t2) {
        return pkColumnNames(t1).equals(pkColumnNames(t2));
    }

    static List<QueryWithCleanup> generateAlterTableQuery(AlterTableRequest request, WarningHandler warningHandler) throws Exception {
        TeradataConfiguration conf = new TeradataConfiguration(request.getConfigurationMap());

        String database = TeradataJDBCUtil.getDatabaseName(conf, request.getSchemaName());
        String table = TeradataJDBCUtil.getTableName(request.getSchemaName(), request.getTable().getName());

        Table oldTable = getTable(conf, database, table, request.getTable().getName(), warningHandler);
        Table newTable = request.getTable();
        boolean pkChanged = false;

        if (!pkEquals(oldTable, newTable)) {
            pkChanged = true;
        }

        Map<String, Column> oldColumns = oldTable.getColumnsList().stream()
                .collect(Collectors.toMap(Column::getName, Function.identity()));

        List<Column> columnsToAdd = new ArrayList<>();
        List<Column> columnsToChange = new ArrayList<>();
        List<Column> columnsToDrop = new ArrayList<>();
        List<Column> commonColumns = new ArrayList<>();

        for (Column column : withoutEarliestColumn(newTable.getColumnsList())) {
            Column oldColumn = oldColumns.get(column.getName());
            if (oldColumn == null) {
                columnsToAdd.add(column);
            } else {
                commonColumns.add(column);
                String oldType = mapDataTypes(oldColumn.getType(), oldColumn.getParams());
                String newType = mapDataTypes(column.getType(), column.getParams());
                if (!oldType.equals(newType)) {
                    if (oldColumn.getPrimaryKey()) {
                        pkChanged = true;
                        continue;
                    }
                    columnsToChange.add(column);
                }
            }
        }

        if (request.getDropColumns()) {
            Set<String> newColumnNames = newTable.getColumnsList().stream()
                    .map(Column::getName).collect(Collectors.toSet());

            for (Column column : oldTable.getColumnsList()) {
                if (!newColumnNames.contains(column.getName())) {
                    columnsToDrop.add(column);
                    if (column.getPrimaryKey()) {
                        pkChanged = true;
                    }
                }
            }
        }

        // Self-heal: tables created by older, buggy versions of the connector may
        // already have _fivetran_earliest physically materialized. Fivetran always
        // includes this name in the request's column list, so it would never be
        // picked up by the regular dropColumns detection above; drop it here
        // unconditionally (it's nullable, never part of the PK, and must never
        // exist as a real column per the history-mode batch file contract).
        //
        // This is a deliberate, singular exception to request.getDropColumns():
        // every other drop in this method is gated by that flag, but this one is
        // destructive DDL we intentionally run regardless of it. It only triggers
        // when an AlterTable request arrives for the table; a table that is never
        // altered again keeps the stray column indefinitely (harmless — it's
        // nullable and, since the DML-layer fix, no longer targeted by writes).
        if (oldColumns.containsKey(FIVETRAN_EARLIEST_COLUMN)
                && columnsToDrop.stream().noneMatch(c -> FIVETRAN_EARLIEST_COLUMN.equals(c.getName()))) {
            columnsToDrop.add(oldColumns.get(FIVETRAN_EARLIEST_COLUMN));
        }

        if (pkChanged) {
            Logger.logMessage(Logger.LogLevel.INFO, "Alter table changes the key of the table. This operation is not supported by Teradata. The table will be recreated from scratch.");

            return generateRecreateTableQuery(database, table, newTable, commonColumns, oldTable);
        } else {
            return generateAlterTableQuery(database, table, columnsToAdd, columnsToChange, columnsToDrop);
        }
    }

    /**
     * Detect PK column renames by positional pairing. The tester models a PK
     * rename as drop+add; to avoid NOT NULL violations during the recreate-copy
     * we pair old-PK[i] with new-PK[i] when all of:
     *   - old PK size == new PK size
     *   - old-PK[i].name is absent from the new schema
     *   - new-PK[i].name is absent from the old schema
     * Any position failing those guards is left out of the map (name-based copy
     * fallback takes over).
     */
    static Map<String, String> buildPkRenameMap(Table oldTable, Table newTable) {
        List<Column> oldPk = oldTable.getColumnsList().stream()
                .filter(Column::getPrimaryKey).collect(Collectors.toList());
        List<Column> newPk = newTable.getColumnsList().stream()
                .filter(Column::getPrimaryKey).collect(Collectors.toList());

        Map<String, String> renames = new LinkedHashMap<>();
        if (oldPk.size() != newPk.size()) {
            return renames;
        }

        Set<String> oldNames = oldTable.getColumnsList().stream()
                .map(Column::getName).collect(Collectors.toSet());
        Set<String> newNames = newTable.getColumnsList().stream()
                .map(Column::getName).collect(Collectors.toSet());

        for (int i = 0; i < oldPk.size(); i++) {
            String oldName = oldPk.get(i).getName();
            String newName = newPk.get(i).getName();
            if (!oldName.equals(newName)
                    && !newNames.contains(oldName)
                    && !oldNames.contains(newName)) {
                renames.put(oldName, newName);
            }
        }
        return renames;
    }

    static List<QueryWithCleanup> generateRecreateTableQuery(String database, String tableName, Table table,
                                             List<Column> commonColumns, Table oldTable) {
        String tmpTableName = tableName + "_alter_tmp";

        Map<String, String> pkRenames = buildPkRenameMap(oldTable, table);

        List<String> insertTargets = new ArrayList<>();
        List<String> selectExprs = new ArrayList<>();
        for (Column col : commonColumns) {
            insertTargets.add(escapeIdentifier(col.getName()));
            selectExprs.add(escapeIdentifier(col.getName()));
        }
        for (Map.Entry<String, String> rename : pkRenames.entrySet()) {
            // source = old PK name, target = new PK name
            insertTargets.add(escapeIdentifier(rename.getValue()));
            selectExprs.add(escapeIdentifier(rename.getKey()));
            Logger.logMessage(Logger.LogLevel.INFO,
                    String.format("Detected PK column rename: %s -> %s; aliasing during recreate-copy",
                            rename.getKey(), rename.getValue()));
        }

        String createTable = generateCreateTableQuery(database, tmpTableName, table);
        String insertData = String.format("INSERT INTO %s (%s) SELECT %s FROM %s",
                escapeTable(database, tmpTableName),
                String.join(", ", insertTargets),
                String.join(", ", selectExprs),
                escapeTable(database, tableName));
        String dropTable = String.format("DROP TABLE %s", escapeTable(database, tableName));
        String renameTable = String.format("RENAME TABLE %s TO %s",
                escapeTable(database, tmpTableName), escapeTable(database, tableName));

        return Arrays.asList(
                new QueryWithCleanup(createTable, null, null),
                new QueryWithCleanup(insertData, null, null),
                new QueryWithCleanup(dropTable, null, null),
                // The original table has been dropped; all data now resides in the temporary table.
                new QueryWithCleanup(renameTable, null,
                        String.format("Failed to recreate table %s with the new schema. All data has been preserved in the temporary table %s. To avoid data loss, please rename %s back to %s.",
                                escapeTable(database, tableName),
                                escapeTable(database, tmpTableName),
                                escapeTable(database, tmpTableName),
                                escapeTable(database, tableName)))
        );
    }

    static List<QueryWithCleanup> generateAlterTableQuery(
            String database,
            String table,
            List<Column> columnsToAdd,
            List<Column> columnsToChange,
            List<Column> columnsToDrop) {

        if (columnsToAdd.isEmpty() && columnsToChange.isEmpty()  && columnsToDrop.isEmpty()) {
            return null;
        }

        List<QueryWithCleanup> queries = new ArrayList<>();

        for (Column column : columnsToChange) {
            String tmpColName = column.getName() + "_alter_tmp";

            String addColumnQuery = String.format(
                    "ALTER TABLE %s ADD %s %s",
                    escapeTable(database, table),
                    escapeIdentifier(tmpColName),
                    mapDataTypes(column.getType(), column.getParams())
            );

            String copyDataQuery = String.format(
                    "UPDATE %s SET %s = %s",
                    escapeTable(database, table),
                    escapeIdentifier(tmpColName),
                    escapeIdentifier(column.getName())
            );

            String dropColumnQuery = String.format(
                    "ALTER TABLE %s DROP %s",
                    escapeTable(database, table),
                    escapeIdentifier(column.getName())
            );

            String renameColumnQuery = String.format(
                    "ALTER TABLE %s RENAME %s TO %s",
                    escapeTable(database, table),
                    escapeIdentifier(tmpColName),
                    escapeIdentifier(column.getName())
            );

            String cleanupTmpColumnQuery = String.format(
                    "ALTER TABLE %s DROP %s",
                    escapeTable(database, table),
                    escapeIdentifier(tmpColName)
            );

            // Order preserved exactly as original code
            queries.add(new QueryWithCleanup(addColumnQuery, null, null));
            queries.add(new QueryWithCleanup(copyDataQuery, cleanupTmpColumnQuery, null));
            queries.add(new QueryWithCleanup(dropColumnQuery, cleanupTmpColumnQuery, null));
            queries.add(new QueryWithCleanup(renameColumnQuery, null, null));
        }

        if (!columnsToAdd.isEmpty()) {
            List<String> addOperations = new ArrayList<>();

            columnsToAdd.forEach(column ->
                    addOperations.add(String.format("ADD %s", getColumnDefinition(column)))
            );

            String addColumnsQuery = String.format(
                    "ALTER TABLE %s %s",
                    escapeTable(database, table),
                    String.join(", ", addOperations)
            );

            queries.add(new QueryWithCleanup(addColumnsQuery, null, null));
        }

        if (!columnsToDrop.isEmpty()) {
            List<String> dropOperations = new ArrayList<>();

            columnsToDrop.forEach(column -> dropOperations
                    .add(String.format("DROP %s", escapeIdentifier(column.getName()))));

            String dropColumnsQuery = String.format("ALTER TABLE %s %s",
                    escapeTable(database, table), String.join(", ", dropOperations));
            queries.add(new QueryWithCleanup(dropColumnsQuery, null, null));
        }

        return queries;
    }

    static String generateTruncateTableQuery(String database, String table,
                                             TruncateRequest request, String utcDeleteBefore) {
        String query;

        if (request.hasSoft()) {
            query = String.format("UPDATE %s SET %s = 1 ", escapeTable(database, table),
                    escapeIdentifier(request.getSoft().getDeletedColumn()));
        } else {
            query = String.format("DELETE FROM %s ", escapeTable(database, table));
        }

      query += String.format("WHERE %s < TO_TIMESTAMP('%s')",
          escapeIdentifier(request.getSyncedColumn()),
          utcDeleteBefore);
        Logger.logMessage(Logger.LogLevel.INFO, "Prepared SQL statement: " + query);
        return query;
    }

    public static Map<String, ColumnMetadata> getVarcharColumnLengths(Connection conn, String dbName, String tableName) {
        Map<String, ColumnMetadata> map = new HashMap<>();

        String query = "SELECT ColumnName, ColumnLength, CharType FROM DBC.ColumnsV " +
                "WHERE UPPER(DatabaseName) = UPPER(?) AND UPPER(TableName) = UPPER(?) AND ColumnType = 'CV'";
        Logger.logMessage(Logger.LogLevel.INFO,
                String.format("Prepared SQL statement for getting VarcharColumnLengths: %s", query));

        try (PreparedStatement pstmt = conn.prepareStatement(query)) {
            pstmt.setString(1, dbName);
            pstmt.setString(2, tableName);

            try (ResultSet rs = pstmt.executeQuery()) {
                Logger.logMessage(Logger.LogLevel.INFO,
                        "--------------------------------------------------------------------------");
                while (rs.next()) {
                    String columnName = rs.getString("ColumnName");
                    int length = rs.getInt("ColumnLength");
                    int charType = rs.getInt("CharType");
                    if (charType == 2) { // If CharType is 2, it means the column is a Unicode character type
                        length /= 2; // Convert to byte length
                    }
                    Logger.logMessage(Logger.LogLevel.INFO,
                            String.format("Column: %s, Length: %d, CharType: %d", columnName, length, charType));

                    map.put(columnName, new ColumnMetadata(length, charType));
                }
                Logger.logMessage(Logger.LogLevel.INFO,
                        "--------------------------------------------------------------------------");
            }
        } catch (SQLException e) {
            throw new RuntimeException(e);
        }

        return map;
    }

    public static void resizeVarcharColumn(Connection conn,
                                           String database,
                                           String table,
                                           String temp_table,
                                           String columnName,
                                           int currentLength,
                                           int newLength) throws SQLException {
        String[] tables;
        if (temp_table == null) {
            tables = new String[]{table};
        } else {
            tables = new String[]{table, temp_table};
        }
        for (String tableName : tables) {
            String tmpColumn = columnName + "_tmp";
            try (Statement stmt = conn.createStatement()) {
                // 1. Add new temp column
                String addCol = String.format("ALTER TABLE %s.%s ADD %s VARCHAR(%d)", database, tableName, tmpColumn, newLength);
                stmt.executeUpdate(addCol);
                conn.commit();  // commit after DDL

                // 2. Copy data to temp column
                String copyData = String.format("UPDATE %s.%s SET %s = %s", database, tableName, tmpColumn, columnName);
                stmt.executeUpdate(copyData);

                // 3. Drop old column
                String dropOld = String.format("ALTER TABLE %s.%s DROP %s", database, tableName, columnName);
                stmt.executeUpdate(dropOld);
                conn.commit();  // commit after DDL

                // 4. Rename temp column to original name
                String renameCol = String.format("ALTER TABLE %s.%s RENAME %s TO %s", database, tableName, tmpColumn, columnName);
                stmt.executeUpdate(renameCol);
                conn.commit();  // commit after DDL
                Logger.logMessage(Logger.LogLevel.INFO,
                        String.format("Column '%s' in table '%s' resized to VARCHAR(%d) successfully.%n",
                                columnName, tableName, newLength));
            }
        }
    }

    /**
     * Escapes an identifier (e.g., table or column name) for use in SQL queries.
     *
     * @param ident The identifier.
     * @return The escaped identifier.
     */
    public static String escapeIdentifier(String ident) {
        // Teradata/ANSI identifier escape: double any embedded quote char so an
        // identifier that contains `"` cannot break out of the wrapping quotes.
        // Legacy behaviour also doubled backticks; kept for backward compatibility.
        return String.format("\"%s\"", ident.replace("\"", "\"\"").replace("`", "``"));
    }

    /**
     * Escapes a string for use in SQL queries.
     *
     * @param ident The string.
     * @return The escaped string.
     */
    public static String escapeString(String ident) {
        return String.format("'%s'", ident.replace("'", "''"));
    }

    /**
     * Escapes a table name for use in SQL queries.
     *
     * @param database The database name.
     * @param table The table name.
     * @return The escaped table name.
     */
    public static String escapeTable(String database, String table) {
        return escapeIdentifier(database) + "." + escapeIdentifier(table);
    }

    public static String getSingleValue(ResultSet resultSet) throws SQLException {
        if (resultSet.next()) {
            return resultSet.getString(1);
        }
        return null;
    }

    /**
     * Retrieves the database name from the configuration or schema.
     *
     * @param conf The Teradata configuration.
     * @param schema The schema name.
     * @return The database name.
     */
    public static String getDatabaseName(TeradataConfiguration conf, String schema) {
        return conf.database() != null ? conf.database() : schema;
    }

    /**
     * Retrieves the table name from the configuration or schema.
     *
     * @param schema The schema name.
     * @param table The table name.
     * @return The table name.
     */
    public static String getTableName(String schema, String table) {
        return schema + "_" + table;
    }

    private static String getTempName(String originalName) {
        return originalName + "_tmp_" + Integer.toHexString(new Random().nextInt(0x1000000));
    }

    private static boolean checkTableNonEmpty(
            TeradataConfiguration conf, String database, String table) throws Exception {

        String query = String.format(
                "SELECT 1 FROM %s SAMPLE 1",
                escapeTable(database, table)
        );

        try (Connection conn = TeradataJDBCUtil.createConnection(conf);
             Statement stmt = conn.createStatement();
             ResultSet rs = stmt.executeQuery(query)) {
            return rs.next();
        }
    }

    private static boolean checkMaxStartTime(TeradataConfiguration conf, String database, String table, String maxTime) throws Exception {
        String query = String.format(
                "SELECT CASE WHEN MAX(_fivetran_start) <= ? THEN 1 ELSE 0 END FROM %s",
                escapeTable(database, table)
        );

        try (Connection conn = TeradataJDBCUtil.createConnection(conf);
             PreparedStatement stmt = conn.prepareStatement(query)) {

            setParameter(stmt, 1, DataType.NAIVE_DATETIME, maxTime, "NULL");

            try (ResultSet rs = stmt.executeQuery()) {
                if (rs.next()) {
                    return rs.getInt(1) == 1;
                }
                return false;
            }
        }
    }

    static List<QueryWithCleanup> generateMigrateQueries(MigrateRequest request, WarningHandler warningHandler) throws Exception {
        TeradataConfiguration conf = new TeradataConfiguration(request.getConfigurationMap());

        MigrationDetails details = request.getDetails();
        String database = getDatabaseName(conf, details.getSchema());
        String table = getTableName(details.getSchema(), details.getTable());

        Table t;
        switch (details.getOperationCase()) {
            case DROP:
                DropOperation drop = details.getDrop();
                switch (drop.getEntityCase()) {
                    case DROP_TABLE:
                        return generateMigrateDropQueries(table, database);
                    case DROP_COLUMN_IN_HISTORY_MODE:
                        DropColumnInHistoryMode dropColumnInHistoryMode = drop.getDropColumnInHistoryMode();

                        if (!checkTableNonEmpty(conf, database, table)) {
                            return new ArrayList<>();
                        }
                        if (!checkMaxStartTime(conf, database, table, dropColumnInHistoryMode.getOperationTimestamp())) {
                            throw new IllegalArgumentException("Cannot drop column in history mode because maximum _fivetran_start is greater than the operation timestamp");
                        }

                        t = getTable(conf, database, table, details.getTable(), warningHandler);
                        return generateDropColumnInHistoryMode(drop.getDropColumnInHistoryMode(), t, database, table);
                    default:
                        throw new IllegalArgumentException("Unsupported drop operation");
                }
            case COPY:
                CopyOperation copy = details.getCopy();
                switch (copy.getEntityCase()) {
                    case COPY_TABLE:
                        CopyTable renameTableMigration = copy.getCopyTable();
                        String tableFrom =
                                getTableName(details.getSchema(), renameTableMigration.getFromTable());
                        String tableTo =
                                getTableName(details.getSchema(), renameTableMigration.getToTable());

                        return generateMigrateCopyTable(tableFrom, tableTo, database);
                    case COPY_COLUMN:
                        CopyColumn migration = copy.getCopyColumn();
                        t = getTable(conf, database, table, details.getTable(), warningHandler);
                        Column c = t.getColumnsList().stream()
                                .filter(column -> column.getName().equals(migration.getFromColumn()))
                                .findFirst()
                                .orElseThrow(() -> new IllegalArgumentException("Source column doesn't exist"));

                        return generateMigrateCopyColumn(copy.getCopyColumn(), database, table, c);
                    case COPY_TABLE_TO_HISTORY_MODE:
                        CopyTableToHistoryMode copyTableToHistoryModeMigration = copy.getCopyTableToHistoryMode();
                        String tableFromHM =
                                getTableName(details.getSchema(), copyTableToHistoryModeMigration.getFromTable());
                        String tableToHM =
                                getTableName(details.getSchema(), copyTableToHistoryModeMigration.getToTable());

                        t = getTable(conf, database, tableFromHM, copyTableToHistoryModeMigration.getFromTable(), warningHandler);

                        return generateMigrateCopyTableToHistoryMode(t,
                                database, tableFromHM, tableToHM, copyTableToHistoryModeMigration.getSoftDeletedColumn());
                    default:
                        throw new IllegalArgumentException("Unsupported copy operation");
                }
            case RENAME:
                RenameOperation rename = details.getRename();
                switch (rename.getEntityCase()) {
                    case RENAME_TABLE:
                        RenameTable renameTableMigration = rename.getRenameTable();
                        String tableFrom =
                                getTableName(details.getSchema(), renameTableMigration.getFromTable());
                        String tableTo =
                                getTableName(details.getSchema(), renameTableMigration.getToTable());

                        return generateMigrateRenameTable(tableFrom, tableTo, database);
                    case RENAME_COLUMN:
                        return generateMigrateRenameColumn(rename.getRenameColumn(), database, table);
                    default:
                        throw new IllegalArgumentException("Unsupported rename operation");
                }
            case ADD:
                AddOperation add = details.getAdd();
                switch (add.getEntityCase()) {
                    case ADD_COLUMN_IN_HISTORY_MODE:
                        AddColumnInHistoryMode addColumnInHistoryMode = add.getAddColumnInHistoryMode();

                        boolean isEmpty = !checkTableNonEmpty(conf, database, table);
                        if (!isEmpty && !checkMaxStartTime(conf, database, table, addColumnInHistoryMode.getOperationTimestamp())) {
                            throw new IllegalArgumentException("Cannot add column in history mode because maximum _fivetran_start is greater than the operation timestamp");
                        }

                        t = getTable(conf, database, table, details.getTable(), warningHandler);
                        return generateAddColumnInHistoryMode(addColumnInHistoryMode, t, database, table, isEmpty);
                    case ADD_COLUMN_WITH_DEFAULT_VALUE:
                        t = getTable(conf, database, table, details.getTable(), warningHandler);
                        return generateMigrateAddColumnWithDefaultValue(add.getAddColumnWithDefaultValue(), t, table, database);
                    default:
                        throw new IllegalArgumentException("Unsupported add operation");
                }
            case UPDATE_COLUMN_VALUE:
                UpdateColumnValueOperation updateColumnValue = details.getUpdateColumnValue();
                t = getTable(conf, database, table, details.getTable(), warningHandler);
                Column c = t.getColumnsList().stream()
                        .filter(column -> column.getName().equals(updateColumnValue.getColumn()))
                        .findFirst()
                        .orElseThrow(() -> new IllegalArgumentException("Source column doesn't exist"));

                return generateMigrateUpdateColumnValueOperation(updateColumnValue, database, table, c.getType());
            case TABLE_SYNC_MODE_MIGRATION:
                TableSyncModeMigrationOperation tableSyncModeMigration = details.getTableSyncModeMigration();
                TableSyncModeMigrationType type = tableSyncModeMigration.getType();
                String softDeleteColumn = tableSyncModeMigration.getSoftDeletedColumn();
                Boolean keepDeletedRows = tableSyncModeMigration.getKeepDeletedRows();
                switch (type) {
                    case SOFT_DELETE_TO_LIVE:
                        return generateMigrateSoftDeleteToLive(database, table, softDeleteColumn);
                    case SOFT_DELETE_TO_HISTORY:
                        t = getTable(conf, database, table, details.getTable(), warningHandler);
                        return generateMigrateSoftDeleteToHistory(t, database, table, softDeleteColumn);
                    case HISTORY_TO_SOFT_DELETE:
                        t = getTable(conf, database, table, details.getTable(), warningHandler);
                        return generateMigrateHistoryToSoftDelete(t, database, table, softDeleteColumn);
                    case HISTORY_TO_LIVE:
                        t = getTable(conf, database, table, details.getTable(), warningHandler);
                        return generateMigrateHistoryToLive(t, database, table, keepDeletedRows);
                    case LIVE_TO_HISTORY:
                        t = getTable(conf, database, table, details.getTable(), warningHandler);
                        return generateMigrateLiveToHistory(t, database, table);
                    case LIVE_TO_SOFT_DELETE:
                        return generateMigrateLiveToSoftDelete(database, table, softDeleteColumn);
                    default:
                        throw new IllegalArgumentException("Unsupported table sync mode migration operation");
                }
            default:
                throw new IllegalArgumentException("Unsupported migration operation");
        }
    }

    static List<QueryWithCleanup> generateMigrateDropQueries(String table, String database) {
        Logger.logMessage(Logger.LogLevel.INFO, String.format("In generateMigrateDropQueries: table=%s, database=%s", table, database));
        String query = String.format("DROP TABLE %s", escapeTable(database, table));
        return Collections.singletonList(new QueryWithCleanup(query, null, null));
    }

    static List<QueryWithCleanup> generateMigrateAddColumnWithDefaultValue(AddColumnWithDefaultValue migration, Table existingTable, String table, String database) {
        Logger.logMessage(Logger.LogLevel.INFO, String.format("In generateMigrateAddColumnWithDefaultValue: column=%s, table=%s, database=%s", migration.getColumn(), table, database));
        String column = migration.getColumn();
        DataType type = migration.getColumnType();
        String defaultValue = migration.getDefaultValue();

        // Per Fivetran Partner SDK spec: if the column already exists, skip the ADD
        // (to avoid Teradata Error 3804) but still run the UPDATE so pre-existing rows
        // receive the default value.
        boolean columnAlreadyExists = existingTable.getColumnsList().stream()
                .anyMatch(c -> c.getName().equals(column));

        String updateValues = String.format("UPDATE %s SET %s = ?",
                escapeTable(database, table), escapeIdentifier(column));
        QueryWithCleanup update = new QueryWithCleanup(updateValues, null, null);
        update.addParameter(defaultValue, type);

        if (columnAlreadyExists) {
            Logger.logMessage(Logger.LogLevel.INFO,
                    String.format("Column %s already exists on %s; skipping ADD, running UPDATE only",
                            column, escapeTable(database, table)));
            return Collections.singletonList(update);
        }

        String addColumnOnly = String.format("ALTER TABLE %s ADD %s %s",
                escapeTable(database, table), escapeIdentifier(column),
                mapDataTypes(type, null));
        QueryWithCleanup addOnly = new QueryWithCleanup(addColumnOnly, null, null);
        return Arrays.asList(addOnly, update);
    }

    static List<QueryWithCleanup> generateMigrateRenameTable(String tableFrom, String tableTo, String database) {
        Logger.logMessage(Logger.LogLevel.INFO, String.format("In generateMigrateRenameTable: tableFrom=%s, tableTo=%s, database=%s", tableFrom, tableTo, database));
        String query = String.format("RENAME TABLE %s to %s", escapeTable(database, tableFrom), escapeTable(database, tableTo));
        return Collections.singletonList(new QueryWithCleanup(query, null, null));
    }

    static List<QueryWithCleanup> generateMigrateRenameColumn(RenameColumn migration, String database, String table) {
        Logger.logMessage(Logger.LogLevel.INFO, String.format("In generateMigrateRenameColumn: fromColumn=%s, toColumn=%s, table=%s, database=%s", migration.getFromColumn(), migration.getToColumn(), table, database));
        String query = String.format(
                "ALTER TABLE %s RENAME %s TO %s",
                escapeTable(database, table),
                escapeIdentifier(migration.getFromColumn()),
                escapeIdentifier(migration.getToColumn())
        );
        return Collections.singletonList(new QueryWithCleanup(query, null, null));
    }

    static List<QueryWithCleanup> generateMigrateCopyColumn(CopyColumn migration,
                                                            String database,
                                                            String table,
                                                            Column c) {
        Logger.logMessage(Logger.LogLevel.INFO, String.format("In generateMigrateCopyColumn: fromColumn=%s, toColumn=%s, table=%s, database=%s", migration.getFromColumn(), migration.getToColumn(), table, database));
        String fromColumn = migration.getFromColumn();
        String toColumn = migration.getToColumn();

        String addColumnQuery = String.format("ALTER TABLE %s ADD %s %s",
                escapeTable(database, table),
                escapeIdentifier(toColumn),
                mapDataTypes(c.getType(), c.getParams())
        );
        String copyDataQuery = String.format("UPDATE %s SET %s = %s",
                escapeTable(database, table),
                escapeIdentifier(toColumn),
                escapeIdentifier(fromColumn)
        );
        String dropColumnQuery = String.format("ALTER TABLE %s DROP %s",
                escapeTable(database, table),
                escapeIdentifier(toColumn)
        );

        return Arrays.asList(new QueryWithCleanup(addColumnQuery, null, null),
                new QueryWithCleanup(copyDataQuery, dropColumnQuery, null));
    }

    static List<QueryWithCleanup> generateMigrateCopyTable(String tableFrom, String tableTo, String database) {
        Logger.logMessage(Logger.LogLevel.INFO, String.format("In generateMigrateCopyTable: tableFrom=%s, tableTo=%s, database=%s", tableFrom, tableTo, database));
        String query = String.format("CREATE MULTISET TABLE %s AS (SELECT * FROM %s) WITH DATA", escapeTable(database, tableTo), escapeTable(database, tableFrom));
        return Collections.singletonList(new QueryWithCleanup(query, null, null));
    }

    static List<QueryWithCleanup> generateMigrateUpdateColumnValueOperation(UpdateColumnValueOperation migration, String database, String table, DataType type) {
        Logger.logMessage(Logger.LogLevel.INFO, String.format("In generateMigrateUpdateColumnValueOperation: column=%s, value=%s, table=%s, database=%s", migration.getColumn(), migration.getValue(), table, database));
        String sql = String.format("UPDATE %s SET %s = ?",
                escapeTable(database, table),
                escapeIdentifier(migration.getColumn()));

        QueryWithCleanup query = new QueryWithCleanup(sql, null, null);
        query.addParameter(migration.getValue(), type);
        return Collections.singletonList(query);
    }

    static List<QueryWithCleanup> generateMigrateLiveToSoftDelete(String database,
                                                                  String table,
                                                                  String softDeleteColumn) {
        Logger.logMessage(Logger.LogLevel.INFO, String.format("In generateMigrateLiveToSoftDelete: table=%s, softDeleteColumn=%s, database=%s", table, softDeleteColumn, database));
        String addColumnQuery = String.format("ALTER TABLE %s ADD %s BYTEINT",
                escapeTable(database, table),
                escapeIdentifier(softDeleteColumn)
        );
        String copyDataQuery = String.format("UPDATE %s SET %s = 0",
                escapeTable(database, table),
                escapeIdentifier(softDeleteColumn)
        );
        String dropColumnQuery = String.format("ALTER TABLE %s DROP %s",
                escapeTable(database, table),
                escapeIdentifier(softDeleteColumn)
        );

        return Arrays.asList(new QueryWithCleanup(addColumnQuery, null, null),
                new QueryWithCleanup(copyDataQuery, dropColumnQuery, null));
    }

    static List<QueryWithCleanup> generateMigrateLiveToHistory(Table t,
                                                               String database,
                                                               String table) {
        // Teradata doesn't support adding PK columns, so the table needs to be recreated from scratch.
        String tempTableName = getTempName(table);
        Table tempTable = t.toBuilder()
                .setName(tempTableName)
                .addColumns(
                        Column.newBuilder()
                                .setName("_fivetran_start")
                                .setType(DataType.NAIVE_DATETIME)
                                .setPrimaryKey(true)
                )
                .addColumns(
                        Column.newBuilder()
                                .setName("_fivetran_end")
                                .setType(DataType.NAIVE_DATETIME)
                )
                .addColumns(
                        Column.newBuilder()
                                .setName("_fivetran_active")
                                .setType(DataType.BOOLEAN)
                ).build();
        String createTableQuery = generateCreateTableQuery(database, tempTableName, tempTable);
        String originalColumns = t.getColumnsList().stream()
                .map(c -> escapeIdentifier(c.getName()))
                .collect(Collectors.joining(", "));
        String populateDataQuery = String.format("INSERT INTO %s SELECT %s, CURRENT_TIMESTAMP(6) AS \"_fivetran_start\", TIMESTAMP '9999-12-31 23:59:59.999999' AS \"_fivetran_end\", 1 AS \"_fivetran_active\" FROM %s",
                escapeTable(database, tempTableName), originalColumns, escapeTable(database, table));
        String dropTableQuery = String.format("DROP TABLE %s", escapeTable(database, table));
        String renameTableQuery = String.format("RENAME TABLE %s TO %s", escapeTable(database, tempTableName), escapeTable(database, table));

        return Arrays.asList(
                new QueryWithCleanup(createTableQuery, null, null),
                new QueryWithCleanup(populateDataQuery, String.format("DROP TABLE %s", escapeTable(database, tempTableName)), null),
                new QueryWithCleanup(dropTableQuery, String.format("DROP TABLE %s", escapeTable(database, tempTableName)), null),
                new QueryWithCleanup(renameTableQuery, null,
                        String.format("Failed to migrate table %s to history mode. All data has been preserved in the temporary table %s. To avoid data loss, please rename %s back to %s.",
                                escapeTable(database, table),
                                escapeTable(database, tempTableName),
                                escapeTable(database, tempTableName),
                                escapeTable(database, table)))
        );
    }


    static List<QueryWithCleanup> generateMigrateSoftDeleteToHistory(Table t,
                                                                     String database,
                                                                     String table,
                                                                     String softDeleteColumn) {
        Logger.logMessage(Logger.LogLevel.INFO, String.format("In generateMigrateSoftDeleteToHistory: table=%s, softDeleteColumn=%s, database=%s", table, softDeleteColumn, database));
        // Teradata doesn't support adding PK columns, so the table needs to be recreated from scratch.
        List<Column> tempTableColumns = t.getColumnsList().stream()
                .filter(c -> !c.getName().equals(softDeleteColumn))
                .collect(Collectors.toList());
        tempTableColumns.add(
                Column.newBuilder()
                        .setName("_fivetran_start")
                        .setType(DataType.NAIVE_DATETIME)
                        .setPrimaryKey(true)
                        .build()
        );
        tempTableColumns.add(
                Column.newBuilder()
                        .setName("_fivetran_end")
                        .setType(DataType.NAIVE_DATETIME)
                        .build()
        );
        tempTableColumns.add(
                Column.newBuilder()
                        .setName("_fivetran_active")
                        .setType(DataType.BOOLEAN)
                        .build()
        );

        String tempTableName = getTempName(table);
        Table tempTable = Table.newBuilder()
                .setName(tempTableName)
                .addAllColumns(tempTableColumns)
                .build();
        String createTableQuery = generateCreateTableQuery(database, tempTableName, tempTable);
        String populateDataQuery = String.format(
                "INSERT INTO %s " +
                        "WITH _last_sync AS (SELECT MAX(_fivetran_synced) AS _last_sync FROM %s) " +
                        "SELECT %s, " +
                        "CASE WHEN %s = 1 THEN TIMESTAMP '1000-01-01 00:00:00.000000' " +
                        "     ELSE (SELECT _last_sync FROM _last_sync) END AS \"_fivetran_start\", " +
                        "CASE WHEN %s = 1 THEN TIMESTAMP '1000-01-01 00:00:00.000000' " +
                        "     ELSE TIMESTAMP '9999-12-31 23:59:59.999999' END AS \"_fivetran_end\", " +
                        "CASE WHEN %s = 1 THEN 0 ELSE 1 END AS \"_fivetran_active\" " +
                        "FROM %s",

                escapeTable(database, tempTableName),
                escapeTable(database, table),
                t.getColumnsList().stream()
                        .filter(c -> !c.getName().equals(softDeleteColumn))
                        .map(c -> escapeIdentifier(c.getName())).collect(Collectors.joining(", ")),
                escapeIdentifier(softDeleteColumn),
                escapeIdentifier(softDeleteColumn),
                escapeIdentifier(softDeleteColumn),
                escapeTable(database, table)
        );

        String dropTableQuery = String.format("DROP TABLE %s", escapeTable(database, table));
        String renameTableQuery = String.format("RENAME TABLE %s TO %s", escapeTable(database, tempTableName), escapeTable(database, table));

        return Arrays.asList(
                new QueryWithCleanup(createTableQuery, null, null),
                new QueryWithCleanup(populateDataQuery, String.format("DROP TABLE %s", escapeTable(database, tempTableName)), null),
                new QueryWithCleanup(dropTableQuery, String.format("DROP TABLE %s", escapeTable(database, tempTableName)), null),
                new QueryWithCleanup(renameTableQuery, null,
                        String.format("Failed to migrate table %s to history mode. All data has been preserved in the temporary table %s. To avoid data loss, please rename %s back to %s.",
                                escapeTable(database, table),
                                escapeTable(database, tempTableName),
                                escapeTable(database, tempTableName),
                                escapeTable(database, table)))
        );
    }

    static List<QueryWithCleanup> generateMigrateSoftDeleteToLive(String database,
                                                                  String table,
                                                                  String softDeleteColumn) {
        Logger.logMessage(Logger.LogLevel.INFO, String.format("In generateMigrateSoftDeleteToLive: table=%s, softDeleteColumn=%s, database=%s", table, softDeleteColumn, database));
        String deleteRows = String.format("DELETE FROM %s WHERE %s = 1",
                escapeTable(database, table),
                escapeIdentifier(softDeleteColumn)
        );
        String dropColumnQuery = String.format("ALTER TABLE %s DROP %s",
                escapeTable(database, table),
                escapeIdentifier(softDeleteColumn)
        );

        return Arrays.asList(new QueryWithCleanup(deleteRows, null, null),
                new QueryWithCleanup(dropColumnQuery, null, null));
    }

    static List<QueryWithCleanup> generateMigrateHistoryToSoftDelete(Table t,
                                                                     String database,
                                                                     String table,
                                                                     String softDeletedColumn) {
        Logger.logMessage(Logger.LogLevel.INFO, String.format("In generateMigrateHistoryToSoftDelete: table=%s, softDeletedColumn=%s, database=%s", table, softDeletedColumn, database));
        // Teradata doesn't support adding PK columns, so the table needs to be recreated from scratch.
        String tempTableName = getTempName(table);
        List<Column> tempTableColumns = t.getColumnsList().stream()
                .filter(c ->
                        !c.getName().equals("_fivetran_start") &&
                                !c.getName().equals("_fivetran_end") &&
                                !c.getName().equals("_fivetran_active")
                )
                .collect(Collectors.toList());
        tempTableColumns.add(Column.newBuilder()
                .setName(softDeletedColumn)
                .setType(DataType.BOOLEAN)
                .build()
        );

        Table tempTable = Table.newBuilder()
                .setName(tempTableName)
                .addAllColumns(tempTableColumns).build();

        String createTableQuery = generateCreateTableQuery(database, tempTableName, tempTable);
        String populateDataQuery;
        if (tempTableColumns.stream().noneMatch(Column::getPrimaryKey)) {
            populateDataQuery = String.format(
                    "INSERT INTO %s " +
                            "SELECT %s, " +
                            "CASE WHEN _fivetran_active = 1 THEN 0 ELSE 1 END AS %s " +
                            "FROM %s",
                    escapeTable(database, tempTableName),
                    tempTableColumns.stream().filter(c -> !c.getName().equals(softDeletedColumn))
                            .map(c -> escapeIdentifier(c.getName())).collect(Collectors.joining(", ")),
                    escapeIdentifier(softDeletedColumn),
                    escapeTable(database, table)
            );
        } else {
            populateDataQuery = String.format(
                    "INSERT INTO %s " +
                            "SELECT ranked.%s, " +
                            "CASE WHEN ranked._fivetran_active = 1 THEN 0 ELSE 1 END AS %s " +
                            "FROM ( " +
                            "  SELECT t.*, " +
                            "         ROW_NUMBER() OVER (PARTITION BY t.%s ORDER BY t._fivetran_start DESC) AS rn " +
                            "  FROM %s AS t " +
                            ") AS ranked " +
                            "WHERE ranked.rn = 1",
                    escapeTable(database, tempTableName),
                    tempTableColumns.stream().filter(c -> !c.getName().equals(softDeletedColumn))
                            .map(c -> escapeIdentifier(c.getName())).collect(Collectors.joining(", ")),
                    escapeIdentifier(softDeletedColumn),
                    tempTableColumns.stream().filter(Column::getPrimaryKey)
                            .map(c -> escapeIdentifier(c.getName())).collect(Collectors.joining(", ")),
                    escapeTable(database, table)
            );
        }
        String dropTableQuery = String.format("DROP TABLE %s", escapeTable(database, table));
        String renameTableQuery = String.format("RENAME TABLE %s TO %s", escapeTable(database, tempTableName), escapeTable(database, table));

        return Arrays.asList(
                new QueryWithCleanup(createTableQuery, null, null),
                new QueryWithCleanup(populateDataQuery, String.format("DROP TABLE %s", escapeTable(database, tempTableName)), null),
                new QueryWithCleanup(dropTableQuery, String.format("DROP TABLE %s", escapeTable(database, tempTableName)), null),
                new QueryWithCleanup(renameTableQuery, null,
                        String.format("Failed to migrate table %s to soft delete mode. All data has been preserved in the temporary table %s. To avoid data loss, please rename %s back to %s.",
                                escapeTable(database, table),
                                escapeTable(database, tempTableName),
                                escapeTable(database, tempTableName),
                                escapeTable(database, table)))
        );
    }

    static List<QueryWithCleanup> generateMigrateHistoryToLive(Table t,
                                                               String database,
                                                               String table,
                                                               Boolean keep_deleted_rows) {
        Logger.logMessage(Logger.LogLevel.INFO, String.format("In generateMigrateHistoryToLive: table=%s, keep_deleted_rows=%s, database=%s", table, keep_deleted_rows, database));
        // Teradata doesn't support adding PK columns, so the table needs to be recreated from scratch.
        String tempTableName = getTempName(table);
        Table tempTable = Table.newBuilder()
                .setName(tempTableName)
                .addAllColumns(
                        t.getColumnsList().stream()
                                .filter(c ->
                                        !c.getName().equals("_fivetran_start") &&
                                                !c.getName().equals("_fivetran_end") &&
                                                !c.getName().equals("_fivetran_active")
                                )
                                .collect(Collectors.toList())
                ).build();

        String createTableQuery = generateCreateTableQuery(database, tempTableName, tempTable);
        String populateDataQuery = String.format("INSERT INTO %s " +
                        "SELECT %s " +
                        "FROM %s" +
                        "%s",
                escapeTable(database, tempTableName),
                tempTable.getColumnsList().stream().map(c -> escapeIdentifier(c.getName())).collect(Collectors.joining(", ")),
                escapeTable(database, table),
                keep_deleted_rows ? "" : " WHERE _fivetran_active = 1"
        );
        String dropTableQuery = String.format("DROP TABLE %s", escapeTable(database, table));
        String renameTableQuery = String.format("RENAME TABLE %s TO %s", escapeTable(database, tempTableName), escapeTable(database, table));

        return Arrays.asList(
                new QueryWithCleanup(createTableQuery, null, null),
                new QueryWithCleanup(populateDataQuery, String.format("DROP TABLE %s", escapeTable(database, tempTableName)), null),
                new QueryWithCleanup(dropTableQuery, String.format("DROP TABLE %s", escapeTable(database, tempTableName)), null),
                new QueryWithCleanup(renameTableQuery, null,
                        String.format("Failed to migrate table %s to live mode. All data has been preserved in the temporary table %s. To avoid data loss, please rename %s back to %s.",
                                escapeTable(database, table),
                                escapeTable(database, tempTableName),
                                escapeTable(database, tempTableName),
                                escapeTable(database, table)))
        );
    }

    static List<QueryWithCleanup> generateMigrateCopyTableToHistoryMode(Table t,
                                                                        String database,
                                                                        String fromTable,
                                                                        String toTable,
                                                                        String softDeleteColumn) {
        Logger.logMessage(Logger.LogLevel.INFO, String.format("In generateMigrateCopyTableToHistoryMode: fromTable=%s, toTable=%s, softDeleteColumn=%s, database=%s", fromTable, toTable, softDeleteColumn, database));
        List<Column> newTableColumns = new ArrayList<>(t.getColumnsList());
        if (softDeleteColumn != null && !softDeleteColumn.isEmpty()) {
            newTableColumns = newTableColumns.stream()
                    .filter(c -> !c.getName().equals(softDeleteColumn))
                    .collect(Collectors.toList());
        }
        newTableColumns.add(
                Column.newBuilder()
                        .setName("_fivetran_start")
                        .setType(DataType.NAIVE_DATETIME)
                        .setPrimaryKey(true)
                        .build()
        );
        newTableColumns.add(
                Column.newBuilder()
                        .setName("_fivetran_end")
                        .setType(DataType.NAIVE_DATETIME)
                        .build()
        );
        newTableColumns.add(
                Column.newBuilder()
                        .setName("_fivetran_active")
                        .setType(DataType.BOOLEAN)
                        .build()
        );

        Table newTable = Table.newBuilder()
                .setName(toTable)
                .addAllColumns(newTableColumns)
                .build();

        String createTableQuery = generateCreateTableQuery(database, toTable, newTable);
        String populateDataQuery;
        if (softDeleteColumn == null || softDeleteColumn.isEmpty()) {
            String srcColumns = t.getColumnsList().stream()
                    .map(c -> "src." + escapeIdentifier(c.getName()))
                    .collect(Collectors.joining(", "));
            populateDataQuery = String.format(
                    "INSERT INTO %s " +
                            "SELECT %s, " +
                            "CURRENT_TIMESTAMP(6) AS \"%s\", " +
                            "TIMESTAMP '9999-12-31 23:59:59.999999' AS \"%s\", " +
                            "1 AS \"%s\" " +
                            "FROM %s AS src",
                    escapeTable(database, toTable),
                    srcColumns,
                    "_fivetran_start",
                    "_fivetran_end",
                    "_fivetran_active",
                    escapeTable(database, fromTable)
            );

        } else {
            populateDataQuery = String.format(
                    "INSERT INTO %s " +
                            "WITH _last_sync AS (SELECT MAX(_fivetran_synced) AS _last_sync FROM %s) " +
                            "SELECT %s, " +
                            "CASE WHEN %s = 1 THEN TIMESTAMP '1000-01-01 00:00:00.000000' " +
                            "     ELSE (SELECT _last_sync FROM _last_sync) END AS \"%s\", " +
                            "CASE WHEN %s = 1 THEN TIMESTAMP '1000-01-01 00:00:00.000000' " +
                            "     ELSE TIMESTAMP '9999-12-31 23:59:59.999999' END AS \"%s\", " +
                            "CASE WHEN %s = 1 THEN 0 ELSE 1 END AS \"%s\" " +
                            "FROM %s",
                    escapeTable(database, toTable),
                    escapeTable(database, fromTable),
                    // SELECT column list excluding the soft delete column
                    t.getColumnsList().stream()
                            .filter(c -> !c.getName().equals(softDeleteColumn))
                            .map(c -> escapeIdentifier(c.getName()))
                            .collect(Collectors.joining(", ")),
                    // soft delete column comparison
                    escapeIdentifier(softDeleteColumn),
                    "_fivetran_start",
                    escapeIdentifier(softDeleteColumn),
                    "_fivetran_end",
                    escapeIdentifier(softDeleteColumn),
                    "_fivetran_active",
                    escapeTable(database, fromTable)
            );
        }

        return Arrays.asList(
                new QueryWithCleanup(createTableQuery, null, null),
                new QueryWithCleanup(populateDataQuery, String.format("DROP TABLE %s", escapeTable(database, toTable)), null)
        );
    }

    static List<QueryWithCleanup> generateDropColumnInHistoryMode(DropColumnInHistoryMode migration, Table t, String database, String table) {
        Logger.logMessage(Logger.LogLevel.INFO, String.format("In generateDropColumnInHistoryMode: column=%s, table=%s, database=%s", migration.getColumn(), table, database));
        String column = migration.getColumn();
        String operationTimestamp = migration.getOperationTimestamp();

        QueryWithCleanup deleteQuery = new QueryWithCleanup(String.format("DELETE FROM %s WHERE _fivetran_start > ? AND _fivetran_active = 1",
                escapeTable(database, table)
        ), null, null)
                .addParameter(operationTimestamp, DataType.NAIVE_DATETIME);

        QueryWithCleanup insertQuery = new QueryWithCleanup(String.format("INSERT INTO %s (%s, %s, _fivetran_start) " +
                        "SELECT %s, NULL as %s, ? AS _fivetran_start " +
                        "FROM %s " +
                        "WHERE _fivetran_active = 1 AND %s IS NOT NULL AND _fivetran_start < ?",
                escapeTable(database, table),
                t.getColumnsList().stream()
                        .filter(c -> !c.getName().equals(column) && !c.getName().equals("_fivetran_start"))
                        .map(c -> escapeIdentifier(c.getName()))
                        .collect(Collectors.joining(", ")),
                escapeIdentifier(column),
                t.getColumnsList().stream()
                        .filter(c -> !c.getName().equals(column) && !c.getName().equals("_fivetran_start"))
                        .map(c -> escapeIdentifier(c.getName()))
                        .collect(Collectors.joining(", ")),
                escapeIdentifier(column),
                escapeTable(database, table),
                escapeIdentifier(column)
        ), null, null)
                .addParameter(operationTimestamp, DataType.NAIVE_DATETIME)
                .addParameter(operationTimestamp, DataType.NAIVE_DATETIME);

        // Handle rows where _fivetran_start equals operationTimestamp (simultaneous migration edge case)
        QueryWithCleanup updateEqualTimestampQuery = new QueryWithCleanup(String.format("UPDATE %s " +
                        "SET %s = NULL " +
                        "WHERE _fivetran_active = 1 AND %s IS NOT NULL AND _fivetran_start = ?",
                escapeTable(database, table),
                escapeIdentifier(column),
                escapeIdentifier(column)
        ), null, null)
                .addParameter(operationTimestamp, DataType.NAIVE_DATETIME);

        QueryWithCleanup updateQuery = new QueryWithCleanup(String.format("UPDATE %s " +
                        "SET _fivetran_end = (CAST(? AS TIMESTAMP(6)) - INTERVAL '0.000001' SECOND), _fivetran_active = 0 " +
                        "WHERE _fivetran_active =1 AND %s IS NOT NULL AND _fivetran_start < ?",
                escapeTable(database, table),
                escapeIdentifier(column)
        ), null, null);
        updateQuery.addParameter(operationTimestamp, DataType.NAIVE_DATETIME);
        updateQuery.addParameter(operationTimestamp, DataType.NAIVE_DATETIME);

        return Arrays.asList(deleteQuery, insertQuery, updateEqualTimestampQuery, updateQuery);
    }

    static List<QueryWithCleanup> generateAddColumnInHistoryMode(AddColumnInHistoryMode migration, Table t, String database, String table, boolean isEmptyTable) {
        Logger.logMessage(Logger.LogLevel.INFO, String.format("In generateAddColumnInHistoryMode: column=%s, table=%s, database=%s, isEmptyTable=%s", migration.getColumn(), table, database, isEmptyTable));
        String column = migration.getColumn();
        DataType columnType = migration.getColumnType();
        String defaultValue = migration.getDefaultValue();
        String operationTimestamp = migration.getOperationTimestamp();

        // Per Fivetran Partner SDK spec: if the column already exists, skip the ADD
        // (to avoid Teradata Error 3804) but still run the history-mode DML so
        // pre-existing active rows are closed and new current-state rows are inserted
        // with the default value.
        boolean columnAlreadyExists = t.getColumnsList().stream()
                .anyMatch(c -> c.getName().equals(column));

        QueryWithCleanup alterTableQuery = new QueryWithCleanup(
                String.format("ALTER TABLE %s ADD %s %s",
                        escapeTable(database, table),
                        escapeIdentifier(column),
                        mapDataTypes(columnType, null)
                ),
                null, null);

        if (isEmptyTable) {
            if (columnAlreadyExists) {
                Logger.logMessage(Logger.LogLevel.INFO,
                        String.format("Column %s already exists on empty %s; skipping ADD, nothing to update",
                                column, escapeTable(database, table)));
                return Collections.emptyList();
            }
            return Collections.singletonList(alterTableQuery);
        }

        // When the column already exists, we must not attempt to drop it on failure —
        // it wasn't added by us. DML rollback in the caller covers the history-mode
        // writes; no DDL rollback is needed in that path.
        String dropColumnCleanup = columnAlreadyExists
                ? null
                : String.format("ALTER TABLE %s DROP %s", escapeTable(database, table), escapeIdentifier(column));

        QueryWithCleanup insertQuery = new QueryWithCleanup(String.format("INSERT INTO %s (%s, %s, _fivetran_start) " +
                        "SELECT %s, CAST(? AS %s) AS %s, ? AS _fivetran_start " +
                        "FROM %s " +
                        "WHERE _fivetran_active = 1 " +
                        "AND _fivetran_start < ?",
                escapeTable(database, table),
                t.getColumnsList().stream()
                        .filter(c -> !c.getName().equals(column) && !c.getName().equals("_fivetran_start"))
                        .map(c -> escapeIdentifier(c.getName()))
                        .collect(Collectors.joining(", ")),
                escapeIdentifier(column),
                t.getColumnsList().stream()
                        .filter(c -> !c.getName().equals(column) && !c.getName().equals("_fivetran_start"))
                        .map(c -> escapeIdentifier(c.getName()))
                        .collect(Collectors.joining(", ")),
                mapDataTypes(columnType, null),
                escapeIdentifier(column),
                escapeTable(database, table)
        ), dropColumnCleanup, null)
                .addParameter(defaultValue, columnType)
                .addParameter(operationTimestamp, DataType.NAIVE_DATETIME)
                .addParameter(operationTimestamp, DataType.NAIVE_DATETIME);

        // Handle rows where _fivetran_start equals operationTimestamp (simultaneous migration edge case)
        QueryWithCleanup updateEqualTimestampQuery = new QueryWithCleanup(
                String.format(
                        "UPDATE %s SET %s = CAST(? AS %s) " +
                                "WHERE _fivetran_active = 1 " +
                                "AND _fivetran_start = ?",
                        escapeTable(database, table),
                        escapeIdentifier(column),
                        mapDataTypes(columnType, null)
                ),
                dropColumnCleanup,
                null
        );
        updateEqualTimestampQuery.addParameter(defaultValue, columnType);
        updateEqualTimestampQuery.addParameter(operationTimestamp, DataType.NAIVE_DATETIME);

        QueryWithCleanup updateQuery = new QueryWithCleanup(
                String.format(
                        "UPDATE %s " +
                                "SET _fivetran_end = " +
                                "(CAST(? AS TIMESTAMP(6)) - INTERVAL '0.000001' SECOND), " +
                                "_fivetran_active = 0 " +
                                "WHERE _fivetran_active = 1 " +
                                "AND _fivetran_start < ?",
                        escapeTable(database, table)
                ),
                dropColumnCleanup,
                null
        );
        updateQuery.addParameter(operationTimestamp, DataType.NAIVE_DATETIME);
        updateQuery.addParameter(operationTimestamp, DataType.NAIVE_DATETIME);

        if (columnAlreadyExists) {
            Logger.logMessage(Logger.LogLevel.INFO,
                    String.format("Column %s already exists on %s; skipping ADD, running history-mode DML only",
                            column, escapeTable(database, table)));
            return Arrays.asList(insertQuery, updateEqualTimestampQuery, updateQuery);
        }

        return Arrays.asList(alterTableQuery, insertQuery, updateEqualTimestampQuery, updateQuery);
    }

}
