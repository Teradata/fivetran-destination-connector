package com.teradata.fivetran.destination;

import com.teradata.fivetran.destination.warning_util.AlterTableWarningHandler;
import com.teradata.fivetran.destination.warning_util.DescribeTableWarningHandler;
import com.teradata.fivetran.destination.warning_util.MigrateWarningHandler;
import com.teradata.fivetran.destination.warning_util.WarningHandler;
import com.teradata.fivetran.destination.warning_util.WriteBatchWarningHandler;
import com.teradata.fivetran.destination.writers.*;
import fivetran_sdk.v2.*;
import io.grpc.stub.StreamObserver;

import java.sql.BatchUpdateException;
import java.sql.Connection;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;

/**
 * Implementation of the gRPC service for Teradata destination connector.
 */
public class TeradataDestinationServiceImpl extends DestinationConnectorGrpc.DestinationConnectorImplBase {

    /**
     * Handles the configuration form request.
     *
     * @param request The configuration form request.
     * @param responseObserver The response observer to send the response.
     */
    @Override
    public void configurationForm(ConfigurationFormRequest request, StreamObserver<ConfigurationFormResponse> responseObserver) {
        Logger.logMessage(Logger.LogLevel.INFO, "Fetching configuration form");
        responseObserver.onNext(getConfigurationForm());
        responseObserver.onCompleted();
    }

    /**
     * Generates the configuration form response.
     *
     * @return The configuration form response.
     */
    private ConfigurationFormResponse getConfigurationForm() {

        FormField host = FormField.newBuilder()
                .setName("host")
                .setLabel("Host")
                .setRequired(true)
                .setTextField(TextField.PlainText)
                .setPlaceholder("your_host_details")
                .build();

        // The Fivetran SDK validates field-name uniqueness across the whole flattened form,
        // and VisibilityCondition cannot match more than one value. A field shared by two
        // mutually exclusive conditional groups therefore needs a distinct name in each group.
        // TeradataConfiguration coalesces these back into a single user value.
        FormField td2User = FormField.newBuilder()
                .setRequired(true)
                .setName("td2user")
                .setLabel("User")
                .setTextField(TextField.PlainText)
                .setPlaceholder("user_name")
                .build();

        FormField ldapUser = FormField.newBuilder()
                .setRequired(true)
                .setName("ldapuser")
                .setLabel("User")
                .setTextField(TextField.PlainText)
                .setPlaceholder("user_name")
                .build();

        FormField td2Password = FormField.newBuilder()
                .setRequired(true)
                .setName("td2password")
                .setLabel("Password")
                .setTextField(TextField.Password)
                .setPlaceholder("your_password")
                .build();

        FormField ldapPassword = FormField.newBuilder()
                .setRequired(true)
                .setName("ldappassword")
                .setLabel("Password")
                .setTextField(TextField.Password)
                .setPlaceholder("your_password")
                .build();

        // ✅ Logon Mechanism — switched to DescriptiveDropDownFields
        FormField logmech = FormField.newBuilder()
                .setName("logmech")
                .setLabel("Logon Mechanism")
                .setRequired(true)
                .setDescriptiveDropdownFields(
                        DescriptiveDropDownFields.newBuilder()
                                .addDescriptiveDropdownField(
                                        DescriptiveDropDownField.newBuilder()
                                                .setLabel("TD2")
                                                .setValue("TD2")
                                                .setDescription("Authenticate using Teradata Method 2")
                                                .build()
                                )
                                .addDescriptiveDropdownField(
                                        DescriptiveDropDownField.newBuilder()
                                                .setLabel("LDAP")
                                                .setValue("LDAP")
                                                .setDescription("Authenticate using LDAP (directory-based)")
                                                .build()
                                )
                                .addDescriptiveDropdownField(
                                        DescriptiveDropDownField.newBuilder()
                                                .setLabel("BROWSER")
                                                .setValue("BROWSER")
                                                .setDescription("Authenticate using browser-based flow")
                                                .build()
                                )
                                .build()
                )
                .build();

        FormField TD2Logmech = FormField.newBuilder()
                .setName("logmech.td2")
                .setLabel("TD2 Credentials")
                .setConditionalFields(
                        ConditionalFields.newBuilder()
                                .setCondition(VisibilityCondition.newBuilder()
                                        .setConditionField("logmech")
                                        .setStringValue("TD2")
                                        .build()
                                )
                                .addAllFields(Arrays.asList(td2User, td2Password))
                                .build()
                ).build();

        FormField LDAPLogmech = FormField.newBuilder()
                .setName("logmech.ldap")
                .setLabel("LDAP Credentials")
                .setConditionalFields(
                        ConditionalFields.newBuilder()
                                .setCondition(VisibilityCondition.newBuilder()
                                        .setConditionField("logmech")
                                        .setStringValue("LDAP")
                                        .build()
                                )
                                .addAllFields(Arrays.asList(ldapUser, ldapPassword))
                                .build()
                ).build();

        FormField database = FormField.newBuilder()
                .setRequired(true)
                .setDescription("NOTE: Please make sure Database already exists")
                .setName("database")
                .setLabel("Database")
                .setTextField(TextField.PlainText)
                .setPlaceholder("your_database_name")
                .build();

        // ✅ Transaction Mode — switched to DescriptiveDropDownFields
        FormField tmode = FormField.newBuilder()
                .setName("tmode")
                .setLabel("Transaction Mode")
                .setRequired(true)
                .setDescriptiveDropdownFields(
                        DescriptiveDropDownFields.newBuilder()
                                .addDescriptiveDropdownField(
                                        DescriptiveDropDownField.newBuilder()
                                                .setLabel("ANSI")
                                                .setValue("ANSI")
                                                .setDescription("Use ANSI transaction semantics (recommended)")
                                                .build()
                                )
                                .addDescriptiveDropdownField(
                                        DescriptiveDropDownField.newBuilder()
                                                .setLabel("TERA")
                                                .setValue("TERA")
                                                .setDescription("Use legacy Teradata transaction semantics")
                                                .build()
                                )
                                .addDescriptiveDropdownField(
                                        DescriptiveDropDownField.newBuilder()
                                                .setLabel("DEFAULT")
                                                .setValue("DEFAULT")
                                                .setDescription("Use database-configured default (ANSI or TERA)")
                                                .build()
                                )
                                .build()
                )
                .build();

        FormField defaultVarcharSize = FormField.newBuilder()
                .setName("default.varchar.size")
                .setLabel("Default VARCHAR Size")
                .setRequired(false)
                .setDescription("Specifies the default size for VARCHAR columns.<br />" +
                        "For UNICODE character set, the maximum size is 32000 characters.<br />" +
                        "For LATIN character set, the maximum size is 64000 characters.<br />" +
                        "The default value is 256 characters.")
                .setTextField(TextField.PlainText)
                .build();

        // ✅ Varchar Character Set — switched to DescriptiveDropDownFields
        FormField varcharCharacterSet = FormField.newBuilder()
                .setName("varchar.character.set")
                .setLabel("Varchar column CHARACTER SET")
                .setRequired(false)
                .setDescriptiveDropdownFields(
                        DescriptiveDropDownFields.newBuilder()
                                .addDescriptiveDropdownField(
                                        DescriptiveDropDownField.newBuilder()
                                                .setLabel("LATIN")
                                                .setValue("LATIN")
                                                .setDescription("LATIN character set (max 64000)")
                                                .build()
                                )
                                .addDescriptiveDropdownField(
                                        DescriptiveDropDownField.newBuilder()
                                                .setLabel("UNICODE")
                                                .setValue("UNICODE")
                                                .setDescription("UNICODE character set (max 32000)")
                                                .build()
                                )
                                .build()
                )
                .build();

        FormField useFastLoad = FormField.newBuilder()
                .setName("use.fastload")
                .setLabel("Use FastLoad [BETA]")
                .setRequired(false)
                .setDescription(
                        "Specifies whether to use Teradata FastLoad for loading data into empty tables.<br />"
                                + "FastLoad provides high-speed loading but requires the target table to be empty.<br />"
                                + "Limitations:<br />"
                                + " * FastLoad does not support tables containing LOB (CLOB or BLOB) columns.<br />"
                                + " * It cannot be used for tables that already contain data.<br />"
                                + " * In FastLoad mode, all VARCHAR columns are created with a fixed length of 256.<br />"
                                + "   Dynamic resizing of VARCHAR columns is not supported because the table remains locked during loading.<br />"
                                + "   Actual VARCHAR column sizes are expected to be provided by the Fivetran API; however, this capability<br />"
                                + "   is not yet implemented by Fivetran.<br />"
                                + "If disabled, standard batch insert operations will be used instead.<br />"
                )
                .setDropdownField(DropdownField.newBuilder()
                        .addDropdownField("false")
                        .addDropdownField("true")
                )
                .build();

        // ✅ SSL Mode — switched to DescriptiveDropDownFields
        FormField sslMode = FormField.newBuilder()
                .setName("ssl.mode")
                .setLabel("SSL mode")
                .setRequired(false)
                .setDescriptiveDropdownFields(
                        DescriptiveDropDownFields.newBuilder()
                                .addDescriptiveDropdownField(
                                        DescriptiveDropDownField.newBuilder()
                                                .setLabel("DISABLE")
                                                .setValue("DISABLE")
                                                .setDescription("No TLS; use plain connections")
                                                .build()
                                )
                                .addDescriptiveDropdownField(
                                        DescriptiveDropDownField.newBuilder()
                                                .setLabel("ALLOW")
                                                .setValue("ALLOW")
                                                .setDescription("Use TLS only if required by server")
                                                .build()
                                )
                                .addDescriptiveDropdownField( // if your generated class name is strictly addDescriptiveDropdownField, use that
                                        DescriptiveDropDownField.newBuilder()
                                                .setLabel("PREFER")
                                                .setValue("PREFER")
                                                .setDescription("Prefer TLS, fall back to non-TLS if unavailable")
                                                .build()
                                )
                                .addDescriptiveDropdownField(
                                        DescriptiveDropDownField.newBuilder()
                                                .setLabel("REQUIRE")
                                                .setValue("REQUIRE")
                                                .setDescription("Always require TLS")
                                                .build()
                                )
                                .addDescriptiveDropdownField(
                                        DescriptiveDropDownField.newBuilder()
                                                .setLabel("VERIFY-CA")
                                                .setValue("VERIFY-CA")
                                                .setDescription("Require TLS and verify CA trust")
                                                .build()
                                )
                                .addDescriptiveDropdownField(
                                        DescriptiveDropDownField.newBuilder()
                                                .setLabel("VERIFY-FULL")
                                                .setValue("VERIFY-FULL")
                                                .setDescription("Require TLS, verify CA trust and hostname")
                                                .build()
                                )
                                .build()
                )
                .build();

        // Split per VERIFY-CA / VERIFY-FULL branch so each name is unique in the flattened
        // form; TeradataConfiguration coalesces them back into a single ssl.crc value.
        DescriptiveDropDownFields sslCrcOptions = DescriptiveDropDownFields.newBuilder()
                .addDescriptiveDropdownField(
                        DescriptiveDropDownField.newBuilder()
                                .setLabel("ALLOW")
                                .setValue("ALLOW")
                                .setDescription("Performs CRC for SSLMODE or OIDC_SSLMODE VERIFY-CA and VERIFY-FULL, and provides soft fail CRC for VERIFY-CA and VERIFY-FULL to ignore CRC communication failures. (Default)")
                                .build()
                )
                .addDescriptiveDropdownField(
                        DescriptiveDropDownField.newBuilder()
                                .setLabel("PREFER")
                                .setValue("PREFER")
                                .setDescription("Performs CRC for all HTTPS connections, and provides soft fail CRC for VERIFY-CA and VERIFY-FULL to ignore CRC communication failures.")
                                .build()
                )
                .addDescriptiveDropdownField(
                        DescriptiveDropDownField.newBuilder()
                                .setLabel("REQUIRE")
                                .setValue("REQUIRE")
                                .setDescription("Performs CRC for all HTTPS connections, and requires CRC for VERIFY-CA and VERIFY-FULL.")
                                .build()
                ).build();

        String sslCrcDescription = "Controls TLS certificate revocation checking (CRC) for HTTPS/TLS connections.";

        FormField sslCrcVerifyCa = FormField.newBuilder()
                .setName("ssl.crc.verify.ca")
                .setLabel("SSLCRC")
                .setRequired(false)
                .setDescriptiveDropdownFields(sslCrcOptions)
                .setDescription(sslCrcDescription)
                .build();

        FormField sslCrcVerifyFull = FormField.newBuilder()
                .setName("ssl.crc.verify.full")
                .setLabel("SSLCRC")
                .setRequired(false)
                .setDescriptiveDropdownFields(sslCrcOptions)
                .setDescription(sslCrcDescription)
                .build();


        String serverCertDescription =
                "Upload the server's certificate file.<br />" +
                        "Supported formats: PEM (.pem), Text (.txt), and Certificate (.crt) files.<br />" +
                        "The file must contain Certificate Authority (CA) certificates.<br />" +
                        "Please upload the raw certificate file directly — no base64url encoding is required.<br />";

        UploadField serverCertUpload = UploadField.newBuilder()
                .setMaxFileSizeBytes(1048576) // 1 MB
                .addAllAllowedFileType(Arrays.asList(".txt", ".pem", ".crt"))
                .build();

        // Split per branch for the same reason as ssl.crc; both remain required within
        // their own branch so VERIFY-CA / VERIFY-FULL still mandate a certificate.
        FormField serverCertVerifyCa = FormField.newBuilder()
                .setName("ssl.server.cert.verify.ca")
                .setLabel("SSL Server's Certificate").setRequired(true)
                .setDescription(serverCertDescription)
                .setUploadField(serverCertUpload)
                .build();

        FormField serverCertVerifyFull = FormField.newBuilder()
                .setName("ssl.server.cert.verify.full")
                .setLabel("SSL Server's Certificate").setRequired(true)
                .setDescription(serverCertDescription)
                .setUploadField(serverCertUpload)
                .build();



        FormField sslVerifyCa = FormField.newBuilder()
                .setName("ssl.verify.ca")
                .setLabel("VERIFY-CA Settings")
                .setConditionalFields(
                        ConditionalFields.newBuilder()
                                .setCondition(VisibilityCondition.newBuilder()
                                        .setConditionField("ssl.mode")
                                        .setStringValue("VERIFY-CA")
                                        .build()
                                )
                                .addAllFields(
                                        Collections.singletonList(serverCertVerifyCa))
                                .addAllFields(
                                        Collections.singletonList(sslCrcVerifyCa))
                                .build())
                .build();

        FormField sslVerifyFull = FormField.newBuilder()
                .setName("ssl.verify.full")
                .setLabel("VERIFY-FULL Settings")
                .setConditionalFields(
                        ConditionalFields.newBuilder()
                                .setCondition(VisibilityCondition.newBuilder()
                                        .setConditionField("ssl.mode")
                                        .setStringValue("VERIFY-FULL")
                                        .build()
                                )
                                .addAllFields(
                                        Collections.singletonList(serverCertVerifyFull))
                                .addAllFields(
                                        Collections.singletonList(sslCrcVerifyFull))
                                .build())
                .build();

        FormField driverParameters = FormField.newBuilder()
                .setName("driver.parameters")
                .setLabel("Driver Parameters")
                .setRequired(false)
                .setDescription(
                        "Additional JDBC parameters to use with connection string to Teradata Vantage.<br />" +
                                "Format: 'param1=value1,param2=value2, ...'.<br />" +
                                "The supported parameters are available in the https://teradata-docs.s3.amazonaws.com/doc/connectivity/jdbc/reference/current/frameset.html<br />" +
                                "Parameters that are set by other fields on this form, or that read files or carry credentials (for example LOGMECH, USER, PASSWORD, TMODE, SSLMODE, ELICIT_FILE_PATH, CODE_APPEND_FILE, SSLCA, SSLTRUSTSTORE), are not accepted."
                )
                .setTextField(TextField.PlainText)
                .setPlaceholder("your_driver_parameters")
                .build();

        FormField BatchSize = FormField.newBuilder()
                .setName("batch.size")
                .setLabel("Batch Size")
                .setRequired(false)
                .setDescription("Maximum number of rows that will be changed by a query. Default is 10000")
                .setTextField(TextField.PlainText)
                .setPlaceholder("your_batch_size")
                .build();

        FormField queryBand = FormField.newBuilder()
                .setName("query.band")
                .setLabel("Query Band")
                .setRequired(false)
                .setDescription("Specify the Query Band string to be set in key-value pairs. <br />" +
                        "Query Band is used for telemetry purposes<br />" +
                        "Format for query band is \"key=value;key2=value2;\"<br />" +
                        "Default would be \"org=teradata-internal-telem;appname=fivetran;\"")
                .setTextField(TextField.PlainText)
                .setPlaceholder("your_query_band")
                .build();

        return ConfigurationFormResponse.newBuilder()
                .setSchemaSelectionSupported(true)
                .setTableSelectionSupported(true)
                .addAllFields(Arrays.asList(
                        host, logmech, TD2Logmech, LDAPLogmech, database, tmode,
                        varcharCharacterSet, defaultVarcharSize, useFastLoad, sslMode, sslVerifyCa,
                        sslVerifyFull, driverParameters, BatchSize, queryBand
                ))
                .addAllTests(Arrays.asList(
                        ConfigurationTest.newBuilder().setName("connect").setLabel("Tests connection").build()
                ))
                .build();
    }

    @Override
    public void capabilities(CapabilitiesRequest request,
                             StreamObserver<CapabilitiesResponse> responseObserver) {
        responseObserver.onNext(CapabilitiesResponse
                .newBuilder()
                .setBatchFileFormat(BatchFileFormat.CSV)
                .build());
        responseObserver.onCompleted();
    }

    /**
     * Handles the test request.
     *
     * @param request The test request.
     * @param responseObserver The response observer to send the response.
     */
    @Override
    public void test(TestRequest request, StreamObserver<TestResponse> responseObserver) {
        String testName = request.getName();

        if ("connect".equals(testName)) {
            TeradataConfiguration configuration = new TeradataConfiguration(request.getConfigurationMap());
            if (TeradataConfiguration.varcharCharacterSet().equals("UNICODE") &&
                    TeradataConfiguration.defaultVarcharSize() > 32000) {
                String errorMessage = "Default VARCHAR size cannot be greater than 32000 for UNICODE character set";
                Logger.logMessage(Logger.LogLevel.SEVERE, errorMessage);
                responseObserver.onNext(TestResponse.newBuilder().setSuccess(false).setFailure(errorMessage).build());
            } else if (TeradataConfiguration.varcharCharacterSet().equals("LATIN") &&
                    TeradataConfiguration.defaultVarcharSize() > 64000) {
                String errorMessage = "Default VARCHAR size cannot be greater than 64000 for LATIN character set";
                Logger.logMessage(Logger.LogLevel.SEVERE, errorMessage);
                responseObserver.onNext(TestResponse.newBuilder().setSuccess(false).setFailure(errorMessage).build());
            } else {
                try (Connection conn = TeradataJDBCUtil.createConnection(configuration);
                     Statement stmt = conn.createStatement()) {
                    stmt.execute("SELECT 1");
                    responseObserver.onNext(TestResponse.newBuilder().setSuccess(true).build());
                } catch (Exception e) {
                    Logger.logMessage(Logger.LogLevel.SEVERE, String.format("Test failed with exception %s", e.getMessage()));
                    responseObserver.onNext(TestResponse.newBuilder().setSuccess(false).setFailure(e.getMessage()).build());
                }
            }
            responseObserver.onCompleted();
        }
    }

    /**
     * Handles the describe table request.
     *
     * @param request The describe table request.
     * @param responseObserver The response observer to send the response.
     */
    @Override
    public void describeTable(DescribeTableRequest request, StreamObserver<DescribeTableResponse> responseObserver) {
        Logger.logMessage(Logger.LogLevel.INFO,"########################describeTable##############################################################");
        TeradataConfiguration conf = new TeradataConfiguration(request.getConfigurationMap());
        String database = TeradataJDBCUtil.getDatabaseName(conf, request.getSchemaName());
        String table = TeradataJDBCUtil.getTableName(request.getSchemaName(), request.getTableName());

        Logger.logMessage(Logger.LogLevel.INFO, String.format("Database: %s, Table: %s", database, table));

        try {
            Table t = TeradataJDBCUtil.getTable(conf, database, table, request.getTableName(), new DescribeTableWarningHandler(responseObserver));
            Logger.logMessage(Logger.LogLevel.INFO, String.format("Table %s exists", TeradataJDBCUtil.escapeTable(database, table)));
            Logger.logMessage(Logger.LogLevel.INFO, String.format("Table %s description: %s", TeradataJDBCUtil.escapeTable(database, table), t));
            DescribeTableResponse response = DescribeTableResponse.newBuilder().setTable(t).build();
            responseObserver.onNext(response);
        } catch (Exception e) {
            if (e instanceof TableNotExistException || e.getCause() instanceof TableNotExistException) {
                Logger.logMessage(Logger.LogLevel.WARNING, String.format("Table %s doesn't exist", TeradataJDBCUtil.escapeTable(database, table)));
                DescribeTableResponse response =
                        DescribeTableResponse.newBuilder().setNotFound(true).build();
                responseObserver.onNext(response);
            } else {
                Logger.logMessage(Logger.LogLevel.SEVERE, String.format("DescribeTable failed for %s with exception %s",
                        TeradataJDBCUtil.escapeTable(database, table), e.getMessage()));
                responseObserver.onNext(DescribeTableResponse.newBuilder()
                        .setWarning(Warning.newBuilder().setMessage("describeTable :: Table: " + TeradataJDBCUtil.escapeTable(database, table) + ", Error: " + e.getMessage()).build())
                        .build());
            }
        }
        responseObserver.onCompleted();
    }

    /**
     * Handles the create table request.
     *
     * @param request The create table request.
     * @param responseObserver The response observer to send the response.
     */
    @Override
    public void createTable(CreateTableRequest request, StreamObserver<CreateTableResponse> responseObserver) {
        Logger.logMessage(Logger.LogLevel.INFO,"#########################createTable#############################################################");
        TeradataConfiguration conf = new TeradataConfiguration(request.getConfigurationMap());
        String query = "";
        try (Connection conn = TeradataJDBCUtil.createConnection(conf);
             Statement stmt = conn.createStatement()) {
            query = TeradataJDBCUtil.generateCreateTableQuery(conf, stmt, request);
            if(query == null) {
                throw new Exception("Table or Database is empty");
            }
            Logger.logMessage(Logger.LogLevel.INFO, String.format("Executing SQL:\n %s", query));
            stmt.execute(query);

            responseObserver.onNext(CreateTableResponse.newBuilder().setSuccess(true).build());
        } catch (Exception e) {
            Logger.logMessage(Logger.LogLevel.SEVERE, String.format("CreateTable failed with exception %s", e.getMessage()));
            responseObserver.onNext(CreateTableResponse.newBuilder()
                    .setTask(Task.newBuilder().setMessage("createTable :: Table: "
                            + TeradataJDBCUtil.escapeTable(conf.database(), request.getTable().getName())
                            + ", SQL: " + query.replace("\n", " ")
                            + ", Error: " + e.getMessage()).build())
                    .build());
        }
        responseObserver.onCompleted();
    }

    /**
     * Handles the alter table request.
     *
     * @param request The alter table request.
     * @param responseObserver The response observer to send the response.
     */
    @Override
    public void alterTable(AlterTableRequest request,
                           StreamObserver<AlterTableResponse> responseObserver) {
        Logger.logMessage(Logger.LogLevel.INFO,"#########################alterTable#############################################################");
        TeradataConfiguration conf = new TeradataConfiguration(request.getConfigurationMap());
        String query = "";
        try (Connection conn = TeradataJDBCUtil.createConnection(conf);
             Statement stmt = conn.createStatement()) {
            // ANSI mode requires explicit COMMIT after DDL, so commit per query
            // and ensure cleanup queries on failure are also committed.
            conn.setAutoCommit(false);

            WarningHandler wh = new AlterTableWarningHandler(responseObserver);
            List<TeradataJDBCUtil.QueryWithCleanup> queries = TeradataJDBCUtil.generateAlterTableQuery(request, wh);
            if (queries != null && !queries.isEmpty()) {
                for (TeradataJDBCUtil.QueryWithCleanup queryWithCleanup : queries) {
                    try {
                        query = queryWithCleanup.getQuery();
                        Logger.logMessage(Logger.LogLevel.INFO, String.format("Executing SQL:\n %s", query));
                        stmt.execute(query);
                        conn.commit();
                    } catch (SQLException e) {
                        try {
                            conn.rollback();
                        } catch (SQLException rollbackEx) {
                            e.addSuppressed(rollbackEx);
                        }

                        // Perform cleanup if query execution fails
                        String cleanupQuery = queryWithCleanup.getCleanupQuery();
                        if (cleanupQuery != null) {
                            try (Statement cleanupStmt = conn.createStatement()) {
                                Logger.logMessage(Logger.LogLevel.INFO, String.format("Executing cleanup SQL:\n %s", cleanupQuery));
                                cleanupStmt.execute(cleanupQuery);
                                conn.commit();
                            }
                        }

                        String warning = queryWithCleanup.getWarningMessage();

                        if (warning != null) {
                            wh.handle(warning);
                        }

                        throw e;
                    }
                }
            }

            responseObserver.onNext(AlterTableResponse.newBuilder().setSuccess(true).build());
            responseObserver.onCompleted();
        } catch (Exception e) {
            Logger.logMessage(Logger.LogLevel.SEVERE, String.format("AlterTable failed with exception %s", e.getMessage()));
            responseObserver.onNext(AlterTableResponse.newBuilder()
                    .setTask(Task.newBuilder()
                            .setMessage("alterTable :: Table: "
                                    + TeradataJDBCUtil.escapeTable(conf.database(), request.getTable().getName())
                                    + ", SQL: " + query
                                    + ", Error: " + e.getMessage()).build())
                    .build());
            responseObserver.onCompleted();
        }
    }

    @Override
    public void migrate(MigrateRequest request, StreamObserver<MigrateResponse> responseObserver) {
        Logger.logMessage(Logger.LogLevel.INFO, "Migrate request received");
        TeradataConfiguration conf = new TeradataConfiguration(request.getConfigurationMap());
        try (Connection conn = TeradataJDBCUtil.createConnection(conf)) {
            // ANSI mode requires COMMIT after DDL before any DML can execute,
            // so we commit after each query rather than batching into one transaction.
            conn.setAutoCommit(false);

            WarningHandler wh = new MigrateWarningHandler(responseObserver);
            List<TeradataJDBCUtil.QueryWithCleanup> queries = TeradataJDBCUtil.generateMigrateQueries(request, wh);
            if (queries != null && !queries.isEmpty()) {
                for (TeradataJDBCUtil.QueryWithCleanup queryWithCleanup : queries) {
                    try {
                        Logger.logMessage(Logger.LogLevel.INFO, String.format("Executing SQL:\n %s", queryWithCleanup.getQuery()));
                        queryWithCleanup.execute(conn);
                        conn.commit();
                    } catch (SQLException e) {
                        try {
                            conn.rollback();
                        } catch (SQLException rollbackEx) {
                            e.addSuppressed(rollbackEx);
                        }

                        // Perform cleanup if query execution fails
                        String cleanupQuery = queryWithCleanup.getCleanupQuery();
                        if (cleanupQuery != null) {
                            try (Statement cleanupStmt = conn.createStatement()) {
                                Logger.logMessage(Logger.LogLevel.INFO, String.format("Executing cleanup SQL:\n %s", cleanupQuery));
                                cleanupStmt.execute(cleanupQuery);
                                conn.commit();
                            }
                        }

                        String warning = queryWithCleanup.getWarningMessage();
                        if (warning != null) {
                            wh.handle(warning);
                        }

                        throw e;
                    }
                }
            }

            responseObserver.onNext(MigrateResponse.newBuilder().setSuccess(true).build());
            responseObserver.onCompleted();
        } catch (Exception e) {
            String database = TeradataJDBCUtil.getDatabaseName(conf, request.getDetails().getSchema());
            String table = TeradataJDBCUtil.getTableName(request.getDetails().getSchema(),
                    request.getDetails().getTable());
            Logger.logMessage(Logger.LogLevel.WARNING, String.format("Migrate failed for %s with exception %s",
                    TeradataJDBCUtil.escapeTable(database, table), e));

            responseObserver.onNext(MigrateResponse.newBuilder()
                    .setTask(Task.newBuilder()
                            .setMessage(e.getMessage()).build())
                    .build());
            responseObserver.onCompleted();
        }
    }

    /**
     * Handles the truncate table request.
     *
     * @param request The truncate table request.
     * @param responseObserver The response observer to send the response.
     */
    @Override
    public void truncate(TruncateRequest request,
                         StreamObserver<TruncateResponse> responseObserver) {
        Logger.logMessage(Logger.LogLevel.INFO,"#########################truncate#############################################################");
        TeradataConfiguration conf = new TeradataConfiguration(request.getConfigurationMap());
        String database = TeradataJDBCUtil.getDatabaseName(conf, request.getSchemaName());
        String table = TeradataJDBCUtil.getTableName(request.getSchemaName(), request.getTableName());
        String query = "";
        try (Connection conn = TeradataJDBCUtil.createConnection(conf);
             Statement stmt = conn.createStatement()) {
            if (!TeradataJDBCUtil.checkTableExists(stmt, database, table)) {
                Logger.logMessage(Logger.LogLevel.WARNING, String.format("Table %s doesn't exist", TeradataJDBCUtil.escapeTable(database, table)));
                responseObserver.onNext(TruncateResponse.newBuilder().setSuccess(true).build());
                responseObserver.onCompleted();
                return;
            }
            // The column is TIMESTAMP(6) and the delete uses a strict '<', so round the cutoff UP to the next
            // microsecond (carrying into seconds). Rounding down would keep rows that precede the requested cutoff.
            long cutoffSeconds = request.getUtcDeleteBefore().getSeconds();
            long cutoffMicros = (request.getUtcDeleteBefore().getNanos() + 999L) / 1000L;
            if (cutoffMicros == 1_000_000L) {
                cutoffSeconds += 1;
                cutoffMicros = 0;
            }
            String queryNanosToTimestamp = String.format("SELECT TO_TIMESTAMP(CAST('%d' AS BIGINT)) + INTERVAL '0.%06d' SECOND",
                    cutoffSeconds, cutoffMicros);
            stmt.execute(queryNanosToTimestamp);
            String utcDeleteBefore = TeradataJDBCUtil.getSingleValue(stmt.getResultSet());


            query = TeradataJDBCUtil.generateTruncateTableQuery(database, table, request, utcDeleteBefore);
            Logger.logMessage(Logger.LogLevel.INFO,String.format("Executing SQL:\n %s", query));
            stmt.execute(query);

            responseObserver.onNext(TruncateResponse.newBuilder().setSuccess(true).build());
            responseObserver.onCompleted();
        } catch (Exception e) {
            Logger.logMessage(Logger.LogLevel.SEVERE, String.format("TruncateTable failed for %s with exception %s",
                    TeradataJDBCUtil.escapeTable(database, table), e.getMessage()));
            responseObserver.onNext(TruncateResponse.newBuilder()
                    .setTask(Task.newBuilder()
                            .setMessage("truncate :: Table: " +
                                    TeradataJDBCUtil.escapeTable(conf.database(), request.getTableName())
                                    + ", SQL: " + query.replace("\n", " ")
                                    + ", Error: " + e.getMessage()).build())
                    .build());
            responseObserver.onCompleted();
        }
    }

    /**
     * Handles the write batch request.
     *
     * @param request The write batch request.
     * @param responseObserver The response observer to send the response.
     */
    @Override
    public void writeBatch(WriteBatchRequest request,
                           StreamObserver<WriteBatchResponse> responseObserver) {
        Logger.logMessage(Logger.LogLevel.INFO,"#########################writeBatch#############################################################");
        TeradataConfiguration conf = new TeradataConfiguration(request.getConfigurationMap());
        String database = TeradataJDBCUtil.getDatabaseName(conf, request.getSchemaName());
        String table = TeradataJDBCUtil.getTableName(request.getSchemaName(), request.getTable().getName());
        LoadDataWriter w = null;
        FastLoadDataWriter fw = null;
        try (Connection conn = TeradataJDBCUtil.createConnection(conf)) {
            if (request.getTable().getColumnsList().stream()
                    .noneMatch(column -> column.getPrimaryKey())) {
                throw new Exception("No primary key found");
            }

            setTimeZoneToUTCIfNeeded(conn);

            Logger.logMessage(Logger.LogLevel.INFO, "********************************In LoadDataWriter**********************************");
            Logger.logMessage(Logger.LogLevel.INFO, "Start: Timestamp: " + System.currentTimeMillis());
            Logger.logMessage(Logger.LogLevel.INFO, "No. of files to be written: " + request.getReplaceFilesList().size());

            if (conf.useFastLoad()) {
                fw = new FastLoadDataWriter(conf, conn, database, table, request.getTable().getColumnsList(),
                        request.getFileParams(), request.getKeysMap(), conf.batchSize());
                fw.writeData(request.getReplaceFilesList());
                if (!request.getReplaceFilesList().isEmpty()) {
                    fw.deleteInsert();
                    fw.dropTempTable();
                    fw.dropErrorTables();
                }
            } else {
                w = new LoadDataWriter(conn, database, table, request.getTable().getColumnsList(),
                        request.getFileParams(), request.getKeysMap(), conf.batchSize(),
                        new WriteBatchWarningHandler(responseObserver));
                for (String file : request.getReplaceFilesList()) {
                    w.write(file);
                }
                if (!request.getReplaceFilesList().isEmpty()) {
                    w.deleteInsert();
                    w.dropTempTable();
                }
            }

            Logger.logMessage(Logger.LogLevel.INFO, "********************************In UpdateWriter**********************************");
            UpdateWriter u =
                    new UpdateWriter(conn, database, table, request.getTable().getColumnsList(),
                            request.getFileParams(), request.getKeysMap(), conf.batchSize());
            Logger.logMessage(Logger.LogLevel.INFO, "No. of files to be updated: " + request.getUpdateFilesList().size());
            for (String file : request.getUpdateFilesList()) {
                u.write(file);
            }
            Logger.logMessage(Logger.LogLevel.INFO, "********************************In DeleteWriter**********************************");
            DeleteWriter d =
                    new DeleteWriter(conn, database, table, request.getTable().getColumnsList(),
                            request.getFileParams(), request.getKeysMap(), conf.batchSize());
            Logger.logMessage(Logger.LogLevel.INFO, "No. of files to be deleted: " + request.getDeleteFilesList().size());
            for (String file : request.getDeleteFilesList()) {
                d.write(file);
            }

            responseObserver.onNext(WriteBatchResponse.newBuilder().setSuccess(true).build());
            responseObserver.onCompleted();
            Logger.logMessage(Logger.LogLevel.INFO, "End: Timestamp: " + System.currentTimeMillis());
        } catch (BatchUpdateException bue) {
            String actualError = "";
            if (bue.getNextException() != null) {
                Exception nextException = bue.getNextException();
                actualError = nextException.getMessage();
            } else {
                actualError = bue.getMessage();
            }
            Logger.logMessage(Logger.LogLevel.SEVERE, String.format("WriteBatch failed with exception %s", actualError));
            responseObserver.onNext(WriteBatchResponse.newBuilder()
                    .setTask(Task.newBuilder()
                            .setMessage("writeBatch :: Table: " + TeradataJDBCUtil.escapeTable(database, table) + ", Error: " + actualError).build())
                    .build());
            responseObserver.onCompleted();
        } catch (Exception e) {
            Logger.logMessage(Logger.LogLevel.SEVERE, String.format("WriteBatch failed for %s with exception %s",
                    TeradataJDBCUtil.escapeTable(database, table), e.getMessage()));
            responseObserver.onNext(WriteBatchResponse.newBuilder()
                    .setTask(Task.newBuilder()
                            .setMessage("writeBatch :: Table: " + TeradataJDBCUtil.escapeTable(database, table) + ", Error: " + e.getMessage()).build())
                    .build());
            responseObserver.onCompleted();
        } finally {
            if (w != null && !request.getReplaceFilesList().isEmpty()) {
                w.dropTempTable();
            }
            if (conf.useFastLoad() && fw != null && !request.getReplaceFilesList().isEmpty()) {
                fw.dropTempTable();
                fw.dropErrorTables();
            }
        }
    }

    @Override
    public void writeHistoryBatch(WriteHistoryBatchRequest request,
                                  StreamObserver<WriteBatchResponse> responseObserver) {
        Logger.logMessage(Logger.LogLevel.INFO,"#########################writeHistoryBatch#############################################################");
        TeradataConfiguration conf = new TeradataConfiguration(request.getConfigurationMap());
        String database = TeradataJDBCUtil.getDatabaseName(conf, request.getSchemaName());
        String table = TeradataJDBCUtil.getTableName(request.getSchemaName(), request.getTable().getName());
        LoadDataWriter w = null;
        FastLoadDataWriter fw = null;
        try (Connection conn = TeradataJDBCUtil.createConnection(conf);) {
            if (request.getTable().getColumnsList().stream()
                    .noneMatch(Column::getPrimaryKey)) {
                throw new Exception("No primary key found");
            }

            setTimeZoneToUTCIfNeeded(conn);

            // _fivetran_earliest is a transient marker that may appear in
            // history-mode batch-file headers and request column lists (not just
            // the earliest-start file — see the end-to-end update-file regression
            // in UpdateHistoryWriterTest). It is never materialized as a physical
            // destination column (see TeradataJDBCUtil DDL generation), so it
            // must be excluded here too — otherwise writers that build explicit
            // column lists from the full request column set (e.g.
            // UpdateHistoryWriter#insertNewRow) would reference a column that
            // does not exist on the table and fail.
            List<Column> historyColumns = TeradataJDBCUtil.withoutEarliestColumn(request.getTable().getColumnsList());

            Logger.logMessage(Logger.LogLevel.INFO,"********************************In EarliestStartHistoryWriter**********************************");
            EarliestStartHistoryWriter e = new EarliestStartHistoryWriter(conn, database, table, historyColumns,
                    request.getFileParams(), request.getKeysMap(), conf.batchSize());
            Logger.logMessage(Logger.LogLevel.INFO, "No. of files to be written with earliest start: " + request.getEarliestStartFilesList().size());
            for (String file : request.getEarliestStartFilesList()) {
                e.write(file);
            }
            Logger.logMessage(Logger.LogLevel.INFO, "********************************In UpdateHistoryWriter**********************************");
            UpdateHistoryWriter u = new UpdateHistoryWriter(conn, database, table, historyColumns,
                    request.getFileParams(), request.getKeysMap(), conf.batchSize());
            Logger.logMessage(Logger.LogLevel.INFO, "No. of files to be updated with history: " + request.getUpdateFilesList().size());
            for (String file : request.getUpdateFilesList()) {
                u.write(file);
            }
            Logger.logMessage(Logger.LogLevel.INFO, "********************************In LoadDataWriter**********************************");
            if (conf.useFastLoad()) {
                fw = new FastLoadDataWriter(conf, conn, database, table, historyColumns,
                        request.getFileParams(), request.getKeysMap(), conf.batchSize());
                fw.writeData(request.getReplaceFilesList());
                if (!request.getReplaceFilesList().isEmpty()) {
                    fw.deleteInsert();
                    fw.dropTempTable();
                    fw.dropErrorTables();
                }
            } else {
                w = new LoadDataWriter(conn, database, table, historyColumns,
                        request.getFileParams(), request.getKeysMap(), conf.batchSize(),
                        new WriteBatchWarningHandler(responseObserver));
                for (String file : request.getReplaceFilesList()) {
                    w.write(file);
                }
                if (!request.getReplaceFilesList().isEmpty()) {
                    w.deleteInsert();
                    w.dropTempTable();
                }
            }
            Logger.logMessage(Logger.LogLevel.INFO, "********************************In DeleteHistoryWriter**********************************");
            DeleteHistoryWriter d = new DeleteHistoryWriter(conn, database, table, historyColumns,
                    request.getFileParams(), request.getKeysMap(), conf.batchSize());
            Logger.logMessage(Logger.LogLevel.INFO, "No. of files to be deleted with history: " + request.getDeleteFilesList().size());
            for (String file : request.getDeleteFilesList()) {
                d.write(file);
            }

            responseObserver.onNext(WriteBatchResponse.newBuilder().setSuccess(true).build());
            responseObserver.onCompleted();
        }
        catch (BatchUpdateException bue) {
            String actualMessage = "";
            if (bue.getNextException() != null) {
                Exception nextException = bue.getNextException();
                actualMessage = nextException.getMessage();
            } else {
                actualMessage = bue.getMessage();
            }
            Logger.logMessage(Logger.LogLevel.SEVERE, String.format("writeHistoryBatch failed with exception %s", actualMessage));
            responseObserver.onNext(WriteBatchResponse.newBuilder()
                    .setTask(Task.newBuilder()
                            .setMessage("writeHistoryBatch :: Table: " + TeradataJDBCUtil.escapeTable(database, table) + ", Error: " + actualMessage).build())
                    .build());
            responseObserver.onCompleted();
        }
        catch (Exception e) {
            Logger.logMessage(Logger.LogLevel.SEVERE, String.format("WriteHistoryBatch failed for %s with exception %s",
                    TeradataJDBCUtil.escapeTable(database, table), e.getMessage()));

            responseObserver.onNext(WriteBatchResponse.newBuilder()
                    .setTask(Task.newBuilder()
                            .setMessage("writeHistoryBatch :: Table: " + TeradataJDBCUtil.escapeTable(database, table) + ", Error: " + e.getMessage()).build())
                    .build());
            responseObserver.onCompleted();
        }
        finally {
            if (w != null && !request.getReplaceFilesList().isEmpty()) {
                w.dropTempTable();
            }
            if (conf.useFastLoad() && fw != null && !request.getReplaceFilesList().isEmpty()) {
                fw.dropTempTable();
                fw.dropErrorTables();
            }
        }
    }

    private void setTimeZoneToUTCIfNeeded(Connection conn) throws SQLException {
        try (Statement stmt = conn.createStatement();
             ResultSet rs = stmt.executeQuery("HELP SESSION;")) {

            if (rs.next()) {
                String tz = rs.getString("Session Time Zone");
                Logger.logMessage(Logger.LogLevel.INFO, "Current TIME ZONE: " + tz);

                if (tz != null && !"00:00".equals(tz.trim())) {
                    Logger.logMessage(Logger.LogLevel.INFO, "Setting TIME ZONE INTERVAL '0:00' HOUR TO MINUTE");
                    stmt.execute("SET TIME ZONE INTERVAL '0:00' HOUR TO MINUTE");
                }
            }
        }
    }

    private static String getStackTraceOneLine(Exception ex) {
        StringBuilder sb = new StringBuilder();
        sb.append(ex.getClass().getName()).append(": ").append(ex.getMessage()).append(" | ");
        for (StackTraceElement element : ex.getStackTrace()) {
            sb.append("at ").append(element.toString()).append(" | ");
        }
        return sb.toString();
    }
}
