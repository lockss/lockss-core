/*

Copyright (c) 2000-2024, Board of Trustees of Leland Stanford Jr. University

Redistribution and use in source and binary forms, with or without
modification, are permitted provided that the following conditions are met:

1. Redistributions of source code must retain the above copyright notice,
this list of conditions and the following disclaimer.

2. Redistributions in binary form must reproduce the above copyright notice,
this list of conditions and the following disclaimer in the documentation
and/or other materials provided with the distribution.

3. Neither the name of the copyright holder nor the names of its contributors
may be used to endorse or promote products derived from this software without
specific prior written permission.

THIS SOFTWARE IS PROVIDED BY THE COPYRIGHT HOLDERS AND CONTRIBUTORS "AS IS"
AND ANY EXPRESS OR IMPLIED WARRANTIES, INCLUDING, BUT NOT LIMITED TO, THE
IMPLIED WARRANTIES OF MERCHANTABILITY AND FITNESS FOR A PARTICULAR PURPOSE
ARE DISCLAIMED. IN NO EVENT SHALL THE COPYRIGHT HOLDER OR CONTRIBUTORS BE
LIABLE FOR ANY DIRECT, INDIRECT, INCIDENTAL, SPECIAL, EXEMPLARY, OR
CONSEQUENTIAL DAMAGES (INCLUDING, BUT NOT LIMITED TO, PROCUREMENT OF
SUBSTITUTE GOODS OR SERVICES; LOSS OF USE, DATA, OR PROFITS; OR BUSINESS
INTERRUPTION) HOWEVER CAUSED AND ON ANY THEORY OF LIABILITY, WHETHER IN
CONTRACT, STRICT LIABILITY, OR TORT (INCLUDING NEGLIGENCE OR OTHERWISE)
ARISING IN ANY WAY OUT OF THE USE OF THIS SOFTWARE, EVEN IF ADVISED OF THE
POSSIBILITY OF SUCH DAMAGE.

*/
package org.lockss.rs.io.index.db;

import org.lockss.app.ConfigurableManager;
import org.lockss.config.ConfigManager;
import org.lockss.config.Configuration;
import org.lockss.db.DbException;
import org.lockss.db.DbManager;
import org.lockss.db.DbManagerSql;
import org.lockss.log.L4JLogger;

import java.sql.Connection;
import java.sql.SQLException;

import static org.lockss.log.L4JLevel.DEBUG3;

public class SQLArtifactIndexDbManager extends DbManager implements ConfigurableManager {
  private static final L4JLogger log = L4JLogger.getLogger();

  // Prefix for the database manager configuration entries.
  private static final String PREFIX = Configuration.PREFIX
      + "sqlArtifactIndexDbManager.";

  // Prefix for the Derby configuration entries.
  private static final String DERBY_ROOT = PREFIX + "derby";

  /**
   * Derby log append option. Changes require daemon restart.
   */
  public static final String PARAM_DERBY_INFOLOG_APPEND = DERBY_ROOT
      + ".infologAppend";

  /**
   * Derby log query plan option. Changes require daemon restart.
   */
  public static final String PARAM_DERBY_LANGUAGE_LOGQUERYPLAN = DERBY_ROOT
      + ".languageLogqueryplan";

  /**
   * Derby log statement text option. Changes require daemon restart.
   */
  public static final String PARAM_DERBY_LANGUAGE_LOGSTATEMENTTEXT = DERBY_ROOT
      + ".languageLogstatementtext";

  /**
   * Name of the Derby log file path. Changes require daemon restart.
   */
  public static final String PARAM_DERBY_STREAM_ERROR_FILE = DERBY_ROOT
      + ".streamErrorFile";

  /**
   * Name of the Derby log severity level. Changes require daemon restart.
   */
  public static final String PARAM_DERBY_STREAM_ERROR_LOGSEVERITYLEVEL =
      DERBY_ROOT + ".streamErrorLogseveritylevel";

  // Prefix for the datasource configuration entries.
  public static final String DATASOURCE_ROOT = PREFIX + "datasource";

  /**
   * Name of the database datasource class. Changes require daemon restart.
   */
  public static final String PARAM_DATASOURCE_CLASSNAME = DATASOURCE_ROOT
      + ".className";

  /**
   * Name of the database create. Changes require daemon restart.
   */
  public static final String PARAM_DATASOURCE_CREATEDATABASE = DATASOURCE_ROOT
      + ".createDatabase";

  /**
   * Name of the database with the relative path to the DB directory. Changes
   * require daemon restart.
   */
  public static final String PARAM_DATASOURCE_DATABASENAME = DATASOURCE_ROOT
      + ".databaseName";

  /**
   * Port number of the database. Changes require daemon restart.
   */
  public static final String PARAM_DATASOURCE_PORTNUMBER = DATASOURCE_ROOT
      + ".portNumber";

  /**
   * Name of the server. Changes require daemon restart.
   */
  public static final String PARAM_DATASOURCE_SERVERNAME = DATASOURCE_ROOT
      + ".serverName";

  /**
   * Name of the database user. Changes require daemon restart.
   */
  public static final String PARAM_DATASOURCE_USER = DATASOURCE_ROOT + ".user";

  /**
   * Name of the existing database password. Changes require daemon restart.
   */
  public static final String PARAM_DATASOURCE_PASSWORD = DATASOURCE_ROOT
      + ".password";

  /**
   * Name of the database schema. Changes require daemon restart.
   */
  public static final String PARAM_DATASOURCE_SCHEMA_NAME = DATASOURCE_ROOT
      + ".schemaName";

  /**
   * Set to false to prevent ConfigDbManager from running
   */
  public static final String PARAM_DBMANAGER_ENABLED = PREFIX + "enabled";

  /**
   * Maximum number of retries for transient SQL exceptions.
   */
  public static final String PARAM_MAX_RETRY_COUNT = PREFIX + "maxRetryCount";

  /**
   * Delay  between retries for transient SQL exceptions.
   */
  public static final String PARAM_RETRY_DELAY = PREFIX + "retryDelay";

  /**
   * SQL statement fetch size.
   */
  public static final String PARAM_FETCH_SIZE = PREFIX + "fetchSize";

  /**
   * Indication of whether the startup code should wait for the external setup
   * of the database. Changes require daemon restart.
   */
  public static final String PARAM_WAIT_FOR_EXTERNAL_SETUP = PREFIX
      + "waitForExternalSetup";

  private final SQLArtifactIndexDbManagerSql idxDbManagerSql =
    new SQLArtifactIndexDbManagerSql(this, null,
          DEFAULT_DATASOURCE_CLASSNAME, DEFAULT_DATASOURCE_USER,
          DEFAULT_MAX_RETRY_COUNT, DEFAULT_RETRY_DELAY, DEFAULT_FETCH_SIZE);

  /**
   * Default constructor.
   */
  public SQLArtifactIndexDbManager() {
    super();
    setUpVersions();
  }

  /**
   * Sets up update versions.
   */
  private void setUpVersions() {
    targetDatabaseVersion = 7;
    asynchronousUpdates = new int[] {};
  }

  @Override
  public void startService() {
    log.debug2("Invoked");

    setDbManagerSql(idxDbManagerSql);
    super.startService();
  }

  /**
   * The artifact index does heavy bulk INSERT through
   * {@link SQLArtifactIndexManagerSql#addArtifacts}, which uses JDBC batching.
   * On PostgreSQL, {@code reWriteBatchedInserts=true} lets pgjdbc collapse each
   * {@code executeBatch} round into a single multi-VALUES INSERT. The property
   * is pgjdbc-specific and should be ignored by other drivers (e.g. Derby). It
   * should be safe to apply here unconditionally.
   */
  @Override
  protected Configuration getDefaultDbcpConnectionProperties() {
    Configuration props = ConfigManager.newConfiguration();
    props.put("reWriteBatchedInserts", "true");
    return props;
  }

  /**
   * Sets the version of the database that is the upgrade target of this daemon.
   *
   * @param version
   *          An int with the target version of the database.
   */
  public void setTargetDatabaseVersion(int version) {
    targetDatabaseVersion = version;
  }

  /**
   * Sets up the database for a given version.
   *
   * @param finalVersion
   *          An int with the version of the database to be set up.
   * @return <code>true</code> if the database was successfully set up,
   *         <code>false</code> otherwise.
   */
  public boolean setUpDatabase(int finalVersion) {
    final String DEBUG_HEADER = "setUpDatabase(): ";
    if (log.isDebug2Enabled())
      log.debug2(DEBUG_HEADER + "finalVersion = " + finalVersion);

    // Do nothing to set up a non-existent database.
    if (finalVersion < 1) {
      if (log.isDebug2Enabled()) log.debug2(DEBUG_HEADER + "success = true");
      return true;
    }

    boolean success = false;
    Connection conn = null;

    try {
      // Set up the database infrastructure.
      setUpInfrastructure();

      // Get a connection to the database.
      conn = dbManagerSql.getConnection();

      // Set up the database to version 1.
      idxDbManagerSql.setUpDatabaseVersion1(conn);

      // Update the database to the final version.
      int lastRecordedVersion = updateDatabase(conn, 1, finalVersion);
      if (log.isEnabled(DEBUG3)) log.log(DEBUG3, DEBUG_HEADER + "lastRecordedVersion = "
          + lastRecordedVersion);

      // Commit this partial update.
      SQLArtifactIndexDbManagerSql.commitOrRollback(conn, log);

      success = true;
    } catch (SQLException sqle) {
      log.error(sqle.getMessage() + " - DbManager not ready", sqle);
    } catch (DbException dbe) {
      log.error(dbe.getMessage() + " - DbManager not ready", dbe);
    } catch (RuntimeException re) {
      log.error(re.getMessage() + " - DbManager not ready", re);
    } finally {
      SQLArtifactIndexDbManagerSql.safeRollbackAndClose(conn);
    }

    if (log.isDebug2Enabled()) log.debug2(DEBUG_HEADER + "success = " + success);
    return success;
  }

  /**
   * Provides the base SQL code executor.
   *
   * @return a DbManagerSql with the SQL code executor.
   * @throws DbException
   *           if this object is not ready.
   */
  @Override
  protected DbManagerSql getDbManagerSql() throws DbException {
    return super.getDbManagerSql();
  }

  // Static because the index needs it while the daemon is still starting, when
  // looking up this manager may block
  private static volatile boolean isUpgrading = false;

  /** Return true while the database is being upgraded to a newer version. */
  public static boolean isUpgrading() {
    return isUpgrading;
  }

  @Override
  protected int updateDatabase(Connection conn, int existingDatabaseVersion,
      int finalDatabaseVersion) throws DbException {
    isUpgrading = true;
    try {
      return super.updateDatabase(conn, existingDatabaseVersion,
          finalDatabaseVersion);
    } finally {
      isUpgrading = false;
    }
  }

  @Override
  protected void updateDatabaseToVersion(Connection conn, int databaseVersion)
      throws SQLException {
    log.debug2("databaseVersion = {}", databaseVersion);

    // Perform the appropriate update for this version.
    if (databaseVersion == 1) {
      idxDbManagerSql.setUpDatabaseVersion1(conn);
    } else if (databaseVersion == 2) {
      idxDbManagerSql.updateDatabaseFrom1To2(conn);
    } else if (databaseVersion == 3) {
      idxDbManagerSql.updateDatabaseFrom2To3(conn);
    } else if (databaseVersion == 4) {
      idxDbManagerSql.updateDatabaseFrom3To4(conn);
    } else if (databaseVersion == 5) {
      idxDbManagerSql.updateDatabaseFrom4To5(conn);
    } else if (databaseVersion == 6) {
      idxDbManagerSql.updateDatabaseFrom5To6(conn);
    } else if (databaseVersion == 7) {
      idxDbManagerSql.updateDatabaseFrom6To7(conn);
    } else {
      throw new RuntimeException("Non-existent method to update the database "
          + "to version " + databaseVersion + ".");
    }

    log.debug2("Done");
  }

  /**
   * Handler of configuration changes.
   *
   * @param config
   *          A Configuration with the new configuration.
   * @param prevConfig
   *          A Configuration with the previous configuration.
   * @param changedKeys
   *          A Configuration.Differences with the keys of the configuration
   *          elements that have changed.
   */
  @Override
  public void setConfig(Configuration config, Configuration prevConfig,
                        Configuration.Differences changedKeys) {
    final String DEBUG_HEADER = "setConfig(): ";
    if (log.isDebug2Enabled()) log.debug2(DEBUG_HEADER + "Starting...");
    super.setConfig(config, prevConfig, changedKeys);

    if (changedKeys.contains(PREFIX)) {
      // Update the reconfigured parameters.
      maxRetryCount =
          config.getInt(PARAM_MAX_RETRY_COUNT, DEFAULT_MAX_RETRY_COUNT);
      dbManagerSql.setMaxRetryCount(maxRetryCount);

      retryDelay =
          config.getTimeInterval(PARAM_RETRY_DELAY, DEFAULT_RETRY_DELAY);
      dbManagerSql.setRetryDelay(retryDelay);

      dbManagerEnabled =
          config.getBoolean(PARAM_DBMANAGER_ENABLED, DEFAULT_DBMANAGER_ENABLED);

      fetchSize = config.getInt(PARAM_FETCH_SIZE, DEFAULT_FETCH_SIZE);
      dbManagerSql.setFetchSize(fetchSize);
    }

    if (log.isDebug2Enabled()) log.debug2(DEBUG_HEADER + "Done.");
  }

  @Override
  protected String getDataSourceRootName() {
    return DATASOURCE_ROOT;
  }

  @Override
  protected String getDataSourceClassName(Configuration config) {
    return config.get(PARAM_DATASOURCE_CLASSNAME, DEFAULT_DATASOURCE_CLASSNAME);
  }

  @Override
  protected String getDataSourceCreatedDatabase(Configuration config) {
    return config.get(PARAM_DATASOURCE_CREATEDATABASE,
        DEFAULT_DATASOURCE_CREATEDATABASE);
  }

  @Override
  protected String getDataSourcePortNumber(Configuration config) {
    if (isTypePostgresql()) {
      return config.get(PARAM_DATASOURCE_PORTNUMBER,
          DEFAULT_DATASOURCE_PORTNUMBER_PG);
    } else if (isTypeMysql()) {
      return config.get(PARAM_DATASOURCE_PORTNUMBER,
          DEFAULT_DATASOURCE_PORTNUMBER_MYSQL);
    }

    return config.get(PARAM_DATASOURCE_PORTNUMBER,
        DEFAULT_DATASOURCE_PORTNUMBER);
  }

  @Override
  protected String getDataSourceServerName(Configuration config) {
    return config.get(PARAM_DATASOURCE_SERVERNAME,
        DEFAULT_DATASOURCE_SERVERNAME);
  }

  @Override
  protected String getDataSourceUser(Configuration config) {
    return config.get(PARAM_DATASOURCE_USER, DEFAULT_DATASOURCE_USER);
  }

  @Override
  protected String getDataSourcePassword(Configuration config) {
    return config.get(PARAM_DATASOURCE_PASSWORD, DEFAULT_DATASOURCE_PASSWORD);
  }

  @Override
  protected String getDataSourceDatabaseName(Configuration config) {
    // Return the configured database name.
    return getFullDataSourceDatabaseName(config.get(
        PARAM_DATASOURCE_DATABASENAME,
        getSimpleDbName()));
  }

  @Override
  protected String getDataSourceSchemaName(Configuration config) {
    return config.get(PARAM_DATASOURCE_SCHEMA_NAME, getDataSourceUser(config));
  }

  @Override
  protected boolean getWaitForExternalSetup(Configuration config) {
    return config.getBoolean(PARAM_WAIT_FOR_EXTERNAL_SETUP,
        DEFAULT_WAIT_FOR_EXTERNAL_SETUP);
  }

  @Override
  protected String getDerbyInfoLogAppend(Configuration config) {
    return config.get(PARAM_DERBY_INFOLOG_APPEND, DEFAULT_DERBY_INFOLOG_APPEND);
  }

  @Override
  protected String getDerbyLanguageLogQueryPlan(Configuration config) {
    return config.get(PARAM_DERBY_LANGUAGE_LOGQUERYPLAN,
        DEFAULT_DERBY_LANGUAGE_LOGQUERYPLAN);
  }

  @Override
  protected String getDerbyLanguageLogStatementText(Configuration config) {
    return config.get(PARAM_DERBY_LANGUAGE_LOGSTATEMENTTEXT,
        DEFAULT_DERBY_LANGUAGE_LOGSTATEMENTTEXT);
  }

  @Override
  protected String getDerbyStreamErrorFile(Configuration config) {
    return config.get(PARAM_DERBY_STREAM_ERROR_FILE,
        DEFAULT_DERBY_STREAM_ERROR_FILE);
  }

  @Override
  protected String getDerbyStreamErrorLogSeverityLevel(Configuration config) {
    return config.get(PARAM_DERBY_STREAM_ERROR_LOGSEVERITYLEVEL,
        DEFAULT_DERBY_STREAM_ERROR_LOGSEVERITYLEVEL);
  }
}
