using System.Linq;

using Microsoft.Data.SqlClient;

namespace DbAccess
{
    using System;
    using System.Collections.Generic;
    using System.Data;
    using System.Data.SQLite;
    using System.Globalization;
    using System.IO;
    using System.Text;
    using System.Text.RegularExpressions;
    using System.Threading;

    using log4net;

    /// <summary>
    /// This class is responsible to take a single SQL Server database
    /// and convert it to an SQLite database file.
    /// </summary>
    /// <remarks>The class knows how to convert table and index structures only.</remarks>
    public static partial class SqlServerToSQLite
    {
        /// <summary>
        /// Gets a value indicating whether this instance is active.
        /// </summary>
        /// <value><c>true</c> if this instance is active; otherwise, <c>false</c>.</value>
        public static bool IsActive { get; private set; }

        /// <summary>
        /// Gets a value indicating whether the current or last conversion was cancelled.
        /// </summary>
        public static bool IsCancelled => _cancelled;

        /// <summary>
        /// Cancels the conversion.
        /// </summary>
        public static void CancelConversion()
        {
            _cancelled = true;
        }

        /// <summary>
        /// This method takes as input the connection string to an SQL Server database
        /// and creates a corresponding SQLite database file with a schema derived from
        /// the SQL Server database.
        /// </summary>
        /// <param name="sqlServerConnString">The connection string to the SQL Server database.</param>
        /// <param name="sqlitePath">The path to the SQLite database file that needs to get created.</param>
        /// <param name="handler">A handler delegate for progress notifications.</param>
        /// <param name="selectionHandler">The selection handler that allows the user to select which
        /// tables to convert</param>
        /// <remarks>The method continues asynchronously in the background and the caller returned
        /// immediately.</remarks>
        public static void ConvertSqlServerToSQLiteDatabase(
            string sqlServerConnString,
            string sqlitePath,
            SqlConversionHandler handler,
            SqlTableSelectionHandler selectionHandler,
            FailedViewDefinitionHandler viewFailureHandler,
            bool createTriggers,
            bool createViews)
        {
            // Clear cancelled flag
            _cancelled = false;

            var wc = new WaitCallback(delegate (object state)
                {
                    try
                    {
                        IsActive = true;
                        ConvertSqlServerDatabaseToSQLiteFile(sqlServerConnString, sqlitePath, handler, selectionHandler, viewFailureHandler, createTriggers, createViews);
                        IsActive = false;
                        handler(true, true, 100, "Finished converting database");
                    }
                    catch (Exception ex)
                    {
                        _log.Error("Failed to convert SQL Server database to SQLite database", ex);
                        IsActive = false;
                        handler(true, false, 100, ex.Message);
                    } // catch
                });
            ThreadPool.QueueUserWorkItem(wc);
        }

        /// <summary>
        /// Do the entire process of first reading the SQL Server schema, creating a corresponding
        /// SQLite schema, and copying all rows from the SQL Server database to the SQLite database.
        /// </summary>
        /// <param name="sqlConnString">The SQL Server connection string</param>
        /// <param name="sqlitePath">The path to the generated SQLite database file</param>
        /// <param name="handler">A handler to handle progress notifications.</param>
        /// <param name="selectionHandler">The selection handler which allows the user to select which tables to 
        /// convert.</param>
        private static void ConvertSqlServerDatabaseToSQLiteFile(
            string sqlConnString,
            string sqlitePath,
            SqlConversionHandler handler,
            SqlTableSelectionHandler selectionHandler,
            FailedViewDefinitionHandler viewFailureHandler,
            bool createTriggers, bool createViews)
        {
            // Fail early instead of after copying everything if an existing target file cannot be replaced.
            if (File.Exists(sqlitePath))
            {
                using var target = new FileStream(sqlitePath, FileMode.Open, FileAccess.ReadWrite, FileShare.None);
            }

            // Read the schema of the SQL Server database into a memory structure
            var ds = ReadSqlServerSchema(sqlConnString, handler, selectionHandler);

            // Work on a temporary file, so that a failed or cancelled conversion neither damages an
            // existing target file nor leaves an incomplete one behind.
            var tempPath = $"{sqlitePath}.{Guid.NewGuid():N}.tmp";
            try
            {
                // Create the SQLite database and apply the schema
                CreateSQLiteDatabase(tempPath, ds, handler, viewFailureHandler, createViews);

                // Copy all rows from SQL Server tables to the newly created SQLite database
                CopySqlServerRowsToSQLiteDB(sqlConnString, tempPath, ds.Tables, handler);

                // Add triggers based on foreign key constraints
                if (createTriggers)
                {
                    AddTriggersForForeignKeys(tempPath, ds.Tables);
                }

                File.Move(tempPath, sqlitePath, true);
            }
            catch (Exception)
            {
                DeleteTemporaryFile(tempPath);
                throw;
            }
        }

        private static void DeleteTemporaryFile(string path)
        {
            try
            {
                File.Delete(path);
            }
            catch (Exception ex)
            {
                // Do not hide the error that made the conversion fail.
                _log.Warn($"Failed to delete the temporary file [{path}]", ex);
            }
        }

        /// <summary>
        /// Copies table rows from the SQL Server database to the SQLite database.
        /// </summary>
        /// <param name="sqlConnString">The SQL Server connection string</param>
        /// <param name="sqlitePath">The path to the SQLite database file.</param>
        /// <param name="schema">The schema of the SQL Server database.</param>
        /// <param name="handler">A handler to handle progress notifications.</param>
        private static void CopySqlServerRowsToSQLiteDB(
            string sqlConnString,
            string sqlitePath,
            List<TableSchema> schema,
            SqlConversionHandler handler)
        {
            CheckCancelled();
            handler(false, true, 0, "Preparing to insert tables...");
            _log.Debug("preparing to insert tables ...");

            // Connect to the SQL Server database
            using var ssconn = new SqlConnection(sqlConnString);
            ssconn.Open();

            // Connect to the SQLite database next
            var sqliteConnString = CreateSQLiteConnectionString(sqlitePath);
            using var sqconn = new SQLiteConnection(sqliteConnString);
            sqconn.Open();

            // Go over all tables in the schema and copy their rows
            for (var i = 0; i < schema.Count; i++)
            {
                var tx = sqconn.BeginTransaction();
                try
                {
                    var tableQuery = BuildSqlServerTableQuery(schema[i]);
                    var query = new SqlCommand(tableQuery, ssconn);
                    using (var reader = query.ExecuteReader())
                    {
                        using var insert = BuildSQLiteInsert(schema[i]);
                        var counter = 0;
                        while (reader.Read())
                        {
                            insert.Connection = sqconn;
                            insert.Transaction = tx;
                            for (var j = 0; j < schema[i].Columns.Count; j++)
                            {
                                insert.Parameters[j].Value = CastValueForColumn(
                                    reader[j],
                                    schema[i].Columns[j]);
                            }

                            insert.ExecuteNonQuery();
                            counter++;
                            if (counter % 1000 != 0)
                            {
                                continue;
                            }
                            CheckCancelled();
                            tx.Commit();
                            handler(
                                false,
                                true,
                                (int)(100.0 * i / schema.Count),
                                $"Added {counter} rows to table {schema[i].TableName} so far");
                            tx = sqconn.BeginTransaction();
                        }
                    }

                    CheckCancelled();
                    tx.Commit();

                    handler(
                        false,
                        true,
                        (int)(100.0 * i / schema.Count),
                        $"Finished inserting rows for table {schema[i].TableName}");
                    _log.DebugFormat("finished inserting all rows for table [{0}]", schema[i].TableName);
                }
                catch (Exception)
                {
                    RollbackAfterError(tx);
                    throw;
                }
            }
        }

        /// <summary>
        /// Rolls back without hiding the original error, as SQLite may have ended the transaction already.
        /// </summary>
        private static void RollbackAfterError(SQLiteTransaction tx)
        {
            try
            {
                tx.Rollback();
            }
            catch (Exception ex)
            {
                _log.Warn("Failed to roll back the transaction", ex);
            }
        }

        /// <summary>
        /// Used in order to adjust the value received from SQL Server for the SQLite database.
        /// </summary>
        /// <param name="val">The value object</param>
        /// <param name="columnSchema">The corresponding column schema</param>
        /// <returns>SQLite adjusted value.</returns>
        private static object CastValueForColumn(object val, ColumnSchema columnSchema)
        {
            if (val is DBNull)
                return null;

            var dt = GetDbTypeOfColumn(columnSchema);

            switch (dt)
            {
                case DbType.Int32:
                    switch (val)
                    {
                        case short s:
                            return (int) s;
                        case byte b:
                            return (int) b;
                        case long l:
                            return (int) l;
                        case decimal val1:
                            return (int) val1;
                    }

                    break;

                case DbType.Int16:
                    switch (val)
                    {
                        case int i:
                            return (short) i;
                        case byte b1:
                            return (short) b1;
                        case long l1:
                            return (short) l1;
                        case decimal val2:
                            return (short) val2;
                    }

                    break;

                case DbType.Int64:
                    switch (val)
                    {
                        case int i1:
                            return (long) i1;
                        case short s1:
                            return (long) s1;
                        case byte b2:
                            return (long) b2;
                        case decimal val3:
                            return (long) val3;
                    }

                    break;

                case DbType.Single:
                    switch (val)
                    {
                        case double d:
                            return (float) d;
                        case decimal val4:
                            return (float) val4;
                    }

                    break;

                case DbType.Double:
                    switch (val)
                    {
                        case float f:
                            return (double) f;
                        case double d1:
                            return d1;
                        case decimal val5:
                            return (double) val5;
                    }

                    break;

                case DbType.String:
                    switch (val)
                    {
                        case Guid guid:
                            return guid.ToString();
                        case TimeSpan time:
                            return time.ToString("c", CultureInfo.InvariantCulture);
                    }

                    break;

                case DbType.Guid:
                    switch (val)
                    {
                        case string s2:
                            return ParseStringAsGuid(s2);
                        case byte[] bytes:
                            return ParseBlobAsGuid(bytes);
                    }

                    break;

                case DbType.Binary:
                case DbType.Boolean:
                case DbType.DateTime:
                    break;

                default:
                    _log.Error("argument exception - illegal database type");
                    throw new ArgumentException($"Illegal database type [{Enum.GetName(dt)}]");
            } // switch

            return val;
        }

        private static Guid ParseBlobAsGuid(byte[] blob)
        {
            var data = blob;
            if (blob.Length > 16)
            {
                data = new byte[16];
                for (var i = 0; i < 16; i++)
                    data[i] = blob[i];
            }
            else if (blob.Length < 16)
            {
                data = new byte[16];
                for (var i = 0; i < blob.Length; i++)
                    data[i] = blob[i];
            }

            return new Guid(data);
        }

        private static Guid ParseStringAsGuid(string str)
        {
            try
            {
                return new Guid(str);
            }
            catch (Exception)
            {
                return Guid.Empty;
            }
        }

        /// <summary>
        /// Creates a command object needed to insert values into a specific SQLite table.
        /// </summary>
        /// <param name="ts">The table schema object for the table.</param>
        /// <returns>A command object with the required functionality.</returns>
        private static SQLiteCommand BuildSQLiteInsert(TableSchema ts)
        {
            var res = new SQLiteCommand();

            var sb = new StringBuilder();
            sb.Append($"INSERT INTO [{ts.TableName}] (");
            for (var i = 0; i < ts.Columns.Count; i++)
            {
                sb.Append($"[{ts.Columns[i].ColumnName}]");
                if (i < ts.Columns.Count - 1)
                    sb.Append(", ");
            }

            sb.Append(") VALUES (");

            for (var i = 0; i < ts.Columns.Count; i++)
            {
                // Column names may be equal after removing the characters that a parameter name cannot contain.
                var pname = $"@p{i}";
                sb.Append(pname);
                if (i < ts.Columns.Count - 1)
                    sb.Append(", ");

                var dbType = GetDbTypeOfColumn(ts.Columns[i]);
                var prm = new SQLiteParameter(pname, dbType, ts.Columns[i].ColumnName);
                res.Parameters.Add(prm);
            }
 // for

            sb.Append(')');
            res.CommandText = sb.ToString();
            res.CommandType = CommandType.Text;
            return res;
        }

        /// <summary>
        /// Matches SQL Server types to general DB types
        /// </summary>
        /// <param name="cs">The column schema to use for the match</param>
        /// <returns>The matched DB type</returns>
        private static DbType GetDbTypeOfColumn(ColumnSchema cs)
        {
            switch (cs.ColumnType)
            {
                case "tinyint":
                    return DbType.Byte;
                case "int":
                    return DbType.Int32;
                case "smallint":
                    return DbType.Int16;
                case "bigint":
                    return DbType.Int64;
                case "bit":
                    return DbType.Boolean;
                case "nvarchar":
                case "varchar":
                case "text":
                case "ntext":
                case "time":
                    return DbType.String;
                case "float":
                    return DbType.Double;
                case "real":
                    return DbType.Single;
                case "blob":
                    return DbType.Binary;
                case "numeric":
                    return DbType.Double;
                case "timestamp":
                case "datetime":
                case "datetime2":
                case "date":
                    return DbType.DateTime;
                case "nchar":
                case "char":
                    return DbType.String;
                case "uniqueidentifier":
                case "guid":
                    return DbType.Guid;
                case "xml":
                    return DbType.String;
                case "sql_variant":
                    return DbType.Object;
                case "integer":
                    return DbType.Int64;
                default:
                    _log.Error("illegal db type found");
                    throw new NotSupportedException($"Illegal DB type found ({cs.ColumnType})");
            }
        }

        /// <summary>
        /// Builds a SELECT query for a specific table. Needed in the process of copying rows
        /// from the SQL Server database to the SQLite database.
        /// </summary>
        /// <param name="ts">The table schema of the table for which we need the query.</param>
        /// <returns>The SELECT query for the table.</returns>
        private static string BuildSqlServerTableQuery(TableSchema ts)
        {
            var sb = new StringBuilder();
            sb.Append("SELECT ");
            for (var i = 0; i < ts.Columns.Count; i++)
            {
                sb.Append($"[{ts.Columns[i].ColumnName}]");
                if (i < ts.Columns.Count - 1)
                {
                    sb.Append(", ");
                }
            }

            sb.Append($" FROM {ts.TableSchemaName}.[{ts.TableName}]");
            return sb.ToString();
        }

        /// <summary>
        /// Creates the SQLite database from the schema read from the SQL Server.
        /// </summary>
        /// <param name="sqlitePath">The path to the generated DB file.</param>
        /// <param name="schema">The schema of the SQL server database.</param>
        /// <param name="handler">A handle for progress notifications.</param>
        private static void CreateSQLiteDatabase(
            string sqlitePath,
            DatabaseSchema schema,
            SqlConversionHandler handler,
            FailedViewDefinitionHandler viewFailureHandler, bool createViews)
        {
            _log.Debug("Creating SQLite database...");

            // Create the SQLite database file
            SQLiteConnection.CreateFile(sqlitePath);

            _log.DebugFormat("SQLite file was created successfully at [{0}]", sqlitePath);

            // Connect to the newly created database
            var sqliteConnString = CreateSQLiteConnectionString(sqlitePath);
            using (var conn = new SQLiteConnection(sqliteConnString))
            {
                conn.Open();

                // Create all tables in the new database
                var count = 0;
                foreach (var dt in schema.Tables)
                {
                    AddSQLiteTable(conn, dt);

                    count++;
                    CheckCancelled();
                    handler(
                        false,
                        true,
                        (int) (count * 50.0 / schema.Tables.Count),
                        $"Added table {dt.TableName} to the SQLite database");

                    _log.DebugFormat("added schema for SQLite table [{0}]", dt.TableName);
                }

                // Create all views in the new database
                count = 0;
                if (createViews)
                {
                    foreach (var vs in schema.Views)
                    {
                        AddSQLiteView(conn, vs, viewFailureHandler);

                        count++;
                        CheckCancelled();
                        handler(
                            false,
                            true,
                            50 + (int)(count * 50.0 / schema.Views.Count),
                            $"Added view {vs.ViewName} to the SQLite database");

                        _log.DebugFormat("added schema for SQLite view [{0}]", vs.ViewName);
                    }
                }
            }

            _log.Debug("finished adding all table/view schemas for SQLite database");
        }

        private static void AddSQLiteView(SQLiteConnection conn, ViewSchema vs, FailedViewDefinitionHandler handler)
        {
            // Prepare a CREATE VIEW DDL statement
            var stmt = vs.ViewSQL;
            _log.InfoFormat("\n\n{0}\n\n", stmt);

            // Execute the query in order to actually create the view.
            var tx = conn.BeginTransaction();
            try
            {
                using var cmd = new SQLiteCommand(stmt, conn, tx);
                cmd.ExecuteNonQuery();

                tx.Commit();
            }
            catch (SQLiteException)
            {
                tx.Rollback();

                if (handler != null)
                {
                    var updated = new ViewSchema {ViewName = vs.ViewName, ViewSQL = vs.ViewSQL};

                    // Ask the user to supply the new view definition SQL statement
                    var sql = handler(updated);

                    if (sql == null)
                    {
                        return; // Discard the view
                    }

                    // Try to re-create the view with the user-supplied view definition SQL
                    updated.ViewSQL = sql;
                    AddSQLiteView(conn, updated, handler);
                }
                else
                    throw;
            }
        }

        /// <summary>
        /// Creates the CREATE TABLE DDL for SQLite and a specific table.
        /// </summary>
        /// <param name="conn">The SQLite connection</param>
        /// <param name="dt">The table schema object for the table to be generated.</param>
        private static void AddSQLiteTable(SQLiteConnection conn, TableSchema dt)
        {
            // Prepare a CREATE TABLE DDL statement
            var stmt = BuildCreateTableQuery(dt);

            _log.InfoFormat("\n\n{0}\n\n", stmt);

            // Execute the query in order to actually create the table.
            using var cmd = new SQLiteCommand(stmt, conn);
            cmd.ExecuteNonQuery();
        }

        /// <summary>
        /// returns the CREATE TABLE DDL for creating the SQLite table from the specified
        /// table schema object.
        /// </summary>
        /// <param name="ts">The table schema object from which to create the SQL statement.</param>
        /// <returns>CREATE TABLE DDL for the specified table.</returns>
        private static string BuildCreateTableQuery(TableSchema ts)
        {
            var sb = new StringBuilder();

            sb.Append($"CREATE TABLE [{ts.TableName}] (\n");

            var pkey = false;
            for (var i = 0; i < ts.Columns.Count; i++)
            {
                var col = ts.Columns[i];
                var cline = BuildColumnStatement(col, ts, ref pkey);
                sb.Append(cline);
                if (i < ts.Columns.Count - 1)
                {
                    sb.Append(",\n");
                }
            }

            // add primary keys...
            if (ts.PrimaryKey != null && ts.PrimaryKey.Count > 0 && !pkey)
            {
                sb.Append(",\n");
                sb.Append("    PRIMARY KEY (");
                for (var i = 0; i < ts.PrimaryKey.Count; i++)
                {
                    sb.Append($"[{ts.PrimaryKey[i]}]");
                    if (i < ts.PrimaryKey.Count - 1)
                    {
                        sb.Append(", ");
                    }
                }

                sb.Append(")\n");
            }
            else
            {
                sb.Append('\n');
            }

            // add foreign keys...
            if (ts.ForeignKeys.Count > 0)
            {
                sb.Append(",\n");
                for (var i = 0; i < ts.ForeignKeys.Count; i++)
                {
                    var foreignKey = ts.ForeignKeys[i];
                    var columns = string.Join(", ", foreignKey.Columns.Select(column => $"[{column.ColumnName}]"));
                    var foreignColumns = string.Join(
                        ", ",
                        foreignKey.Columns.Select(column => $"[{column.ForeignColumnName}]"));
                    var stmt =
                        $"    FOREIGN KEY ({columns})\n        REFERENCES [{foreignKey.ForeignTableName}]({foreignColumns})";

                    sb.Append(stmt);
                    if (i < ts.ForeignKeys.Count - 1)
                        sb.Append(",\n");
                }
            }

            sb.Append('\n');
            sb.Append(");\n");

            // Create any relevant indexes
            if (ts.Indexes != null)
            {
                foreach (var t in ts.Indexes)
                {
                    var stmt = BuildCreateIndex(ts.TableName, t);
                    sb.Append($"{stmt};\n");
                }
            }

            var query = sb.ToString();
            return query;
        }

        /// <summary>
        /// Creates a CREATE INDEX DDL for the specified table and index schema.
        /// </summary>
        /// <param name="tableName">The name of the indexed table.</param>
        /// <param name="indexSchema">The schema of the index object</param>
        /// <returns>A CREATE INDEX DDL (SQLite format).</returns>
        private static string BuildCreateIndex(string tableName, IndexSchema indexSchema)
        {
            var sb = new StringBuilder();
            sb.Append("CREATE ");
            if (indexSchema.IsUnique)
                sb.Append("UNIQUE ");
            sb.Append($"INDEX [{tableName}_{indexSchema.IndexName}]\n");
            sb.Append($"ON [{tableName}]\n");
            sb.Append('(');
            for (var i = 0; i < indexSchema.Columns.Count; i++)
            {
                sb.Append($"[{indexSchema.Columns[i].ColumnName}]");
                if (!indexSchema.Columns[i].IsAscending)
                    sb.Append(" DESC");
                if (i < indexSchema.Columns.Count - 1)
                    sb.Append(", ");
            }
 // for

            sb.Append(')');

            return sb.ToString();
        }

        /// <summary>
        /// Used when creating the CREATE TABLE DDL. Creates a single row
        /// for the specified column.
        /// </summary>
        /// <param name="col">The column schema</param>
        /// <returns>A single column line to be inserted into the general CREATE TABLE DDL statement</returns>
        private static string BuildColumnStatement(ColumnSchema col, TableSchema ts, ref bool pkey)
        {
            var sb = new StringBuilder();
            sb.Append($"\t[{col.ColumnName}]\t");

            // Special treatment for IDENTITY columns
            if (col.IsIdentity)
            {
                var isPrimaryKey = ts.PrimaryKey.Count == 1
                                   && ts.PrimaryKey[0].Equals(col.ColumnName, StringComparison.OrdinalIgnoreCase);
                if (isPrimaryKey && (col.ColumnType == "tinyint" || col.ColumnType == "int"
                                                                             || col.ColumnType == "smallint"
                                                                             || col.ColumnType == "bigint"
                                                                             || col.ColumnType == "integer"))
                {
                    sb.Append("integer PRIMARY KEY AUTOINCREMENT");
                    pkey = true;
                }
                else
                    sb.Append("integer");
            }
            else
            {
                sb.Append(col.ColumnType == "int" ? "integer" : col.ColumnType);

                if (col.Length > 0)
                    sb.Append($"({col.Length})");
            }

            if (!col.IsNullable)
                sb.Append(" NOT NULL");

            if (col.IsCaseSensitive.HasValue && !col.IsCaseSensitive.Value)
                sb.Append(" COLLATE NOCASE");

            var defval = StripParens(col.DefaultValue);
            defval = DiscardNational(defval);
            _log.DebugFormat("DEFAULT VALUE BEFORE [{0}] AFTER [{1}]", col.DefaultValue, defval);
            if (defval != string.Empty && defval.Contains("GETDATE", StringComparison.CurrentCultureIgnoreCase))
            {
                _log.DebugFormat("converted SQL Server GETDATE() to CURRENT_TIMESTAMP for column [{0}]", col.ColumnName);
                sb.Append(" DEFAULT (CURRENT_TIMESTAMP)");
            }
            else if (defval != string.Empty && IsValidDefaultValue(defval))
                sb.Append($" DEFAULT {defval}");

            return sb.ToString();
        }

        /// <summary>
        /// Discards the national prefix if exists (e.g., N'sometext') which is not
        /// supported in SQLite.
        /// </summary>
        /// <param name="value">The value.</param>
        /// <returns></returns>
        private static string DiscardNational(string value)
        {
            var rx = DiscardRx();
            var m = rx.Match(value);
            return m.Success ? m.Groups[1].Value : value;
        }

        /// <summary>
        /// Check if the DEFAULT clause is valid by SQLite standards
        /// </summary>
        /// <param name="value"></param>
        /// <returns></returns>
        private static bool IsValidDefaultValue(string value)
        {
            return IsSingleQuoted(value) || double.TryParse(
                       value,
                       NumberStyles.Float,
                       CultureInfo.InvariantCulture,
                       out _);
        }

        private static bool IsSingleQuoted(string value)
        {
            value = value.Trim();
            return value.StartsWith('\'') && value.EndsWith('\'');
        }

        /// <summary>
        /// Strip any parentheses from the string.
        /// </summary>
        /// <param name="value">The string to strip</param>
        /// <returns>The stripped string</returns>
        private static string StripParens(string value)
        {
            var rx = StripParensRx();
            var m = rx.Match(value);
            return !m.Success ? value : StripParens(m.Groups[1].Value);
        }

        /// <summary>
        /// Reads the entire SQL Server DB schema using the specified connection string.
        /// </summary>
        /// <param name="connString">The connection string used for reading SQL Server schema.</param>
        /// <param name="handler">A handler for progress notifications.</param>
        /// <param name="selectionHandler">The selection handler which allows the user to select 
        /// which tables to convert.</param>
        /// <returns>database schema objects for every table/view in the SQL Server database.</returns>
        private static DatabaseSchema ReadSqlServerSchema(
            string connString,
            SqlConversionHandler handler,
            SqlTableSelectionHandler selectionHandler)
        {
            // First step is to read the names of all tables in the database
            var tables = new List<TableSchema>();
            using (var conn = new SqlConnection(connString))
            {
                conn.Open();

                var tableNames = new List<string>();
                var tblschema = new List<string>();

                // This command will read the names of all tables in the database
                var cmd = new SqlCommand(
                    @"select * from INFORMATION_SCHEMA.TABLES  where TABLE_TYPE = 'BASE TABLE'",
                    conn);
                using (var reader = cmd.ExecuteReader())
                {
                    while (reader.Read())
                    {
                        if (reader["TABLE_NAME"] == DBNull.Value)
                            continue;
                        if (reader["TABLE_SCHEMA"] == DBNull.Value)
                            continue;
                        tableNames.Add((string) reader["TABLE_NAME"]);
                        tblschema.Add((string) reader["TABLE_SCHEMA"]);
                    }
 // while
                }
 // using

                // Next step is to use ADO APIs to query the schema of each table.
                var count = 0;
                for (var i = 0; i < tableNames.Count; i++)
                {
                    var tname = tableNames[i];
                    var tschma = tblschema[i];
                    var ts = CreateTableSchema(conn, tname, tschma);
                    CreateForeignKeySchema(conn, ts);
                    tables.Add(ts);
                    count++;
                    CheckCancelled();
                    handler(false, true, (int) (count * 50.0 / tableNames.Count), $"Parsed table {tname}");

                    _log.DebugFormat("parsed table schema for [{0}]", tname);
                }
            }
 // using

            _log.Debug("finished parsing all tables in SQL Server schema");

            // Allow the user a chance to select which tables to convert
            if (selectionHandler != null)
            {
                tables = selectionHandler(tables);
                if (tables == null)
                {
                    CancelConversion();
                }

                CheckCancelled();
                RemoveForeignKeysToMissingTables(tables);
            }

            var removedbo = RemoveDboRx();

            // Continue and read all of the views in the database
            var views = new List<ViewSchema>();
            using (var conn = new SqlConnection(connString))
            {
                conn.Open();

                var cmd = new SqlCommand(@"SELECT TABLE_NAME, VIEW_DEFINITION  from INFORMATION_SCHEMA.VIEWS", conn);
                using var reader = cmd.ExecuteReader();
                var count = 0;
                while (reader.Read())
                {
                    var vs = new ViewSchema();

                    if (reader["TABLE_NAME"] == DBNull.Value)
                        continue;
                    if (reader["VIEW_DEFINITION"] == DBNull.Value)
                        continue;
                    vs.ViewName = (string)reader["TABLE_NAME"];
                    vs.ViewSQL = (string)reader["VIEW_DEFINITION"];

                    // Remove all ".dbo" strings from the view definition
                    vs.ViewSQL = removedbo.Replace(vs.ViewSQL, string.Empty);

                    views.Add(vs);

                    count++;
                    CheckCancelled();
                    handler(false, true, 50 + (int)(count * 50.0 / views.Count), $"Parsed view {vs.ViewName}");

                    _log.DebugFormat("parsed view schema for [{0}]", vs.ViewName);
                }
                // while
                // using

            }
 // using

            var ds = new DatabaseSchema {Tables = tables, Views = views};
            return ds;
        }

        /// <summary>
        /// Removes the foreign keys that reference tables which are not converted. SQLite rejects any change
        /// of a table with such a foreign key.
        /// </summary>
        private static void RemoveForeignKeysToMissingTables(List<TableSchema> tables)
        {
            var names = tables.Select(table => table.TableName).ToHashSet(StringComparer.OrdinalIgnoreCase);
            foreach (var table in tables)
            {
                foreach (var key in table.ForeignKeys.Where(key => !names.Contains(key.ForeignTableName)))
                {
                    _log.WarnFormat(
                        "removed foreign key [{0}].[{1}], because table [{2}] is not converted",
                        table.TableName,
                        string.Join(", ", key.Columns.Select(column => column.ColumnName)),
                        key.ForeignTableName);
                }

                table.ForeignKeys.RemoveAll(key => !names.Contains(key.ForeignTableName));
            }
        }

        /// <summary>
        /// Convenience method for checking if the conversion progress needs to be cancelled.
        /// </summary>
        private static void CheckCancelled()
        {
            if (_cancelled)
                throw new OperationCanceledException("User cancelled the conversion");
        }

        /// <summary>
        /// Creates a TableSchema object using the specified SQL Server connection
        /// and the name of the table for which we need to create the schema.
        /// </summary>
        /// <param name="conn">The SQL Server connection to use</param>
        /// <param name="tableName">The name of the table for which we wants to create the table schema.</param>
        /// <returns>A table schema object that represents our knowledge of the table schema</returns>
        private static TableSchema CreateTableSchema(SqlConnection conn, string tableName, string tschma)
        {
            var res = new TableSchema
                          {
                              TableName = tableName, TableSchemaName = tschma, Columns = []
                          };
            var cmd = new SqlCommand(
                "SELECT COLUMN_NAME,COLUMN_DEFAULT,IS_NULLABLE,DATA_TYPE,  (columnproperty(object_id(QUOTENAME(TABLE_SCHEMA) + '.' + QUOTENAME(TABLE_NAME)), COLUMN_NAME, 'IsIdentity')) AS [IDENT], CHARACTER_MAXIMUM_LENGTH AS CSIZE FROM INFORMATION_SCHEMA.COLUMNS WHERE TABLE_NAME = @tableName ORDER BY ORDINAL_POSITION ASC",
                conn);
            cmd.Parameters.AddWithValue("@tableName", tableName);
            using (var reader = cmd.ExecuteReader())
            {
                while (reader.Read())
                {
                    var tmp = reader["COLUMN_NAME"];
                    if (tmp is DBNull)
                        continue;
                    var colName = (string) reader["COLUMN_NAME"];

                    tmp = reader["COLUMN_DEFAULT"];
                    string colDefault;
                    if (tmp is DBNull)
                        colDefault = string.Empty;
                    else
                        colDefault = (string) tmp;

                    tmp = reader["IS_NULLABLE"];
                    var isNullable = ((string) tmp == "YES");
                    var dataType = (string) reader["DATA_TYPE"];
                    var isIdentity = false;
                    if (reader["IDENT"] != DBNull.Value)
                        isIdentity = (int) reader["IDENT"] == 1;
                    var length = reader["CSIZE"] != DBNull.Value ? Convert.ToInt32(reader["CSIZE"]) : 0;

                    ValidateDataType(dataType);

                    switch (dataType)
                    {
                        // Note that not all data type names need to be converted because
                        // SQLite establishes type affinity by searching certain strings
                        // in the type name. For example - everything containing the string
                        // 'int' in its type name will be assigned an INTEGER affinity
                        case "timestamp":
                            dataType = "blob";
                            break;
                        case "datetime":
                        case "smalldatetime":
                        case "date":
                        case "datetime2":
                            dataType = "datetime";
                            break;
                        case "decimal":
                        case "money":
                        case "smallmoney":
                            dataType = "numeric";
                            break;
                        case "binary":
                        case "varbinary":
                        case "image":
                            dataType = "blob";
                            break;
                        case "tinyint":
                            dataType = "smallint";
                            break;
                        case "bigint":
                            dataType = "integer";
                            break;
                        case "sql_variant":
                            dataType = "blob";
                            break;
                        case "xml":
                            dataType = "varchar";
                            break;
                        case "uniqueidentifier":
                            dataType = "guid";
                            break;
                        case "ntext":
                            dataType = "text";
                            break;
                        case "nchar":
                            dataType = "char";
                            break;
                    }

                    if (dataType == "bit" || dataType == "int")
                    {
                        switch (colDefault)
                        {
                            case "('False')":
                                colDefault = "(0)";
                                break;
                            case "('True')":
                                colDefault = "(1)";
                                break;
                        }
                    }

                    colDefault = FixDefaultValueString(colDefault);

                    var col = new ColumnSchema
                                  {
                                      ColumnName = colName,
                                      ColumnType = dataType,
                                      Length = length,
                                      IsNullable = isNullable,
                                      IsIdentity = isIdentity,
                                      DefaultValue = AdjustDefaultValue(colDefault)
                                  };
                    res.Columns.Add(col);
                }
 // while
            }
 // using

            // Find PRIMARY KEY information
            var cmd2 = new SqlCommand("EXEC sp_pkeys @table_name, @table_owner", conn);
            cmd2.Parameters.AddWithValue("@table_name", tableName);
            cmd2.Parameters.AddWithValue("@table_owner", tschma);
            using (var reader = cmd2.ExecuteReader())
            {
                res.PrimaryKey = [];
                while (reader.Read())
                {
                    var colName = (string) reader["COLUMN_NAME"];
                    res.PrimaryKey.Add(colName);
                }
 // while
            }
 // using

            // Find COLLATE information for all columns in the table
            var cmd4 = new SqlCommand("EXEC sp_tablecollations @tablename", conn);
            cmd4.Parameters.AddWithValue("@tablename", $"{tschma}.{tableName}");
            using (var reader = cmd4.ExecuteReader())
            {
                while (reader.Read())
                {
                    bool? isCaseSensitive = null;
                    var colName = (string) reader["name"];
                    if (reader["tds_collation"] != DBNull.Value)
                    {
                        var mask = (byte[]) reader["tds_collation"];
                        isCaseSensitive = (mask[2] & 0x10) == 0;
                    }

                    if (isCaseSensitive.HasValue)
                    {
                        // Update the corresponding column schema.
                        foreach (var csc in res.Columns)
                        {
                            if (csc.ColumnName == colName)
                            {
                                csc.IsCaseSensitive = isCaseSensitive;
                                break;
                            }
                        }

                    }
                }
            }

            try
            {
                // Find index information
                var cmd3 = new SqlCommand("exec sp_helpindex @objname", conn);
                cmd3.Parameters.AddWithValue("@objname", $"{tschma}.{tableName}");
                using var reader = cmd3.ExecuteReader();
                res.Indexes = [];
                while (reader.Read())
                {
                    var indexName = (string) reader["index_name"];
                    var desc = (string) reader["index_description"];
                    var keys = (string) reader["index_keys"];

                    // Don't add the index if it is actually a primary key index
                    if (desc.Contains("primary key"))
                        continue;

                    var index = BuildIndexSchema(indexName, desc, keys);
                    res.Indexes.Add(index);
                }
            }
            catch (Exception ex)
            {
                _log.Warn(string.Format("failed to read index information for table [{0}]", tableName), ex);
            }

            return res;
        }

        /// <summary>
        /// Small validation method to make sure we don't miss anything without getting
        /// an exception.
        /// </summary>
        /// <param name="dataType">The datatype to validate.</param>
        private static void ValidateDataType(string dataType)
        {
            if (dataType == "int" || dataType == "smallint" || dataType == "bit" || dataType == "float"
                || dataType == "real" || dataType == "nvarchar" || dataType == "varchar" || dataType == "timestamp"
                || dataType == "varbinary" || dataType == "image" || dataType == "text" || dataType == "ntext"
                || dataType == "bigint" || dataType == "char" || dataType == "numeric" || dataType == "binary"
                || dataType == "smalldatetime" || dataType == "smallmoney" || dataType == "money"
                || dataType == "tinyint" || dataType == "uniqueidentifier" || dataType == "xml"
                || dataType == "sql_variant" || dataType == "datetime2" || dataType == "date" || dataType == "time"
                || dataType == "decimal" || dataType == "nchar" || dataType == "datetime")
            {
                return;
            }

            throw new NotSupportedException($"Validation failed for data type [{dataType}]");
        }

        /// <summary>
        /// Does some necessary adjustments to a value string that appears in a column DEFAULT
        /// clause.
        /// </summary>
        /// <param name="colDefault">The original default value string (as read from SQL Server).</param>
        /// <returns>Adjusted DEFAULT value string (for SQLite)</returns>
        private static string FixDefaultValueString(string colDefault)
        {
            var replaced = false;
            var res = colDefault.Trim();

            // Find first/last indexes in which to search
            var first = -1;
            var last = -1;
            for (var i = 0; i < res.Length; i++)
            {
                if (res[i] == '\'' && first == -1)
                    first = i;
                if (res[i] == '\'' && first != -1 && i > last)
                    last = i;
            }
 // for

            if (first != -1 && last > first)
                return res.Substring(first, last - first + 1);

            var sb = new StringBuilder();
            foreach (var t in res.Where(t => t != '(' && t != ')'))
            {
                sb.Append(t);
                replaced = true;
            }

            return replaced ? $"({sb})" : sb.ToString();
        }



        /// <summary>
        /// Add foreign key schema object from the specified components (Read from SQL Server).
        /// </summary>
        /// <param name="conn">The SQL Server connection to use</param>
        /// <param name="ts">The table schema to whom foreign key schema should be added to</param>
        private static void CreateForeignKeySchema(SqlConnection conn, TableSchema ts)
        {
            ts.ForeignKeys = [];

            // A foreign key with several columns has one row per column.
            using var cmd = new SqlCommand(
                @"SELECT FK.name AS ConstraintName, C.name AS ColumnName, RT.name AS ForeignTableName, RC.name AS ForeignColumnName, FK.delete_referential_action_desc AS DeleteRule
FROM sys.foreign_keys FK
INNER JOIN sys.tables T ON T.object_id = FK.parent_object_id
INNER JOIN sys.schemas S ON S.schema_id = T.schema_id
INNER JOIN sys.tables RT ON RT.object_id = FK.referenced_object_id
INNER JOIN sys.foreign_key_columns FKC ON FKC.constraint_object_id = FK.object_id
INNER JOIN sys.columns C ON C.object_id = FKC.parent_object_id AND C.column_id = FKC.parent_column_id
INNER JOIN sys.columns RC ON RC.object_id = FKC.referenced_object_id AND RC.column_id = FKC.referenced_column_id
WHERE T.name = @tableName AND S.name = @schemaName
ORDER BY FK.object_id, FKC.constraint_column_id",
                conn);
            cmd.Parameters.AddWithValue("@tableName", ts.TableName);
            cmd.Parameters.AddWithValue("@schemaName", ts.TableSchemaName);

            using var reader = cmd.ExecuteReader();
            string previousName = null;
            while (reader.Read())
            {
                var name = (string) reader["ConstraintName"];
                if (name != previousName)
                {
                    ts.ForeignKeys.Add(
                        new ForeignKeySchema
                        {
                            TableName = ts.TableName,
                            ForeignTableName = (string) reader["ForeignTableName"],
                            CascadeOnDelete = (string) reader["DeleteRule"] == "CASCADE"
                        });
                    previousName = name;
                }

                ts.ForeignKeys[^1].Columns.Add(
                    new ForeignKeyColumn((string) reader["ColumnName"], (string) reader["ForeignColumnName"]));
            }
        }

        /// <summary>
        /// Builds an index schema object from the specified components (Read from SQL Server).
        /// </summary>
        /// <param name="indexName">The name of the index</param>
        /// <param name="desc">The description of the index</param>
        /// <param name="keys">Key columns that are part of the index.</param>
        /// <returns>An index schema object that represents our knowledge of the index</returns>
        private static IndexSchema BuildIndexSchema(string indexName, string desc, string keys)
        {
            var res = new IndexSchema {IndexName = indexName};

            // Determine if this is a unique index or not.
            var descParts = desc.Split(',');
            if (descParts.Any(p => p.Trim().Contains("unique")))
            {
                res.IsUnique = true;
            }

            // Get all key names and check if they are ASCENDING or DESCENDING
            res.Columns = [];
            var keysParts = keys.Split(',');
            foreach (var p in keysParts)
            {
                var m = _keyRx.Match(p.Trim());
                if (!m.Success)
                {
                    throw new FormatException($"Illegal key name [{p}] in index [{indexName}]");
                }

                var key = m.Groups[1].Value;
                var ic = new IndexColumn
                             {
                                 ColumnName = key, IsAscending = !m.Groups[2].Success
                             };

                res.Columns.Add(ic);
            }

            return res;
        }

        /// <summary>
        /// More adjustments for the DEFAULT value clause.
        /// </summary>
        /// <param name="val">The value to adjust</param>
        /// <returns>Adjusted DEFAULT value string</returns>
        private static string AdjustDefaultValue(string val)
        {
            if (string.IsNullOrEmpty(val))
            {
                return val;
            }

            var m = _defaultValueRx.Match(val);
            return m.Success ? m.Groups[1].Value : val;
        }

        /// <summary>
        /// Creates SQLite connection string from the specified DB file path.
        /// </summary>
        /// <param name="sqlitePath">The path to the SQLite database file.</param>
        /// <returns>SQLite connection string</returns>
        private static string CreateSQLiteConnectionString(string sqlitePath)
        {
            var builder = new SQLiteConnectionStringBuilder
                              {
                                  DataSource = sqlitePath
                              };
            builder.PageSize = 4096;
            builder.UseUTF16Encoding = true;

            // Tables are copied in any order, so child rows may be added before their parent rows.
            builder.ForeignKeys = false;
            var connstring = builder.ConnectionString;

            return connstring;
        }

        private static void AddTriggersForForeignKeys(
            string sqlitePath,
            IEnumerable<TableSchema> schema)
        {
            // Connect to the newly created database
            var sqliteConnString = CreateSQLiteConnectionString(sqlitePath);
            using (var conn = new SQLiteConnection(sqliteConnString))
            {
                conn.Open();

                // foreach
                foreach (var dt in schema)
                {
                    AddTableTriggers(conn, dt);
                }
            }

            _log.Debug("finished adding triggers to schema");
        }

        private static void AddTableTriggers(SQLiteConnection conn, TableSchema dt)
        {
            var triggers = TriggerBuilder.GetForeignKeyTriggers(dt);
            foreach (var trigger in triggers)
            {
                using var cmd = new SQLiteCommand(WriteTriggerSchema(trigger), conn);
                cmd.ExecuteNonQuery();
            }
        }

        /// <summary>
        /// Gets a create script for the triggerSchema in sqlite syntax
        /// </summary>
        /// <param name="ts">Trigger to script</param>
        /// <returns>Executable script</returns>
        public static string WriteTriggerSchema(TriggerSchema ts)
        {
            return $@"CREATE TRIGGER [{ts.Name}] {ts.Type} {ts.Event} ON [{ts.Table}] BEGIN {ts.Body} END;";
        }

        private static bool _cancelled;

        private static readonly Regex _keyRx = KeyRx();

        private static readonly Regex _defaultValueRx = DefaultValueRx();

        private static readonly ILog _log = LogManager.GetLogger(typeof(SqlServerToSQLite));

        [GeneratedRegex(@"(([a-zA-Z_�������0-9\.]|(\s+))+)(\(\-\))?")]
        private static partial Regex KeyRx();

        [GeneratedRegex(@"N\'([^\']*)\'")]
        private static partial Regex DiscardRx();

        [GeneratedRegex(@"\(([^\)]*)\)")]
        private static partial Regex StripParensRx();

        [GeneratedRegex(@"dbo\.", RegexOptions.IgnoreCase | RegexOptions.Compiled, "de-DE")]
        private static partial Regex RemoveDboRx();

        [GeneratedRegex(@"\(N(\'.*\')\)")]
        private static partial Regex DefaultValueRx();
    }

    /// <summary>
    /// This handler is called whenever a progress is made in the conversion process.
    /// </summary>
    /// <param name="done">TRUE indicates that the entire conversion process is finished.</param>
    /// <param name="success">TRUE indicates that the current step finished successfully.</param>
    /// <param name="percent">Progress percent (0-100)</param>
    /// <param name="msg">A message that accompanies the progress.</param>
    public delegate void SqlConversionHandler(bool done, bool success, int percent, string msg);

    /// <summary>
    /// This handler allows the user to change which tables get converted from SQL Server
    /// to SQLite.
    /// </summary>
    /// <param name="schema">The original SQL Server DB schema</param>
    /// <returns>The same schema minus any table we don't want to convert.</returns>
    public delegate List<TableSchema> SqlTableSelectionHandler(List<TableSchema> schema);

    /// <summary>
    /// This handler is called in order to handle the case when copying the SQL Server view SQL
    /// statement is not enough and the user needs to either update the view definition himself
    /// or discard the view definition from the generated SQLite database.
    /// </summary>
    /// <param name="vs">The problematic view definition</param>
    /// <returns>The updated view definition, or NULL in case the view should be discarded</returns>
    public delegate string FailedViewDefinitionHandler(ViewSchema vs);
}