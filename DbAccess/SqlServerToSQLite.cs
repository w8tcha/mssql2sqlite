using System.Linq;

using Microsoft.Data.SqlClient;

namespace DbAccess
{
    using System;
    using System.Collections.Generic;
    using System.Data;
    using System.Data.SQLite;
    using System.Data.SqlTypes;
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
                        _warnings.Clear();
                        ConvertSqlServerDatabaseToSQLiteFile(sqlServerConnString, sqlitePath, handler, selectionHandler, viewFailureHandler, createTriggers, createViews);
                        IsActive = false;
                        handler(true, true, 100, BuildFinishedMessage());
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
            var ds = ReadSqlServerSchema(sqlConnString, handler, selectionHandler, createViews);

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

        /// <summary>
        /// Remembers something that could not be converted exactly, in order to tell the user at the end.
        /// </summary>
        private static void Warn(string message)
        {
            if (_warnings.Contains(message))
            {
                return;
            }

            _warnings.Add(message);
            _log.Warn(message);
        }

        private static string BuildFinishedMessage()
        {
            const int MaxWarnings = 10;
            if (_warnings.Count == 0)
            {
                return "Finished converting database";
            }

            var lines = _warnings.Take(MaxWarnings).Select(warning => $"- {warning}").ToList();
            if (_warnings.Count > MaxWarnings)
            {
                lines.Add($"- {_warnings.Count - MaxWarnings} more, see Logs/converter.log");
            }

            return $"Finished converting database, but not everything could be converted exactly:\n\n{string.Join("\n", lines)}";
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
                CheckSpatialReferences(ssconn, schema[i]);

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
                                insert.Parameters[j].Value = ReadValue(reader, j, schema[i]);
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
        /// Reads a value in the form in which it is stored in the SQLite database.
        /// </summary>
        private static object ReadValue(SqlDataReader reader, int index, TableSchema table)
        {
            var column = table.Columns[index];
            if (reader.IsDBNull(index) || GetDbTypeOfColumn(column) != DbType.Object)
            {
                return CastValueForColumn(reader[index], column);
            }

            // System.Decimal cannot hold all decimal values of SQL Server.
            switch (reader.GetSqlValue(index))
            {
                case SqlDecimal value:
                    return ConvertDecimal(value, table, column);
                case SqlMoney value:
                    return ConvertDecimal(new SqlDecimal(value.Value), table, column);
            }

            return reader[index] switch
                {
                    TimeSpan time => FormatTime(time),
                    DateTimeOffset date => FormatDateTimeOffset(date),
                    var value => value
                };
        }

        /// <summary>
        /// SQLite has integers with 64 bits and floating point numbers, but no exact decimal type.
        /// </summary>
        private static object ConvertDecimal(SqlDecimal value, TableSchema table, ColumnSchema column)
        {
            var text = value.ToString();
            var number = double.Parse(text, NumberStyles.Float, CultureInfo.InvariantCulture);
            try
            {
                var exact = value.Value;
                if (decimal.Truncate(exact) == exact && exact is >= long.MinValue and <= long.MaxValue)
                {
                    return (long) exact;
                }

                if (decimal.TryParse(
                        number.ToString("R", CultureInfo.InvariantCulture),
                        NumberStyles.Float,
                        CultureInfo.InvariantCulture,
                        out var restored) && restored == exact)
                {
                    return number;
                }
            }
            catch (OverflowException)
            {
                // Too many digits to check, and also for a floating point number.
            }

            Warn($"Values in {table.DisplayName}.{column.ColumnName} were rounded to about 16 digits");
            return number;
        }

        private static string FormatTime(TimeSpan time) => time.ToString("c", CultureInfo.InvariantCulture);

        private static string FormatDateTimeOffset(DateTimeOffset date) =>
            date.ToString("yyyy-MM-dd HH:mm:ss.FFFFFFFzzz", CultureInfo.InvariantCulture);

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
                            return FormatTime(time);
                        case DateTimeOffset date:
                            return FormatDateTimeOffset(date);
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
            sb.Append($"INSERT INTO {Names.QuoteSqlite(ts.SqliteName)} (");
            for (var i = 0; i < ts.Columns.Count; i++)
            {
                sb.Append(Names.QuoteSqlite(ts.Columns[i].ColumnName));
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
                case "datetimeoffset":
                    return DbType.String;
                case "float":
                    return DbType.Double;
                case "real":
                    return DbType.Single;
                case "blob":
                    return DbType.Binary;
                case "numeric":
                    return DbType.Object; // Integers or floating point numbers, see ConvertDecimal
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
                var name = Names.QuoteSqlServer(ts.Columns[i].ColumnName);

                // The client cannot read these types, so let the server convert them to text.
                sb.Append(IsClrType(ts.Columns[i].SqlServerType) ? $"{name}.ToString()" : name);
                if (i < ts.Columns.Count - 1)
                {
                    sb.Append(", ");
                }
            }

            sb.Append($" FROM {Names.QuoteSqlServer(ts.TableSchemaName)}.{Names.QuoteSqlServer(ts.TableName)}");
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
                    // Views may use other views, so create all of them before checking any.
                    var created = new List<ViewSchema>();
                    foreach (var vs in schema.Views)
                    {
                        CheckCancelled();
                        var error = TryCreateView(conn, vs, false);
                        if (error != null && !AskForView(conn, vs, error, false, viewFailureHandler))
                        {
                            continue;
                        }

                        created.Add(vs);
                    }

                    foreach (var vs in created)
                    {
                        CheckCancelled();
                        var error = CheckView(conn, vs);
                        if (error == null && vs.JoinsTextWithPlus)
                        {
                            error = ViewConverter.ConcatenationError;
                        }

                        if (error != null)
                        {
                            Execute(conn, $"DROP VIEW {Names.QuoteSqlite(vs.SqliteName)}");
                            if (!AskForView(conn, vs, error, true, viewFailureHandler))
                            {
                                continue;
                            }
                        }

                        count++;
                        handler(
                            false,
                            true,
                            50 + (int)(count * 50.0 / created.Count),
                            $"Added view {vs.ViewName} to the SQLite database");

                        _log.DebugFormat("added schema for SQLite view [{0}]", vs.ViewName);
                    }
                }
            }

            _log.Debug("finished adding all table/view schemas for SQLite database");
        }

        /// <summary>
        /// Lets the user correct the definition of a view until it can be created.
        /// </summary>
        /// <returns>False if the user discarded the view.</returns>
        private static bool AskForView(
            SQLiteConnection conn,
            ViewSchema vs,
            string error,
            bool check,
            FailedViewDefinitionHandler handler)
        {
            while (error != null)
            {
                var sql = handler?.Invoke(
                    new ViewSchema { ViewName = vs.ViewName, ViewSQL = vs.ViewSQL, Error = error });
                CheckCancelled();
                if (sql == null)
                {
                    Warn($"View {vs.ViewName} was not converted: {error.ReplaceLineEndings(" ")}");
                    return false;
                }

                // The user has seen the definition, so do not warn about it again.
                vs.ViewSQL = sql;
                vs.JoinsTextWithPlus = false;
                error = TryCreateView(conn, vs, check);
            }

            return true;
        }

        /// <returns>The error message, or NULL if the view was created.</returns>
        private static string TryCreateView(SQLiteConnection conn, ViewSchema vs, bool check)
        {
            _log.InfoFormat("\n\n{0}\n\n", vs.ViewSQL);

            using var tx = conn.BeginTransaction();
            string error;
            try
            {
                Execute(conn, vs.ViewSQL);

                // The definition may contain another name, for example if the view was renamed.
                using var cmd = new SQLiteCommand(
                    "SELECT name FROM sqlite_master WHERE type = 'view' ORDER BY rowid DESC LIMIT 1",
                    conn);
                vs.SqliteName = (string) cmd.ExecuteScalar();
                error = vs.SqliteName == null ? "The definition does not create a view" : null;
                if (error == null && check)
                {
                    error = CheckView(conn, vs);
                }
            }
            catch (SQLiteException ex)
            {
                error = ex.Message;
            }

            if (error == null)
            {
                tx.Commit();
            }
            else
            {
                RollbackAfterError(tx);
            }

            return error;
        }

        /// <summary>
        /// Checks if a view can be used, as SQLite creates views without checking the names in them.
        /// </summary>
        /// <returns>The error message, or NULL if there is none.</returns>
        private static string CheckView(SQLiteConnection conn, ViewSchema vs)
        {
            try
            {
                using var cmd = new SQLiteCommand($"SELECT * FROM {Names.QuoteSqlite(vs.SqliteName)} LIMIT 0", conn);
                using var reader = cmd.ExecuteReader();
                return null;
            }
            catch (SQLiteException ex)
            {
                return ex.Message;
            }
        }

        private static void Execute(SQLiteConnection conn, string sql)
        {
            using var cmd = new SQLiteCommand(sql, conn);
            cmd.ExecuteNonQuery();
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

            sb.Append($"CREATE TABLE {Names.QuoteSqlite(ts.SqliteName)} (\n");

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
                    sb.Append(Names.QuoteSqlite(ts.PrimaryKey[i]));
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
                    var columns = string.Join(", ", foreignKey.Columns.Select(column => Names.QuoteSqlite(column.ColumnName)));
                    var foreignColumns = string.Join(
                        ", ",
                        foreignKey.Columns.Select(column => Names.QuoteSqlite(column.ForeignColumnName)));
                    var stmt =
                        $"    FOREIGN KEY ({columns})\n        REFERENCES {Names.QuoteSqlite(foreignKey.ForeignTableName)}({foreignColumns}){BuildActions(foreignKey)}";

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
                    var stmt = BuildCreateIndex(ts.SqliteName, t);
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
            sb.Append($"INDEX {Names.QuoteSqlite(indexSchema.IndexName)}\n");
            sb.Append($"ON {Names.QuoteSqlite(tableName)}\n");
            sb.Append('(');
            for (var i = 0; i < indexSchema.Columns.Count; i++)
            {
                sb.Append(Names.QuoteSqlite(indexSchema.Columns[i].ColumnName));
                if (!indexSchema.Columns[i].IsAscending)
                    sb.Append(" DESC");
                if (i < indexSchema.Columns.Count - 1)
                    sb.Append(", ");
            }
 // for

            sb.Append(')');
            if (indexSchema.Filter != null)
            {
                sb.Append($"\nWHERE {indexSchema.Filter}");
            }

            return sb.ToString();
        }

        private static string BuildActions(ForeignKeySchema foreignKey)
        {
            return $"{BuildAction("DELETE", foreignKey.DeleteAction)}{BuildAction("UPDATE", foreignKey.UpdateAction)}";

            static string BuildAction(string name, ForeignKeyAction action) =>
                action switch
                    {
                        ForeignKeyAction.Cascade => $" ON {name} CASCADE",
                        ForeignKeyAction.SetNull => $" ON {name} SET NULL",
                        ForeignKeyAction.SetDefault => $" ON {name} SET DEFAULT",
                        _ => string.Empty
                    };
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
            sb.Append($"\t{Names.QuoteSqlite(col.ColumnName)}\t");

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
            else if (col.ColumnType != "sql_variant")
            {
                // A column without type keeps the type of each value, as sql_variant does.
                sb.Append(col.ColumnType == "int" ? "integer" : col.ColumnType);

                if (col.Length > 0)
                    sb.Append($"({col.Length})");
            }

            if (!col.IsNullable)
                sb.Append(" NOT NULL");

            if (col.IsCaseSensitive.HasValue && !col.IsCaseSensitive.Value)
                sb.Append(" COLLATE NOCASE");

            if (col.DefaultValue != null)
                sb.Append($" DEFAULT {col.DefaultValue}");

            return sb.ToString();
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
            SqlTableSelectionHandler selectionHandler,
            bool createViews)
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
            }

            ResolveForeignKeys(tables);

            // Continue and read all of the views in the database
            var views = new List<ViewSchema>();
            using (var conn = new SqlConnection(connString))
            {
                conn.Open();

                // INFORMATION_SCHEMA.VIEWS cuts off long definitions. Views used by others are usually older.
                using var cmd = new SqlCommand(
                    @"SELECT V.name AS ViewName, M.definition AS Definition,
  CASE WHEN EXISTS (SELECT 1 FROM sys.columns C WHERE C.object_id = V.object_id AND C.collation_name IS NOT NULL) THEN 1 ELSE 0 END AS ReturnsText
FROM sys.views V
LEFT JOIN sys.sql_modules M ON M.object_id = V.object_id
WHERE V.is_ms_shipped = 0
ORDER BY V.create_date, V.object_id",
                    conn);
                using var reader = cmd.ExecuteReader();
                var textColumns = tables.SelectMany(table => table.Columns)
                    .Where(column => column.IsCaseSensitive.HasValue)
                    .Select(column => column.ColumnName)
                    .ToHashSet(StringComparer.OrdinalIgnoreCase);
                while (reader.Read())
                {
                    CheckCancelled();
                    var name = (string) reader["ViewName"];
                    if (reader["Definition"] == DBNull.Value)
                    {
                        if (createViews)
                        {
                            Warn($"View {name} was not converted, because its definition is encrypted or not accessible");
                        }

                        continue;
                    }

                    var sql = ViewConverter.RemoveDefaultSchema((string) reader["Definition"]);
                    views.Add(
                        new ViewSchema
                        {
                            ViewName = name,
                            ViewSQL = sql,
                            JoinsTextWithPlus = ViewConverter.JoinsTextWithPlus(
                                sql,
                                (int) reader["ReturnsText"] == 1,
                                textColumns)
                        });
                    handler(false, true, 50, $"Parsed view {name}");

                    _log.DebugFormat("parsed view schema for [{0}]", name);
                }
            }

            AssignIndexNames(tables, views);

            var ds = new DatabaseSchema {Tables = tables, Views = views};
            return ds;
        }

        /// <summary>
        /// Chooses the table names in SQLite, which has no schemas.
        /// </summary>
        private static void AssignTableNames(List<TableSchema> tables)
        {
            var usedNames = Names.CreateSet();
            foreach (var group in tables.GroupBy(table => table.TableName, StringComparer.OrdinalIgnoreCase))
            {
                // Views refer to the tables of the default schema without their schema.
                var plain = group.Count() == 1
                                ? group.First()
                                : group.FirstOrDefault(table => table.TableSchemaName == "dbo");
                if (plain != null)
                {
                    plain.SqliteName = Names.MakeUnique(plain.TableName, usedNames);
                }
            }

            foreach (var table in tables.Where(table => table.SqliteName == null))
            {
                table.SqliteName = Names.MakeUnique($"{table.TableSchemaName}_{table.TableName}", usedNames);
                Warn($"Table {table.DisplayName} was named {table.SqliteName}, because its name exists in several schemas");
            }
        }

        /// <summary>
        /// Index names must be unique in the whole SQLite database, and also differ from tables and views.
        /// </summary>
        private static void AssignIndexNames(List<TableSchema> tables, List<ViewSchema> views)
        {
            var usedNames = Names.CreateSet();
            usedNames.UnionWith(tables.Select(table => table.SqliteName));
            usedNames.UnionWith(views.Select(view => view.ViewName));
            foreach (var table in tables)
            {
                foreach (var index in table.Indexes)
                {
                    index.IndexName = Names.MakeUnique($"{table.SqliteName}_{index.IndexName}", usedNames);
                }
            }
        }

        /// <summary>
        /// Lets the foreign keys use the table names in SQLite, and removes those that reference tables which
        /// are not converted. SQLite rejects any change of a table with such a foreign key.
        /// </summary>
        private static void ResolveForeignKeys(List<TableSchema> tables)
        {
            AssignTableNames(tables);

            var names = tables.ToDictionary(table => (table.TableSchemaName, table.TableName), table => table.SqliteName);
            foreach (var table in tables)
            {
                table.ForeignKeys.RemoveAll(
                    key =>
                    {
                        if (names.ContainsKey((key.ForeignTableSchemaName, key.ForeignTableName)))
                        {
                            return false;
                        }

                        _log.WarnFormat(
                            "removed foreign key [{0}].[{1}], because table [{2}] is not converted",
                            table.TableName,
                            string.Join(", ", key.Columns.Select(column => column.ColumnName)),
                            key.ForeignTableName);
                        return true;
                    });

                foreach (var key in table.ForeignKeys)
                {
                    key.TableName = table.SqliteName;
                    key.ForeignTableName = names[(key.ForeignTableSchemaName, key.ForeignTableName)];
                }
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
                "SELECT COLUMN_NAME,COLUMN_DEFAULT,IS_NULLABLE,DATA_TYPE,  (columnproperty(object_id(QUOTENAME(TABLE_SCHEMA) + '.' + QUOTENAME(TABLE_NAME)), COLUMN_NAME, 'IsIdentity')) AS [IDENT], CHARACTER_MAXIMUM_LENGTH AS CSIZE, COLLATION_NAME FROM INFORMATION_SCHEMA.COLUMNS WHERE TABLE_NAME = @tableName AND TABLE_SCHEMA = @schemaName ORDER BY ORDINAL_POSITION ASC",
                conn);
            cmd.Parameters.AddWithValue("@tableName", tableName);
            cmd.Parameters.AddWithValue("@schemaName", tschma);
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
                    var length = reader["CSIZE"] != DBNull.Value && !IsClrType(dataType)
                                     ? Convert.ToInt32(reader["CSIZE"])
                                     : 0;

                    ValidateDataType(dataType);
                    var sqlServerType = dataType;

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
                        case "xml":
                            dataType = "varchar";
                            break;
                        case "uniqueidentifier":
                            dataType = "guid";
                            break;
                        case "ntext":
                        case "geography":
                        case "geometry":
                        case "hierarchyid":
                            dataType = "text";
                            break;
                        case "nchar":
                            dataType = "char";
                            break;
                    }

                    if (!DefaultValueConverter.TryConvert(colDefault, sqlServerType, out var defaultValue))
                    {
                        Warn($"Default value {colDefault} of {res.DisplayName}.{colName} was not converted");
                    }

                    var collation = reader["COLLATION_NAME"] as string;
                    var col = new ColumnSchema
                                  {
                                      ColumnName = colName,
                                      ColumnType = dataType,
                                      SqlServerType = sqlServerType,
                                      IsCaseSensitive = collation == null
                                                            ? null
                                                            : !collation.Contains("_CI", StringComparison.OrdinalIgnoreCase),
                                      Length = length,
                                      IsNullable = isNullable,
                                      IsIdentity = isIdentity,
                                      DefaultValue = defaultValue
                                  };
                    res.Columns.Add(col);
                }
 // while
            }
 // using

            ReadIndexes(conn, res);

            return res;
        }

        /// <summary>
        /// Reads the primary key and the indexes of a table.
        /// </summary>
        private static void ReadIndexes(SqlConnection conn, TableSchema ts)
        {
            ts.PrimaryKey = [];
            ts.Indexes = [];

            // Only clustered, nonclustered and hash indexes exist in SQLite. An index has one row per column.
            using var cmd = new SqlCommand(
                @"SELECT I.name AS IndexName, I.is_primary_key AS IsPrimaryKey, I.is_unique AS IsUnique, I.filter_definition AS Filter, C.name AS ColumnName, IC.is_descending_key AS IsDescending
FROM sys.indexes I
INNER JOIN sys.tables T ON T.object_id = I.object_id
INNER JOIN sys.schemas S ON S.schema_id = T.schema_id
INNER JOIN sys.index_columns IC ON IC.object_id = I.object_id AND IC.index_id = I.index_id
INNER JOIN sys.columns C ON C.object_id = IC.object_id AND C.column_id = IC.column_id
WHERE T.name = @tableName AND S.name = @schemaName AND I.type IN (1, 2, 7) AND I.is_disabled = 0 AND I.is_hypothetical = 0 AND IC.key_ordinal > 0
ORDER BY I.index_id, IC.key_ordinal",
                conn);
            cmd.Parameters.AddWithValue("@tableName", ts.TableName);
            cmd.Parameters.AddWithValue("@schemaName", ts.TableSchemaName);

            using var reader = cmd.ExecuteReader();
            IndexSchema index = null;
            while (reader.Read())
            {
                var columnName = (string) reader["ColumnName"];
                if ((bool) reader["IsPrimaryKey"])
                {
                    ts.PrimaryKey.Add(columnName);
                    continue;
                }

                var indexName = (string) reader["IndexName"];
                if (index?.IndexName != indexName)
                {
                    index = new IndexSchema { IndexName = indexName, IsUnique = (bool) reader["IsUnique"], Columns = [] };
                    SetFilter(ts, index, reader["Filter"] as string);
                    ts.Indexes.Add(index);
                }

                index.Columns.Add(
                    new IndexColumn { ColumnName = columnName, IsAscending = !(bool) reader["IsDescending"] });
            }
        }

        private static void SetFilter(TableSchema ts, IndexSchema index, string filter)
        {
            if (filter == null)
            {
                return;
            }

            index.Filter = IndexFilterConverter.Convert(filter, ts.Columns);
            if (index.Filter != null || !index.IsUnique)
            {
                return;
            }

            // Without the filter, the index would reject valid rows.
            index.IsUnique = false;
            Warn($"Index {index.IndexName} of {ts.DisplayName} is not unique, because its filter {filter} was not converted");
        }

        private static bool IsClrType(string dataType) => dataType is "geography" or "geometry" or "hierarchyid";

        /// <summary>
        /// The text of a spatial value does not contain its reference system, so report unusual ones.
        /// </summary>
        private static void CheckSpatialReferences(SqlConnection conn, TableSchema ts)
        {
            foreach (var column in ts.Columns.Where(column => column.SqlServerType is "geography" or "geometry"))
            {
                var srid = column.SqlServerType == "geography" ? 4326 : 0;
                var name = Names.QuoteSqlServer(column.ColumnName);
                using var cmd = new SqlCommand(
                    $"SELECT TOP 1 {name}.STSrid FROM {Names.QuoteSqlServer(ts.TableSchemaName)}.{Names.QuoteSqlServer(ts.TableName)} WHERE {name}.STSrid <> {srid}",
                    conn);
                if (cmd.ExecuteScalar() is int other)
                {
                    Warn($"The spatial reference system of {ts.DisplayName}.{column.ColumnName}, such as {other}, was not converted");
                }
            }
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
                || dataType == "decimal" || dataType == "nchar" || dataType == "datetime"
                || dataType == "datetimeoffset" || IsClrType(dataType))
            {
                return;
            }

            throw new NotSupportedException($"Validation failed for data type [{dataType}]");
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
                @"SELECT FK.name AS ConstraintName, C.name AS ColumnName, RT.name AS ForeignTableName, RS.name AS ForeignSchemaName, RC.name AS ForeignColumnName, FK.delete_referential_action AS DeleteAction, FK.update_referential_action AS UpdateAction
FROM sys.foreign_keys FK
INNER JOIN sys.tables T ON T.object_id = FK.parent_object_id
INNER JOIN sys.schemas S ON S.schema_id = T.schema_id
INNER JOIN sys.tables RT ON RT.object_id = FK.referenced_object_id
INNER JOIN sys.schemas RS ON RS.schema_id = RT.schema_id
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
                            ForeignTableSchemaName = (string) reader["ForeignSchemaName"],
                            DeleteAction = (ForeignKeyAction) (byte) reader["DeleteAction"],
                            UpdateAction = (ForeignKeyAction) (byte) reader["UpdateAction"]
                        });
                    previousName = name;
                }

                var columnName = (string) reader["ColumnName"];
                ts.ForeignKeys[^1].Columns.Add(
                    new ForeignKeyColumn(
                        columnName,
                        (string) reader["ForeignColumnName"],
                        ts.Columns.First(column => column.ColumnName == columnName).DefaultValue));
            }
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

                var usedNames = Names.CreateSet();
                foreach (var dt in schema)
                {
                    AddTableTriggers(conn, dt, usedNames);
                }
            }

            _log.Debug("finished adding triggers to schema");
        }

        private static void AddTableTriggers(SQLiteConnection conn, TableSchema dt, ISet<string> usedNames)
        {
            var triggers = TriggerBuilder.GetForeignKeyTriggers(dt, usedNames);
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
            var condition = ts.Condition == null ? string.Empty : $" WHEN {ts.Condition}";
            return
                $"CREATE TRIGGER {Names.QuoteSqlite(ts.Name)} {ts.Type} {ts.Event} ON {Names.QuoteSqlite(ts.Table)}{condition} BEGIN {ts.Body} END;";
        }

        private static bool _cancelled;

        private static readonly List<string> _warnings = [];

        private static readonly ILog _log = LogManager.GetLogger(typeof(SqlServerToSQLite));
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