namespace Tests
{
    using System;
    using System.Collections.Generic;
    using System.Data.SQLite;
    using System.IO;
    using System.Linq;
    using System.Threading;

    using DbAccess;

    using Microsoft.Data.SqlClient;

    using Xunit;

    /// <summary>
    /// A temporary SQL Server database and the SQLite file it is converted to. The test is skipped if the
    /// environment variable MSSQL_TEST_CONNECTION does not contain the connection string of a SQL Server.
    /// </summary>
    public sealed class TestDatabase : IDisposable
    {
        private static readonly Lazy<string> _server = new(WaitForServer);

        private readonly string _name = $"mssql2sqlite_{Guid.NewGuid():N}";

        private readonly DirectoryInfo _directory = Directory.CreateTempSubdirectory("mssql2sqlite");

        public TestDatabase(params string[] statements)
        {
            Assert.SkipWhen(_server.Value == null, "MSSQL_TEST_CONNECTION is not set");

            Execute(_server.Value, $"CREATE DATABASE [{this._name}]");
            foreach (var statement in statements)
            {
                Execute(this.ConnectionString, statement);
            }
        }

        public string SqlitePath => Path.Combine(this._directory.FullName, "result.db");

        /// <summary>
        /// Gets the message that the user sees at the end of the conversion.
        /// </summary>
        public string Message { get; private set; }

        public IEnumerable<string> Files => this._directory.GetFiles().Select(file => file.Name);

        private string ConnectionString =>
            new SqlConnectionStringBuilder(_server.Value) { InitialCatalog = this._name }.ConnectionString;

        /// <summary>
        /// Converts the database and returns NULL on success or else the error message.
        /// </summary>
        /// <param name="triggers">Whether to create triggers.</param>
        /// <param name="include">Selects the tables to convert.</param>
        /// <param name="progress">Is called with each progress message.</param>
        /// <param name="views">Corrects the failed views. Views are only converted if this is not NULL.</param>
        public string Convert(
            bool triggers = false,
            Func<TableSchema, bool> include = null,
            Action<string> progress = null,
            Func<ViewSchema, string> views = null)
        {
            using var finished = new ManualResetEventSlim();
            string error = null;
            SqlServerToSQLite.ConvertSqlServerToSQLiteDatabase(
                this.ConnectionString,
                this.SqlitePath,
                (done, success, _, message) =>
                {
                    if (!done)
                    {
                        progress?.Invoke(message);
                        return;
                    }

                    error = success ? null : message;
                    this.Message = message;
                    finished.Set();
                },
                tables => tables.Where(include ?? (_ => true)).ToList(),
                view => views?.Invoke(view),
                triggers,
                views != null);

            Assert.True(finished.Wait(TimeSpan.FromMinutes(2)), "The conversion did not finish");
            return error;
        }

        public object Query(string sql, bool foreignKeys = true)
        {
            using var conn = new SQLiteConnection($"Data Source={this.SqlitePath};Foreign Keys={foreignKeys}");
            conn.Open();
            using var cmd = new SQLiteCommand(sql, conn);
            var result = cmd.ExecuteScalar();
            return result is DBNull ? null : result;
        }

        public void Dispose()
        {
            if (_server.Value != null)
            {
                SqlConnection.ClearAllPools();
                Execute(_server.Value, $"DROP DATABASE IF EXISTS [{this._name}]");
            }

            this._directory.Delete(true);
        }

        private static void Execute(string connectionString, string sql)
        {
            using var conn = new SqlConnection(connectionString);
            conn.Open();
            using var cmd = new SqlCommand(sql, conn);
            cmd.ExecuteNonQuery();
        }

        private static string WaitForServer()
        {
            var connectionString = Environment.GetEnvironmentVariable("MSSQL_TEST_CONNECTION");
            if (string.IsNullOrEmpty(connectionString))
            {
                return null;
            }

            // A server that was started in a container just now needs some time.
            for (var attempt = 1; ; attempt++)
            {
                try
                {
                    Execute(connectionString, "SELECT 1");
                    return connectionString;
                }
                catch (SqlException) when (attempt < 30)
                {
                    Thread.Sleep(2000);
                }
            }
        }
    }
}
