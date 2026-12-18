namespace Tests
{
    using System;
    using System.Globalization;
    using System.IO;

    using Xunit;

    // The converter keeps its state in static members, so only one conversion can run at a time.
    [Collection("Conversion")]
    public class ConversionTests
    {
        [Fact]
        public void Child_rows_can_be_copied_before_their_parent_rows()
        {
            using var db = new TestDatabase(
                "CREATE TABLE AChild(Id int PRIMARY KEY, Pid int)",
                "CREATE TABLE ZParent(Id int PRIMARY KEY)",
                "ALTER TABLE AChild ADD FOREIGN KEY (Pid) REFERENCES ZParent(Id)",
                "INSERT ZParent VALUES (1); INSERT AChild VALUES (1, 1)");

            Assert.Null(db.Convert(triggers: true));
            Assert.Equal(1L, db.Query("SELECT count(*) FROM AChild JOIN ZParent ON Pid = ZParent.Id"));
            Assert.Null(db.Query("PRAGMA foreign_key_check"));
        }

        [Fact]
        public void Time_values_are_converted_to_text()
        {
            using var db = new TestDatabase(
                "CREATE TABLE T(Id int, V time)",
                "INSERT T VALUES (1, '08:30'), (2, '23:59:59.1234567'), (3, NULL)");

            Assert.Null(db.Convert());
            Assert.Equal("08:30:00", db.Query("SELECT CAST(V AS text) FROM T WHERE Id = 1"));
            Assert.Equal("23:59:59.1234567", db.Query("SELECT CAST(V AS text) FROM T WHERE Id = 2"));
            Assert.Equal(1L, db.Query("SELECT count(*) FROM T WHERE V IS NULL"));
            Assert.Equal("08:30:00", Convert.ToDateTime(db.Query("SELECT V FROM T WHERE Id = 1")).ToString("HH:mm:ss"));
            Assert.Equal(1234567, Convert.ToDateTime(db.Query("SELECT V FROM T WHERE Id = 2")).Ticks % 10_000_000);
        }

        [Fact]
        public void Primary_key_is_kept_if_another_column_is_the_identity()
        {
            using var db = new TestDatabase(
                "CREATE TABLE Country(Id int IDENTITY, Code char(2) PRIMARY KEY)",
                "INSERT Country VALUES ('DE')",
                "DBCC CHECKIDENT ('Country', RESEED, 0)",
                "INSERT Country VALUES ('FR')");

            Assert.Null(db.Convert());
            Assert.Equal("Code", db.Query("SELECT name FROM pragma_table_info('Country') WHERE pk = 1"));
        }

        [Fact]
        public void Identity_primary_key_is_kept()
        {
            using var db = new TestDatabase("CREATE TABLE T(Id int IDENTITY PRIMARY KEY, V int)", "INSERT T VALUES (5)");

            Assert.Null(db.Convert());
            Assert.Equal("Id", db.Query("SELECT name FROM pragma_table_info('T') WHERE pk = 1"));
            Assert.Contains("AUTOINCREMENT", (string)db.Query("SELECT sql FROM sqlite_master WHERE name = 'T'"));
        }

        [Fact]
        public void Columns_with_similar_names_keep_their_values()
        {
            using var db = new TestDatabase(
                "CREATE TABLE T([Unit Price] int, [Unit_Price] int, [Unit-Price] int)",
                "INSERT T VALUES (10, 20, 30)");

            Assert.Null(db.Convert());
            Assert.Equal("10,20,30", db.Query("SELECT [Unit Price] || ',' || [Unit_Price] || ',' || [Unit-Price] FROM T"));
        }

        [Fact]
        public void Referenced_table_can_be_deselected()
        {
            using var db = new TestDatabase(
                "CREATE TABLE Customers(Id int PRIMARY KEY)",
                "CREATE TABLE Orders(Id int PRIMARY KEY, CustomerId int REFERENCES Customers(Id))",
                "INSERT Customers VALUES (1); INSERT Orders VALUES (1, 1)");

            Assert.Null(db.Convert(triggers: true, include: table => table.TableName != "Customers"));
            Assert.Equal(1L, db.Query("SELECT count(*) FROM Orders"));
            Assert.Equal(0L, db.Query("SELECT count(*) FROM pragma_foreign_key_list('Orders')"));
        }

        [Theory]
        [InlineData("en-US")]
        [InlineData("fr-FR")]
        public void Decimal_defaults_do_not_depend_on_the_system_language(string culture)
        {
            using var db = new TestDatabase("CREATE TABLE T(Id int, Rate decimal(5,2) NOT NULL DEFAULT ((0.5)))");

            var previous = CultureInfo.CurrentCulture;
            CultureInfo.CurrentCulture = new CultureInfo(culture);
            try
            {
                Assert.Null(db.Convert());
            }
            finally
            {
                CultureInfo.CurrentCulture = previous;
            }

            Assert.Equal("0.5", db.Query("SELECT dflt_value FROM pragma_table_info('T') WHERE name = 'Rate'"));
        }

        [Fact]
        public void Failed_conversion_keeps_the_existing_file()
        {
            using var db = new TestDatabase("CREATE TABLE T(Id int)", "INSERT T VALUES (1)");
            File.WriteAllText(db.SqlitePath, "existing");

            Assert.Equal(
                "test",
                db.Convert(
                    progress: message =>
                    {
                        if (message.StartsWith("Preparing to insert"))
                        {
                            throw new InvalidOperationException("test");
                        }
                    }));
            Assert.Equal("existing", File.ReadAllText(db.SqlitePath));
            Assert.Equal(["result.db"], db.Files);
        }

        [Fact]
        public void Error_is_not_hidden_by_the_rollback()
        {
            using var db = new TestDatabase("CREATE TABLE T(Id int)", "INSERT T VALUES (1)");

            var error = db.Convert(
                progress: message =>
                {
                    if (message.StartsWith("Finished inserting"))
                    {
                        throw new InvalidOperationException("original error");
                    }
                });

            Assert.Equal("original error", error);
            Assert.Empty(db.Files);
        }

        [Fact]
        public void Existing_file_is_replaced_on_success()
        {
            using var db = new TestDatabase("CREATE TABLE T(Id int)", "INSERT T VALUES (1)");
            File.WriteAllText(db.SqlitePath, "existing");

            Assert.Null(db.Convert());
            Assert.Null(db.Convert());
            Assert.Equal(1L, db.Query("SELECT count(*) FROM T"));
            Assert.Equal(["result.db"], db.Files);
        }
    }
}
