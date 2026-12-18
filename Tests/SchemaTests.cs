namespace Tests
{
    using System.Data.SQLite;
    using System.Linq;

    using Xunit;

    // The converter keeps its state in static members, so only one conversion can run at a time.
    [Collection("Conversion")]
    public class SchemaTests
    {
        [Fact]
        public void Indexes_support_special_column_names_and_directions()
        {
            using var db = new TestDatabase(
                "CREATE TABLE T([Order] int, [Order-Date] int, [Größe] int, [a,b] int, [Price [USD]]] int)",
                "CREATE UNIQUE INDEX I1 ON T([Order-Date], [Größe] DESC, [a,b], [Price [USD]]])",
                "INSERT T VALUES (1, 2, 3, 4, 5)");

            Assert.Null(db.Convert());
            Assert.Equal(
                "Order-Date 0|Größe 1|a,b 0|Price [USD] 0",
                db.Query("SELECT group_concat(name || ' ' || \"desc\", '|') FROM pragma_index_xinfo('T_I1') WHERE key = 1"));
            Assert.Equal(5L, db.Query("SELECT \"Price [USD]\" FROM T"));
        }

        [Fact]
        public void Included_columns_are_not_part_of_the_index()
        {
            using var db = new TestDatabase("CREATE TABLE T(A int, B int)", "CREATE UNIQUE INDEX I ON T(A) INCLUDE (B)");

            Assert.Null(db.Convert());
            Assert.Equal("A", db.Query("SELECT group_concat(name) FROM pragma_index_info('T_I')"));
        }

        [Fact]
        public void Tables_with_the_same_name_in_several_schemas_are_converted()
        {
            using var db = new TestDatabase(
                "CREATE SCHEMA [my-app]",
                "CREATE TABLE dbo.Customer(Id int PRIMARY KEY, Name nvarchar(20))",
                "CREATE TABLE [my-app].Customer(Id int PRIMARY KEY, Region nvarchar(20))",
                "CREATE TABLE [my-app].Invoice(Id int PRIMARY KEY, CustomerId int REFERENCES [my-app].Customer(Id))",
                "INSERT dbo.Customer VALUES (1, 'a'); INSERT [my-app].Customer VALUES (2, 'b'); INSERT [my-app].Invoice VALUES (1, 2)");

            Assert.Null(db.Convert());
            Assert.Equal("a", db.Query("SELECT Name FROM Customer WHERE Id = 1"));
            Assert.Equal("b", db.Query("SELECT Region FROM [my-app_Customer] WHERE Id = 2"));
            Assert.Equal("my-app_Customer", db.Query("SELECT [table] FROM pragma_foreign_key_list('Invoice')"));
            Assert.Contains("my-app_Customer", db.Message);
        }

        [Fact]
        public void Table_name_with_a_dot_keeps_its_index_and_collation()
        {
            using var db = new TestDatabase(
                "CREATE TABLE [App.Settings](Id int IDENTITY PRIMARY KEY, K varchar(20) COLLATE Latin1_General_CI_AS UNIQUE, S varchar(20) COLLATE Latin1_General_CS_AS)",
                "INSERT [App.Settings] VALUES ('a', 'a')");

            Assert.Null(db.Convert());
            Assert.Equal(1L, db.Query("SELECT count(*) FROM [App.Settings] WHERE K = 'A'"));
            Assert.Equal(0L, db.Query("SELECT count(*) FROM [App.Settings] WHERE S = 'A'"));
            Assert.Throws<SQLiteException>(() => db.Query("INSERT INTO [App.Settings](K) VALUES ('A')"));
        }

        [Fact]
        public void Index_names_do_not_collide()
        {
            using var db = new TestDatabase(
                "CREATE TABLE [Order](Id int)",
                "CREATE INDEX Items ON [Order](Id)",
                "CREATE TABLE Order_Items(Id int)",
                "CREATE TABLE A(V int); CREATE INDEX B_C ON A(V); CREATE TABLE A_B(V int); CREATE INDEX C ON A_B(V)");

            Assert.Null(db.Convert());
            Assert.Equal(3L, db.Query("SELECT count(*) FROM sqlite_master WHERE type = 'index'"));
        }

        [Fact]
        public void Filter_of_a_unique_index_is_kept()
        {
            using var db = new TestDatabase(
                "CREATE TABLE Users(Email nvarchar(50), Status nvarchar(10), IsDeleted bit)",
                "CREATE UNIQUE INDEX I ON Users(Email) WHERE IsDeleted = 0 AND Status <> N'it''s'",
                "INSERT Users VALUES ('a', 'x', 0), ('a', 'x', 1), ('a', 'it''s', 0)");

            Assert.Null(db.Convert());
            Assert.Equal(3L, db.Query("SELECT count(*) FROM Users"));
            db.Query("INSERT INTO Users VALUES ('a', 'x', 1)");
            Assert.Throws<SQLiteException>(() => db.Query("INSERT INTO Users VALUES ('a', 'x', 0)"));
            Assert.Equal("Finished converting database", db.Message);
        }

        [Fact]
        public void Index_is_not_unique_if_its_filter_cannot_be_converted()
        {
            using var db = new TestDatabase(
                "CREATE TABLE T(V int, D date)",
                "CREATE UNIQUE INDEX I ON T(V) WHERE D > '20200101'",
                "INSERT T VALUES (1, '20190101'), (1, '20210101')");

            Assert.Null(db.Convert());
            Assert.Equal(0L, db.Query("SELECT [unique] FROM pragma_index_list('T')"));
            Assert.Contains("Index I of T is not unique", db.Message);
        }

        [Theory]
        [InlineData("int", "0", "0")]
        [InlineData("int", "-1", "-1")]
        [InlineData("bit", "'True'", "1")]
        [InlineData("nvarchar(50)", "N'it''s'", "'it''s'")]
        [InlineData("nvarchar(50)", "'Level (1)'", "'Level (1)'")]
        [InlineData("nvarchar(50)", "'getdate()'", "'getdate()'")]
        [InlineData("varbinary(5)", "0x0aff", "X'0AFF'")]
        [InlineData("datetime", "'20200131'", "'2020-01-31 00:00:00'")]
        [InlineData("datetime", "0", "'1900-01-01 00:00:00'")]
        [InlineData("datetime", "getdate()", "datetime('now', 'localtime')")]
        [InlineData("datetime2", "sysutcdatetime()", "datetime('now')")]
        [InlineData("date", "getdate()", "datetime('now', 'localtime', 'start of day')")]
        [InlineData("datetime", "CONVERT(date, getdate())", "datetime('now', 'localtime', 'start of day')")]
        [InlineData("uniqueidentifier", "newid()", "randomblob(16)")]
        [InlineData("int", "NULL", null)]
        public void Default_value_is_converted(string type, string value, string expected)
        {
            using var db = new TestDatabase($"CREATE TABLE T(Id int, V {type} DEFAULT ({value}))");

            Assert.Null(db.Convert());
            Assert.Equal(expected, db.Query("SELECT dflt_value FROM pragma_table_info('T') WHERE name = 'V'"));
            Assert.Equal("Finished converting database", db.Message);
            db.Query("INSERT INTO T(Id) VALUES (1)");
        }

        [Theory]
        [InlineData("varchar(50)", "'A' + 'B'")]
        [InlineData("varchar(50)", "replace(CONVERT(varchar(36), newid()), '-', '')")]
        [InlineData("varchar(150)", "suser_sname() + 'x'")]
        [InlineData("varchar(50)", "getdate()")]
        [InlineData("datetime", "dateadd(day, 30, getdate())")]
        [InlineData("int", "datepart(year, getdate())")]
        public void Default_value_is_left_out_with_a_warning_if_it_cannot_be_converted(string type, string value)
        {
            using var db = new TestDatabase($"CREATE TABLE T(Id int, V {type} DEFAULT ({value}))");

            Assert.Null(db.Convert());
            Assert.Equal(2L, db.Query("SELECT count(*) FROM pragma_table_info('T')"));
            Assert.Null(db.Query("SELECT dflt_value FROM pragma_table_info('T') WHERE name = 'V'"));
            Assert.Contains("of T.V was not converted", db.Message);
        }

        [Fact]
        public void New_rows_get_a_guid()
        {
            using var db = new TestDatabase("CREATE TABLE T(Id int, V uniqueidentifier DEFAULT newid())", "INSERT T(Id) VALUES (1)");

            Assert.Null(db.Convert());
            db.Query("INSERT INTO T(Id) VALUES (2), (3)");
            Assert.Equal(3L, db.Query("SELECT count(DISTINCT V) FROM T WHERE typeof(V) = 'blob' AND length(V) = 16"));
            Assert.IsType<System.Guid>(db.Query("SELECT V FROM T WHERE Id = 2"));
        }

        [Fact]
        public void Only_the_first_warnings_are_shown()
        {
            var columns = string.Join(", ", Enumerable.Range(1, 15).Select(i => $"C{i} datetime DEFAULT dateadd(day, 1, getdate())"));
            using var db = new TestDatabase($"CREATE TABLE T({columns})");

            Assert.Null(db.Convert());
            Assert.Contains("T.C10 ", db.Message);
            Assert.DoesNotContain("T.C11 ", db.Message);
            Assert.Contains("5 more", db.Message);
        }
    }
}
