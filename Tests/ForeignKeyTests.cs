namespace Tests
{
    using System.Data.SQLite;

    using Xunit;

    // The converter keeps its state in static members, so only one conversion can run at a time.
    [Collection("Conversion")]
    public class ForeignKeyTests
    {
        [Theory]
        [InlineData(true)]
        [InlineData(false)]
        public void Foreign_key_with_several_columns_is_kept_together(bool native)
        {
            using var db = new TestDatabase(
                "CREATE TABLE OrderLine(OrderId int, LineNumber int, PRIMARY KEY (OrderId, LineNumber))",
                "CREATE TABLE Shipment(Id int PRIMARY KEY, L int, O int, FOREIGN KEY (O, L) REFERENCES OrderLine(OrderId, LineNumber))",
                "INSERT OrderLine VALUES (1, 10), (1, 20), (2, 10); INSERT Shipment VALUES (1, 10, 1), (2, 20, 1), (3, NULL, 9)");

            // Check the FOREIGN KEY clause and the triggers separately.
            Assert.Null(db.Convert(triggers: !native));
            Assert.Equal(1L, db.Query("SELECT count(DISTINCT id) FROM pragma_foreign_key_list('Shipment')"));
            Assert.Equal(
                "O>OrderId,L>LineNumber",
                db.Query("SELECT group_concat([from] || '>' || [to]) FROM (SELECT * FROM pragma_foreign_key_list('Shipment') ORDER BY seq)"));
            Assert.Null(db.Query("PRAGMA foreign_key_check"));

            db.Query("INSERT INTO Shipment VALUES (4, 10, 2)", native);
            db.Query("INSERT INTO Shipment VALUES (5, 99, NULL)", native);
            Assert.Throws<SQLiteException>(() => db.Query("INSERT INTO Shipment VALUES (6, 20, 2)", native));
            Assert.Throws<SQLiteException>(() => db.Query("UPDATE Shipment SET O = 2 WHERE Id = 2", native));
            Assert.Throws<SQLiteException>(() => db.Query("DELETE FROM OrderLine WHERE OrderId = 1 AND LineNumber = 20", native));
        }

        [Fact]
        public void Cascading_delete_removes_only_matching_rows()
        {
            using var db = new TestDatabase(
                "CREATE TABLE P(A int, B int, PRIMARY KEY (A, B))",
                "CREATE TABLE C(A int, B int, FOREIGN KEY (A, B) REFERENCES P(A, B) ON DELETE CASCADE)",
                "INSERT P VALUES (1, 1), (1, 2), (2, 1); INSERT C SELECT * FROM P");

            Assert.Null(db.Convert(triggers: true));
            db.Query("DELETE FROM P WHERE A = 1 AND B = 1");
            Assert.Equal("1-2,2-1", db.Query("SELECT group_concat(A || '-' || B) FROM (SELECT * FROM C ORDER BY A, B)"));
        }

        [Theory]
        [InlineData(true)]
        [InlineData(false)]
        public void Foreign_key_may_reference_a_unique_column(bool native)
        {
            using var db = new TestDatabase(
                "CREATE TABLE Country(Id int PRIMARY KEY, Code char(2) NOT NULL UNIQUE)",
                "CREATE TABLE City(Id int PRIMARY KEY, CountryCode char(2) REFERENCES Country(Code))",
                "INSERT Country VALUES (1, 'DE'); INSERT City VALUES (1, 'DE')");

            Assert.Null(db.Convert(triggers: !native));
            Assert.Equal("Code", db.Query("SELECT [to] FROM pragma_foreign_key_list('City')"));
            Assert.Null(db.Query("PRAGMA foreign_key_check"));
            db.Query("INSERT INTO City VALUES (2, 'DE')", native);
            Assert.Throws<SQLiteException>(() => db.Query("INSERT INTO City VALUES (3, 'XX')", native));
        }

        [Fact]
        public void Tables_in_other_schemas_keep_their_keys()
        {
            using var db = new TestDatabase(
                "CREATE SCHEMA Sales",
                "CREATE TABLE Sales.Customer(Id int IDENTITY PRIMARY KEY, Name nvarchar(20))",
                "CREATE TABLE Sales.Invoice(Id int PRIMARY KEY, CustomerId int REFERENCES Sales.Customer(Id))",
                "INSERT Sales.Customer VALUES ('A'); INSERT Sales.Invoice VALUES (1, 1)");

            Assert.Null(db.Convert());
            Assert.Contains(
                "PRIMARY KEY AUTOINCREMENT",
                (string)db.Query("SELECT sql FROM sqlite_master WHERE name = 'Customer'"));
            Assert.Null(db.Query("PRAGMA foreign_key_check"));
            Assert.Throws<SQLiteException>(() => db.Query("INSERT INTO Invoice VALUES (2, 99)"));
        }

        [Fact]
        public void Triggers_support_special_names()
        {
            using var db = new TestDatabase(
                "CREATE TABLE [Order]([Order Id] int PRIMARY KEY)",
                "CREATE TABLE [2nd O'Table](Id int PRIMARY KEY, [Group] int REFERENCES [Order]([Order Id]))",
                "INSERT [Order] VALUES (1); INSERT [2nd O'Table] VALUES (1, 1)");

            Assert.Null(db.Convert(triggers: true));
            Assert.Throws<SQLiteException>(() => db.Query("INSERT INTO [2nd O'Table] VALUES (2, 9)", false));
        }

        [Fact]
        public void Same_foreign_key_can_be_defined_twice()
        {
            using var db = new TestDatabase(
                "CREATE TABLE P(Id int PRIMARY KEY)",
                "CREATE TABLE C(Pid int REFERENCES P(Id), CONSTRAINT Second FOREIGN KEY (Pid) REFERENCES P(Id))",
                "INSERT P VALUES (1); INSERT C VALUES (1)");

            Assert.Null(db.Convert(triggers: true));
            Assert.Equal(3L, db.Query("SELECT count(*) FROM sqlite_master WHERE type = 'trigger'"));
        }
    }
}
