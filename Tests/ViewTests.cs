namespace Tests
{
    using System.Collections.Generic;

    using Xunit;

    // The converter keeps its state in static members, so only one conversion can run at a time.
    [Collection("Conversion")]
    public class ViewTests
    {
        private const string Table = "CREATE TABLE T(Id int, FirstName nvarchar(20), LastName nvarchar(20), A int, B int)";

        private const string Row = "INSERT T VALUES (1, 'Ann', 'Lee', 2, 3)";

        [Theory]
        [InlineData("SELECT LEN(FirstName) AS V FROM dbo.T", "LEN", "SELECT length(FirstName) AS V FROM T", 3L)]
        [InlineData("SELECT FirstName + ' ' + LastName AS V FROM dbo.T", "||", "SELECT FirstName || ' ' || LastName AS V FROM T", "Ann Lee")]
        [InlineData("SELECT x.FirstName + x.[LastName] AS V FROM dbo.T x", "||", "SELECT FirstName || LastName AS V FROM T", "AnnLee")]
        [InlineData("SELECT TOP 1 Id AS V FROM dbo.T", "syntax error", "SELECT Id AS V FROM T LIMIT 1", 1L)]
        public void View_that_does_not_work_in_sqlite_can_be_corrected(
            string definition, string error, string corrected, object expected)
        {
            using var db = new TestDatabase(Table, Row, $"CREATE VIEW W AS {definition}");
            var errors = new List<string>();

            Assert.Null(
                db.Convert(
                    views: view =>
                    {
                        errors.Add(view.Error);
                        return $"CREATE VIEW W AS {corrected}";
                    }));

            Assert.Contains(error, Assert.Single(errors));
            Assert.Equal(expected, db.Query("SELECT V FROM W"));
            Assert.Equal("Finished converting database", db.Message);
        }

        [Theory]
        [InlineData("CREATE VIEW dbo.W AS SELECT A + B AS V FROM dbo.T")]
        [InlineData("CREATE VIEW [dbo].[W] AS SELECT A + B AS V FROM [dbo].[T] /* 'a' + 'b' */")]
        [InlineData("CREATE VIEW W AS SELECT Id + A + 2 AS V, FirstName, 'a+b' AS X FROM \"dbo\".T -- it's")]
        public void Working_view_is_converted_without_asking(string definition)
        {
            using var db = new TestDatabase(Table, Row, definition);

            Assert.Null(db.Convert(views: view => throw new Xunit.Sdk.XunitException(view.Error)));
            Assert.Equal(5L, db.Query("SELECT V FROM W"));
        }

        [Fact]
        public void Definition_with_plus_is_accepted_if_the_user_keeps_it()
        {
            using var db = new TestDatabase(Table, Row, "CREATE VIEW W AS SELECT ABS(A) + ABS(B) AS V, FirstName FROM T");
            var count = 0;

            Assert.Null(
                db.Convert(
                    views: view =>
                    {
                        count++;
                        return view.ViewSQL;
                    }));

            Assert.Equal(1, count);
            Assert.Equal(5L, db.Query("SELECT V FROM W"));
        }

        [Fact]
        public void Discarded_view_is_reported()
        {
            using var db = new TestDatabase(Table, "CREATE VIEW W AS SELECT GETDATE() AS V", "CREATE VIEW X AS SELECT Id FROM T");

            Assert.Null(db.Convert(views: _ => null));
            Assert.Equal("X", db.Query("SELECT group_concat(name) FROM sqlite_master WHERE type = 'view'"));
            Assert.Contains("View W was not converted", db.Message);
        }

        [Fact]
        public void Long_view_is_complete_and_encrypted_view_is_reported()
        {
            using var db = new TestDatabase(
                "CREATE TABLE N(I int)",
                "INSERT N VALUES (1), (9)",
                $"CREATE VIEW L AS SELECT I FROM dbo.N WHERE I > 0 {new string(' ', 5000)} AND I < 5",
                "CREATE VIEW E WITH ENCRYPTION AS SELECT I FROM dbo.N");

            Assert.Null(db.Convert(views: _ => null));
            Assert.Equal(1L, db.Query("SELECT count(*) FROM L"));
            Assert.Contains("View E was not converted", db.Message);
        }

        [Fact]
        public void Other_schema_that_ends_with_dbo_is_not_removed()
        {
            using var db = new TestDatabase(
                "CREATE SCHEMA mydbo",
                "CREATE TABLE mydbo.Things(Id int)",
                "CREATE VIEW W AS SELECT Id FROM mydbo.Things");
            string definition = null;

            Assert.Null(
                db.Convert(
                    views: view =>
                    {
                        definition = view.ViewSQL;
                        return null;
                    }));
            Assert.Contains("mydbo.Things", definition);
        }
    }
}
