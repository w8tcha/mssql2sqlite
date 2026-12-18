namespace Tests
{
    using System;
    using System.Globalization;

    using Xunit;

    // The converter keeps its state in static members, so only one conversion can run at a time.
    [Collection("Conversion")]
    public class TypeTests
    {
        [Theory]
        [InlineData("decimal(19,0)", "9007199254740993", "9007199254740993", "integer", false)]
        [InlineData("decimal(10,2)", "12.34", "12.34", "real", false)]
        [InlineData("decimal(18,2)", "-5.00", "-5", "integer", false)]
        [InlineData("decimal(38,20)", "1.5", "1.5", "real", false)]
        [InlineData("money", "1234.5678", "1234.5678", "real", false)]
        [InlineData("money", "922337203685477.5807", "922337203685477.6", "real", true)]
        [InlineData("decimal(38,0)", "99999999999999999999999999999999999999", "1e+38", "real", true)]
        [InlineData("decimal(38,30)", "0.123456789012345678901234567891", "0.12345678901234568", "real", true)]
        public void Decimals_are_stored_as_exactly_as_possible(
            string type, string value, string expected, string storage, bool warning)
        {
            using var db = new TestDatabase($"CREATE TABLE T(V {type})", $"INSERT T VALUES ({value})");

            Assert.Null(db.Convert());
            Assert.Equal(storage, db.Query("SELECT typeof(V) FROM T"));
            var actual = db.Query("SELECT CAST(V AS real) FROM T");
            Assert.Equal(
                double.Parse(expected, CultureInfo.InvariantCulture),
                Convert.ToDouble(actual, CultureInfo.InvariantCulture),
                0.1);
            if (storage == "integer")
            {
                Assert.Equal(expected, db.Query("SELECT CAST(V AS text) FROM T"));
            }

            Assert.Equal(warning, db.Message.Contains("T.V were rounded"));
        }

        [Theory]
        [InlineData("1", "integer", "1")]
        [InlineData("N'abc'", "text", "abc")]
        [InlineData("N'123'", "text", "123")]
        [InlineData("CAST(1.5 AS decimal(5,2))", "real", "1.5")]
        [InlineData("0x4100", "blob", "A")]
        [InlineData("CAST('08:30' AS time)", "text", "08:30:00")]
        [InlineData("CAST('20240102' AS datetime)", "text", "2024-01-02 00:00:00")]
        [InlineData("CAST('2024-01-02 03:04:05 +02:00' AS datetimeoffset)", "text", "2024-01-02 03:04:05+02:00")]
        [InlineData("NULL", "null", null)]
        public void Variants_keep_the_type_of_their_value(string value, string storage, string expected)
        {
            using var db = new TestDatabase("CREATE TABLE T(V sql_variant)", $"INSERT T VALUES ({value})");

            Assert.Null(db.Convert());
            Assert.Equal(storage, db.Query("SELECT typeof(V) FROM T"));
            var actual = db.Query("SELECT CAST(V AS text) FROM T");
            Assert.Equal(expected, actual);
        }

        [Fact]
        public void Spatial_values_and_hierarchies_are_converted_to_text()
        {
            using var db = new TestDatabase(
                "CREATE TABLE T(H hierarchyid PRIMARY KEY, G geography, M geometry, Parent hierarchyid REFERENCES T(H))",
                "INSERT T VALUES ('/', NULL, NULL, NULL), ('/1/2.5/', 'POINT (-122.34900000000002 47.651)', 'LINESTRING (0 0, 1.5 2 3 4)', '/')");

            Assert.Null(db.Convert(triggers: true));
            Assert.Equal("/1/2.5/", db.Query("SELECT H FROM T WHERE Parent = '/'"));
            Assert.Equal("POINT (-122.34900000000002 47.651)", db.Query("SELECT G FROM T WHERE Parent = '/'"));
            Assert.Equal("LINESTRING (0 0, 1.5 2 3 4)", db.Query("SELECT M FROM T WHERE Parent = '/'"));
            Assert.Equal(1L, db.Query("SELECT count(*) FROM T WHERE G IS NULL AND M IS NULL"));
            Assert.Null(db.Query("PRAGMA foreign_key_check"));
            Assert.Equal("Finished converting database", db.Message);
        }

        [Fact]
        public void Unusual_spatial_reference_system_is_reported()
        {
            using var db = new TestDatabase(
                "CREATE TABLE T(G geography, M geometry)",
                "INSERT T VALUES ('POINT (1 2)', geometry::STGeomFromText('POINT (1 2)', 25832))");

            Assert.Null(db.Convert());
            Assert.Contains("T.M, such as 25832", db.Message);
            Assert.DoesNotContain("T.G", db.Message);
        }

        [Fact]
        public void Offset_of_a_date_is_kept()
        {
            using var db = new TestDatabase(
                "CREATE TABLE T(V datetimeoffset)",
                "INSERT T VALUES ('2024-01-02 03:04:05.6789 -05:30')");

            Assert.Null(db.Convert());
            Assert.Equal("2024-01-02 03:04:05.6789-05:30", db.Query("SELECT CAST(V AS text) FROM T"));
            Assert.Equal("2024-01-02 08:34:05", db.Query("SELECT datetime(V) FROM T"));
            Assert.NotNull(db.Query("SELECT V FROM T"));
        }
    }
}
