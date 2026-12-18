namespace Tests
{
    using Converter;

    using Microsoft.Data.SqlClient;

    using Xunit;

    public class ConnectionStringsTests
    {
        [Theory]
        [InlineData("simple")]
        [InlineData("semi;colon")]
        [InlineData("cut;Encrypt=false")]
        [InlineData("'quote")]
        [InlineData("\"quote")]
        [InlineData(" spaces ")]
        public void Password_is_kept_unchanged(string password)
        {
            var result = Parse(ConnectionStrings.Create("server", "db", false, "user", password, false));

            Assert.Equal(password, result.Password);
            Assert.Equal("user", result.UserID);
            Assert.False(result.TrustServerCertificate);
        }

        [Fact]
        public void Database_name_is_kept_unchanged()
        {
            var result = Parse(ConnectionStrings.Create("server", "Sales;2024", true, "", "", true));

            Assert.Equal("Sales;2024", result.InitialCatalog);
            Assert.True(result.IntegratedSecurity);
            Assert.True(result.TrustServerCertificate);
        }

        [Fact]
        public void Options_after_the_address_are_applied()
        {
            var result = Parse(
                ConnectionStrings.Create("server,1433;TrustServerCertificate=True", "db", false, "u", "p", false));

            Assert.Equal("server,1433", result.DataSource);
            Assert.True(result.TrustServerCertificate);
        }

        private static SqlConnectionStringBuilder Parse(string connectionString) => new(connectionString);
    }
}
