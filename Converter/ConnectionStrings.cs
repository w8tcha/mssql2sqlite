namespace Converter
{
    using Microsoft.Data.SqlClient;

    /// <summary>
    /// Creates SQL Server connection strings from the values entered by the user.
    /// </summary>
    public static class ConnectionStrings
    {
        /// <param name="address">The server address, optionally followed by further options, for
        /// example "server;Encrypt=False".</param>
        public static string Create(
            string address,
            string database,
            bool integratedSecurity,
            string user,
            string password,
            bool trustServerCertificate)
        {
            var builder = new SqlConnectionStringBuilder($"Data Source={address}")
                              {
                                  InitialCatalog = database
                              };

            if (integratedSecurity)
            {
                builder.IntegratedSecurity = true;
            }
            else
            {
                builder.UserID = user;
                builder.Password = password;
            }

            if (trustServerCertificate)
            {
                builder.TrustServerCertificate = true;
            }

            return builder.ConnectionString;
        }
    }
}
