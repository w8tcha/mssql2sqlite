namespace DbAccess
{
    using System.Collections.Generic;

    public class TableSchema
    {
        public string TableName { get; set; }

        public string TableSchemaName { get; set; }

        /// <summary>
        /// Gets or sets the name of the table in the SQLite database.
        /// </summary>
        public string SqliteName { get; set; }

        /// <summary>
        /// Gets the name to show to the user, with the schema unless it is the default one.
        /// </summary>
        public string DisplayName => this.TableSchemaName is null or "dbo" ? this.TableName : $"{this.TableSchemaName}.{this.TableName}";

        public List<ColumnSchema> Columns { get; set; }

        public List<string> PrimaryKey { get; set; }

        public List<ForeignKeySchema> ForeignKeys { get; set; }

        public List<IndexSchema> Indexes { get; set; }
    }
}
