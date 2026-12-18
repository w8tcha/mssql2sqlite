namespace DbAccess
{
    using System.Collections.Generic;

    public class ForeignKeySchema
    {
        public string TableName { get; set; }

        public string ForeignTableName { get; set; }

        /// <summary>
        /// Gets the columns of the foreign key, each with the column that it references.
        /// </summary>
        public List<ForeignKeyColumn> Columns { get; } = [];

        public bool CascadeOnDelete { get; set; }
    }

    public record ForeignKeyColumn(string ColumnName, string ForeignColumnName);
}
