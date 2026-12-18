namespace DbAccess
{
    using System.Collections.Generic;

    public class ForeignKeySchema
    {
        public string TableName { get; set; }

        public string ForeignTableName { get; set; }

        public string ForeignTableSchemaName { get; set; }

        /// <summary>
        /// Gets the columns of the foreign key, each with the column that it references.
        /// </summary>
        public List<ForeignKeyColumn> Columns { get; } = [];

        public ForeignKeyAction DeleteAction { get; set; }

        public ForeignKeyAction UpdateAction { get; set; }
    }

    /// <param name="DefaultValue">The default value of the column in SQLite or NULL.</param>
    public record ForeignKeyColumn(string ColumnName, string ForeignColumnName, string DefaultValue);

    /// <summary>
    /// What happens with the referencing rows, with the same values as in SQL Server.
    /// </summary>
    public enum ForeignKeyAction
    {
        NoAction = 0,

        Cascade = 1,

        SetNull = 2,

        SetDefault = 3
    }
}
