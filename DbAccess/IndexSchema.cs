namespace DbAccess
{
    using System.Collections.Generic;

    public class IndexSchema
    {
        public string IndexName { get; set; }

        public bool IsUnique { get; set; }

        /// <summary>
        /// Gets or sets the condition for the rows in the index, or NULL if it contains all rows.
        /// </summary>
        public string Filter { get; set; }

        public List<IndexColumn> Columns { get; set; }
    }

    public class IndexColumn
    {
        public string ColumnName { get; set; }
        public bool IsAscending { get; set; }
    }
}
