namespace DbAccess
{
    using System;
    using System.Collections.Generic;
    using System.Linq;
    using System.Text;
    using System.Text.RegularExpressions;

    /// <summary>
    /// Converts the filter of an index to the WHERE clause of a partial index in SQLite.
    /// </summary>
    internal static partial class IndexFilterConverter
    {
        /// <returns>The converted filter, or NULL if it may have another meaning in SQLite.</returns>
        public static string Convert(string filter, IReadOnlyCollection<ColumnSchema> columns)
        {
            var result = new StringBuilder();
            // A filter compares columns with constants, so a constant belongs to the last column. Values of other types,
            // such as dates, are stored in another format than the filter uses.
            string type = null;

            var position = 0;
            while (position < filter.Length)
            {
                var token = TokenRx().Match(filter, position);
                if (!token.Success)
                {
                    return null;
                }

                position += token.Length;
                var text = token.Value.Trim();
                if (token.Groups["name"].Success)
                {
                    var name = text[1..^1].Replace("]]", "]");
                    var column = columns.FirstOrDefault(
                        c => c.ColumnName.Equals(name, StringComparison.OrdinalIgnoreCase));
                    if (column == null)
                    {
                        return null;
                    }

                    type = column.SqlServerType;
                    text = Names.QuoteSqlite(name);
                }
                else if (token.Groups["string"].Success)
                {
                    if (type is not ("char" or "varchar" or "nchar" or "nvarchar"))
                    {
                        return null;
                    }

                    text = text.TrimStart('N', 'n');
                }
                else if (token.Groups["number"].Success)
                {
                    if (type is not ("bit" or "tinyint" or "smallint" or "int" or "bigint" or "decimal" or "numeric"
                        or "money" or "smallmoney" or "float" or "real"))
                    {
                        return null;
                    }
                }

                result.Append(text).Append(' ');
            }

            return result.ToString().Trim();
        }

        [GeneratedRegex(
            @"\G\s*(?:(?<name>\[(?:[^\]]|\]\])+\])|(?<string>N?'(?:[^']|'')*')|(?<number>\d+(?:\.\d*)?)|<>|<=|>=|!=|[=<>(),-]|(?:AND|OR|NOT|IS|NULL|IN)\b)\s*",
            RegexOptions.IgnoreCase | RegexOptions.CultureInvariant)]
        private static partial Regex TokenRx();
    }
}
