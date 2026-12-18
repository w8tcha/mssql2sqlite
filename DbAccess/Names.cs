namespace DbAccess
{
    using System;
    using System.Collections.Generic;

    /// <summary>
    /// Quotes and creates names of database objects.
    /// </summary>
    internal static class Names
    {
        public static string QuoteSqlServer(string name) => $"[{name.Replace("]", "]]")}]";

        /// <summary>
        /// Quotes a name for SQLite, which has no way to escape a closing bracket inside of brackets.
        /// </summary>
        public static string QuoteSqlite(string name) =>
            name.Contains(']') ? $"\"{name.Replace("\"", "\"\"")}\"" : $"[{name}]";

        /// <summary>
        /// Adds a number to the name if it is used already, and remembers the result as used.
        /// </summary>
        public static string MakeUnique(string name, ISet<string> usedNames)
        {
            var result = name;
            for (var number = 2; !usedNames.Add(result); number++)
            {
                result = $"{name}_{number}";
            }

            return result;
        }

        /// <summary>
        /// Creates a set for names that are compared in the same way as SQLite does.
        /// </summary>
        public static HashSet<string> CreateSet() => new(StringComparer.OrdinalIgnoreCase);
    }
}
