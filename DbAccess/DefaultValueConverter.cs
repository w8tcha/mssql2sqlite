namespace DbAccess
{
    using System;
    using System.Globalization;
    using System.Text.RegularExpressions;

    /// <summary>
    /// Converts the default value of a column to SQLite.
    /// </summary>
    internal static partial class DefaultValueConverter
    {
        /// <param name="definition">The default value as defined in SQL Server, for example "((0))".</param>
        /// <param name="type">The SQL Server type of the column.</param>
        /// <param name="result">The SQLite expression, or NULL if there is no default value.</param>
        /// <returns>False if the default value cannot be expressed in SQLite.</returns>
        public static bool TryConvert(string definition, string type, out string result)
        {
            result = null;
            var value = StripOuterParentheses(definition);
            if (value.Length == 0 || value.Equals("NULL", StringComparison.OrdinalIgnoreCase))
            {
                return true;
            }

            if (StringRx().IsMatch(value))
            {
                result = ConvertString(value.TrimStart('N', 'n'), type);
            }
            else if (NumberRx().IsMatch(value))
            {
                result = ConvertNumber(value, type);
            }
            else if (BinaryRx().IsMatch(value))
            {
                result = type is "binary" or "varbinary" or "image" ? $"X'{value[2..]}'" : null;
            }
            else if (type == "uniqueidentifier" && value.ToLowerInvariant() is ("newid()" or "newsequentialid()"))
            {
                // A GUID is stored as 16 bytes.
                result = "(randomblob(16))";
            }
            else
            {
                result = ConvertCurrentTime(value, type);
            }

            return result != null;
        }

        private static string StripOuterParentheses(string value)
        {
            value = value.Trim();
            while (value.StartsWith('(') && FindClosingParenthesis(value) == value.Length - 1)
            {
                value = value[1..^1].Trim();
            }

            return value;
        }

        private static int FindClosingParenthesis(string value)
        {
            var depth = 0;
            var quoted = false;
            for (var i = 0; i < value.Length; i++)
            {
                switch (value[i])
                {
                    case '\'':
                        quoted = !quoted;
                        break;
                    case '(' when !quoted:
                        depth++;
                        break;
                    case ')' when !quoted:
                        depth--;
                        if (depth == 0)
                        {
                            return i;
                        }

                        break;
                }
            }

            return -1;
        }

        private static string ConvertString(string literal, string type)
        {
            var text = literal[1..^1].Replace("''", "'");
            switch (type)
            {
                case "bit" when text.Equals("True", StringComparison.OrdinalIgnoreCase):
                    return "1";
                case "bit" when text.Equals("False", StringComparison.OrdinalIgnoreCase):
                    return "0";
                case "date" or "datetime" or "datetime2" or "smalldatetime":
                    return TryParseDate(text, out var date) ? FormatDate(date) : null;
                case "time":
                    return TimeSpan.TryParse(text, CultureInfo.InvariantCulture, out var time) ? $"'{time:c}'" : null;
                default:
                    return literal;
            }
        }

        private static bool TryParseDate(string text, out DateTime date)
        {
            if (text.Trim().Length == 0)
            {
                date = new DateTime(1900, 1, 1);
                return true;
            }

            string[] formats = ["yyyyMMdd", "yyyyMMdd HH:mm", "yyyyMMdd HH:mm:ss", "yyyyMMdd HH:mm:ss.FFFFFFF"];
            return DateTime.TryParseExact(text, formats, CultureInfo.InvariantCulture, DateTimeStyles.None, out date)
                   || DateTime.TryParse(text, CultureInfo.InvariantCulture, DateTimeStyles.NoCurrentDateDefault, out date);
        }

        private static string ConvertNumber(string number, string type)
        {
            if (type is not ("datetime" or "smalldatetime"))
            {
                return number;
            }

            // A number is the count of days since 1900.
            var days = double.Parse(number, NumberStyles.Float, CultureInfo.InvariantCulture);
            return days is > -53690 and < 2958464 ? FormatDate(new DateTime(1900, 1, 1).AddDays(days)) : null;
        }

        private static string FormatDate(DateTime date) =>
            $"'{date.ToString("yyyy-MM-dd HH:mm:ss.FFFFFFF", CultureInfo.InvariantCulture)}'";

        private static string ConvertCurrentTime(string value, string type)
        {
            var match = CurrentTimeRx().Match(value);
            if (!match.Success)
            {
                return null;
            }

            // SQLite returns UTC unless told otherwise.
            var zone = match.Groups["utc"].Success ? string.Empty : ", 'localtime'";
            var dateOnly = match.Groups["date"].Success || type == "date";
            return type switch
                {
                    "time" when !dateOnly => $"(time('now'{zone}))",
                    "date" or "datetime" or "datetime2" or "smalldatetime" =>
                        dateOnly ? $"(datetime('now'{zone}, 'start of day'))" : $"(datetime('now'{zone}))",
                    _ => null
                };
        }

        [GeneratedRegex(@"^[Nn]?'(?:[^']|'')*'$")]
        private static partial Regex StringRx();

        [GeneratedRegex(@"^[-+]?(?:\d+\.?\d*|\.\d+)(?:[eE][-+]?\d+)?$", RegexOptions.ECMAScript)]
        private static partial Regex NumberRx();

        [GeneratedRegex("^0[xX](?:[0-9a-fA-F]{2})*$")]
        private static partial Regex BinaryRx();

        [GeneratedRegex(
            @"^(?<date>CONVERT\(\[date\],\s*)?(?:(?:getdate|sysdatetime)|(?<utc>getutcdate|sysutcdatetime))\(\)(?(date)(?:,\s*\(?\d+\)?)?\))$",
            RegexOptions.IgnoreCase | RegexOptions.CultureInvariant)]
        private static partial Regex CurrentTimeRx();
    }
}
