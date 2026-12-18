namespace DbAccess
{
    using System.Collections.Generic;
    using System.Linq;
    using System.Text.RegularExpressions;

    /// <summary>
    /// Adjusts and checks the definitions of views.
    /// </summary>
    internal static partial class ViewConverter
    {
        public const string ConcatenationError =
            "In SQLite '+' does not join text but returns a number. Use '||' instead to join text. If no text is joined here, keep the definition as it is.";

        public static string RemoveDefaultSchema(string sql) => DefaultSchemaRx().Replace(sql, string.Empty);

        /// <summary>
        /// Checks if a definition seems to join text using "+", which SQLite accepts but calculates as numbers.
        /// </summary>
        /// <param name="sql">The definition of the view.</param>
        /// <param name="returnsText">Whether any column of the view is a text.</param>
        /// <param name="textColumns">The names of all columns in the database that are texts.</param>
        public static bool JoinsTextWithPlus(string sql, bool returnsText, ISet<string> textColumns)
        {
            // Reduce literals to '' and remove comments, so that their content is not taken for code.
            var code = LiteralOrCommentRx().Replace(sql, match => match.Value.StartsWith('\'') ? "''" : " ");
            return PlusRx().Matches(code).Any(
                match => IsText(match.Groups["left"].Value) || IsText(match.Groups["right"].Value));

            bool IsText(string operand)
            {
                if (operand.EndsWith('\''))
                {
                    return true;
                }

                // The result type of functions and expressions is not known.
                return operand.EndsWith(')') || operand.EndsWith('(')
                           ? returnsText
                           : textColumns.Contains(operand.Split('.')[^1].Trim().Trim('[', ']', '"'));
            }
        }

        [GeneratedRegex(
            @"(?<![\w\]""@#$])(?:\[dbo\]|""dbo""|dbo)\s*\.\s*",
            RegexOptions.IgnoreCase | RegexOptions.CultureInvariant)]
        private static partial Regex DefaultSchemaRx();

        [GeneratedRegex(@"'(?:[^']|'')*'|--[^\r\n]*|/\*.*?\*/", RegexOptions.Singleline)]
        private static partial Regex LiteralOrCommentRx();

        // The right operand is only looked at, as it may be the left operand of the next "+".
        [GeneratedRegex(
            @"(?<left>''|\)|\[[^\]]+\]|""[^""]+""|[\w@#$]+)\s*\+(?=\s*(?<right>N?''|\(|(?:(?:\[[^\]]+\]|""[^""]+""|[\w@#$]+)\s*\.\s*)*(?:\[[^\]]+\]|""[^""]+""|[\w@#$]+)(?:\s*\()?))",
            RegexOptions.IgnoreCase)]
        private static partial Regex PlusRx();
    }
}
