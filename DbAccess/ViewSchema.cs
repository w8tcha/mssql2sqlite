namespace DbAccess
{
    /// <summary>
    /// Describes a single view schema
    /// </summary>
    public class ViewSchema
    {
        /// <summary>
        /// Contains the view name
        /// </summary>
        public string ViewName { get; set; }

        /// <summary>
        /// Contains the view SQL statement
        /// </summary>
        public string ViewSQL { get; set; }

        /// <summary>
        /// Gets or sets the reason why the view could not be created.
        /// </summary>
        public string Error { get; set; }

        internal string SqliteName { get; set; }

        internal bool JoinsTextWithPlus { get; set; }
    }
}
