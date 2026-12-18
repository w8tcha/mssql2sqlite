namespace Converter
{
    using System.ComponentModel;

    using DbAccess;

    /// <summary>
    /// A table and whether it is included in the conversion process.
    /// </summary>
    public sealed class TableSelectionItem(TableSchema table) : INotifyPropertyChanged
    {
        private bool _include = true;

        public event PropertyChangedEventHandler PropertyChanged;

        public TableSchema Table { get; } = table;

        public string Name => this.Table.DisplayName;

        public bool Include
        {
            get => this._include;
            set
            {
                this._include = value;
                this.PropertyChanged?.Invoke(this, new PropertyChangedEventArgs(nameof(this.Include)));
            }
        }
    }
}
