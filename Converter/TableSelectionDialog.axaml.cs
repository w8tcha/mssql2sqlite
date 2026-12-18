namespace Converter
{
    using System.Collections.Generic;
    using System.Linq;

    using Avalonia.Controls;
    using Avalonia.Interactivity;

    using DbAccess;

    /// <summary>
    /// The dialog allows the user to select which tables to include in the
    /// conversion process. Its result is the list of included tables, or NULL if it was cancelled.
    /// </summary>
    public partial class TableSelectionDialog : Window
    {
        private readonly List<TableSelectionItem> _items = [];

        public TableSelectionDialog()
        {
            this.InitializeComponent();
        }

        public TableSelectionDialog(IEnumerable<TableSchema> schema)
            : this()
        {
            this._items.AddRange(schema.Select(table => new TableSelectionItem(table)));
            this.lstTables.ItemsSource = this._items;
        }

        private void OK_Click(object sender, RoutedEventArgs e)
        {
            this.Close(this._items.Where(item => item.Include).Select(item => item.Table).ToList());
        }

        private void Cancel_Click(object sender, RoutedEventArgs e)
        {
            this.Close(null);
        }

        private void SelectAll_Click(object sender, RoutedEventArgs e)
        {
            this._items.ForEach(item => item.Include = true);
        }

        private void DeselectAll_Click(object sender, RoutedEventArgs e)
        {
            this._items.ForEach(item => item.Include = false);
        }
    }
}
