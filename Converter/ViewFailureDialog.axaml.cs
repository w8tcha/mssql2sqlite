namespace Converter
{
    using Avalonia.Controls;
    using Avalonia.Interactivity;

    using DbAccess;

    /// <summary>
    /// Lets the user fix a view definition. The dialog result is the edited SQL, or NULL to discard the view.
    /// </summary>
    public partial class ViewFailureDialog : Window
    {
        public ViewFailureDialog()
        {
            this.InitializeComponent();
        }

        public ViewFailureDialog(ViewSchema view)
            : this()
        {
            this.Title = $"SQL Error: {view.ViewName}";
            this.txtSQL.Text = view.ViewSQL;
            this.lblError.Text = view.Error;
        }

        private void OK_Click(object sender, RoutedEventArgs e)
        {
            this.Close(this.txtSQL.Text ?? string.Empty);
        }

        private void Cancel_Click(object sender, RoutedEventArgs e)
        {
            this.Close(null);
        }
    }
}
