namespace Converter
{
    using System.Threading.Tasks;

    using Avalonia.Controls;
    using Avalonia.Interactivity;

    /// <summary>
    /// A simple message box, as Avalonia does not provide one.
    /// </summary>
    public partial class MessageDialog : Window
    {
        public MessageDialog()
        {
            this.InitializeComponent();
        }

        public static Task Show(Window owner, string title, string text)
        {
            var dialog = new MessageDialog { Title = title };
            dialog.lblText.Text = text;
            return dialog.ShowDialog(owner);
        }

        private void OK_Click(object sender, RoutedEventArgs e)
        {
            this.Close();
        }
    }
}
