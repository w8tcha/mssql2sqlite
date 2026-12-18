namespace Converter
{
    using System;
    using System.Collections.Generic;
    using System.Reflection;
    using System.Threading.Tasks;

    using Avalonia.Controls;
    using Avalonia.Input;
    using Avalonia.Interactivity;
    using Avalonia.Platform.Storage;
    using Avalonia.Threading;

    using DbAccess;

    using Microsoft.Data.SqlClient;

    public partial class MainWindow : Window
    {
        private bool _busy;

        private bool _shouldExit;

        public MainWindow()
        {
            this.InitializeComponent();

            var version = Assembly.GetExecutingAssembly().GetName().Version;
            this.Title = $"SQL Server To SQLite DB Converter ({version})";

            // Outside of Windows integrated security requires a Kerberos setup.
            this.cbxIntegrated.IsChecked = OperatingSystem.IsWindows();
            this.UpdateSensitivity();
        }

        protected override void OnClosing(WindowClosingEventArgs e)
        {
            if (SqlServerToSQLite.IsActive)
            {
                // Close the window as soon as the conversion has stopped.
                SqlServerToSQLite.CancelConversion();
                this._shouldExit = true;
                e.Cancel = true;
            }

            base.OnClosing(e);
        }

        private async void BrowseSQLitePath_Click(object sender, RoutedEventArgs e)
        {
            try
            {
                var file = await this.StorageProvider.SaveFilePickerAsync(
                    new FilePickerSaveOptions
                    {
                        Title = "SQLite database file",
                        DefaultExtension = "db",
                        FileTypeChoices =
                        [
                            new FilePickerFileType("SQLite Files") { Patterns = ["*.db"] },
                            new FilePickerFileType("All Files") { Patterns = ["*"] }
                        ]
                    });

                var path = file?.TryGetLocalPath();
                if (path == null)
                {
                    return;
                }

                this.txtSQLitePath.Text = path;
                this.ResetProgress();
            }
            catch (Exception ex)
            {
                await MessageDialog.Show(this, "Failed To Select File", ex.Message);
            }
        }

        private void Databases_SelectionChanged(object sender, SelectionChangedEventArgs e)
        {
            this.UpdateSensitivity();
            this.ResetProgress();
        }

        private async void Set_Click(object sender, RoutedEventArgs e)
        {
            this.SetBusy(true);
            this.btnCancel.IsVisible = false; // Only a conversion can be cancelled.
            try
            {
                var connectionString = this.GetConnectionString("master");
                var databases = await Task.Run(() => ReadDatabaseNames(connectionString));

                this.cboDatabases.ItemsSource = databases;
                this.cboDatabases.SelectedIndex = databases.Count > 0 ? 0 : -1;
                this.ResetProgress();
            }
            catch (Exception ex)
            {
                // On Linux only the inner exception tells that the server certificate was rejected.
                var cause = ex.GetBaseException().Message;
                var text = ex.Message.Contains(cause) ? ex.Message : $"{ex.Message}\n\n{cause}";
                await MessageDialog.Show(this, "Failed To Connect", text);
            }
            finally
            {
                this.SetBusy(false);
            }
        }

        private void Input_Changed(object sender, RoutedEventArgs e)
        {
            this.UpdateSensitivity();
        }

        private void Integrated_Changed(object sender, RoutedEventArgs e)
        {
            this.pnlCredentials.IsVisible = this.cbxIntegrated.IsChecked != true;
        }

        private void Cancel_Click(object sender, RoutedEventArgs e)
        {
            SqlServerToSQLite.CancelConversion();
        }

        private async void Start_Click(object sender, RoutedEventArgs e)
        {
            string connectionString;
            try
            {
                connectionString = this.GetConnectionString((string)this.cboDatabases.SelectedItem);
            }
            catch (ArgumentException ex)
            {
                await MessageDialog.Show(this, "Invalid Connection Settings", ex.Message);
                return;
            }

            this.SetBusy(true);

            // The handlers are called on the conversion thread, which has to wait for the dialogs.
            SqlServerToSQLite.ConvertSqlServerToSQLiteDatabase(
                connectionString,
                TextOf(this.txtSQLitePath),
                this.OnProgress,
                schema => RunDialog(() => new TableSelectionDialog(schema).ShowDialog<List<TableSchema>>(this)),
                view => RunDialog(() => new ViewFailureDialog(view).ShowDialog<string>(this)),
                this.cbxTriggers.IsChecked == true,
                this.cbxCreateViews.IsChecked == true);
        }

        private void OnProgress(bool done, bool success, int percent, string msg)
        {
            Dispatcher.UIThread.Invoke(
                () =>
                {
                    this.lblMessage.Text = msg;
                    this.pbrProgress.Value = percent;
                });

            if (done)
            {
                Dispatcher.UIThread.Post(() => this.OnFinished(success, msg));
            }
        }

        private async void OnFinished(bool success, string msg)
        {
            this.SetBusy(false);

            if (this._shouldExit)
            {
                this.Close();
                return;
            }

            var title = SqlServerToSQLite.IsCancelled ? "Conversion Cancelled" : "Conversion Failed";
            await MessageDialog.Show(this, success ? "Conversion Finished" : title, msg);
            this.ResetProgress();
        }

        private static T RunDialog<T>(Func<Task<T>> showDialog) =>
            Dispatcher.UIThread.InvokeAsync(showDialog).GetAwaiter().GetResult();

        private static List<string> ReadDatabaseNames(string connectionString)
        {
            using var conn = new SqlConnection(connectionString);
            conn.Open();

            // Get the names of all DBs in the database server.
            using var query = new SqlCommand("select distinct [name] from sysdatabases", conn);
            using var reader = query.ExecuteReader();
            var names = new List<string>();
            while (reader.Read())
            {
                names.Add((string)reader[0]);
            }

            return names;
        }

        private void ResetProgress()
        {
            this.pbrProgress.Value = 0;
            this.lblMessage.Text = string.Empty;
        }

        private void SetBusy(bool busy)
        {
            this._busy = busy;
            this.Cursor = busy ? new Cursor(StandardCursorType.Wait) : Cursor.Default;
            this.UpdateSensitivity();
        }

        private void UpdateSensitivity()
        {
            var idle = !this._busy;

            this.btnStart.IsEnabled = idle && this.cboDatabases.SelectedItem != null
                                           && TextOf(this.txtSQLitePath).Length > 0;
            this.btnSet.IsEnabled = idle && TextOf(this.txtSqlAddress).Length > 0;
            this.btnCancel.IsVisible = this._busy;
            this.txtSqlAddress.IsEnabled = idle;
            this.txtSQLitePath.IsEnabled = idle;
            this.btnBrowseSQLitePath.IsEnabled = idle;
            this.cboDatabases.IsEnabled = idle && this.cboDatabases.ItemCount > 0;
            this.cbxTrustCertificate.IsEnabled = idle;
            this.cbxIntegrated.IsEnabled = idle;
            this.cbxCreateViews.IsEnabled = idle;
            this.cbxTriggers.IsEnabled = idle;
            this.pnlCredentials.IsEnabled = idle;
        }

        private string GetConnectionString(string db) =>
            ConnectionStrings.Create(
                TextOf(this.txtSqlAddress),
                db,
                this.cbxIntegrated.IsChecked == true,
                TextOf(this.txtUserDB),
                this.txtPassDB.Text ?? string.Empty,
                this.cbxTrustCertificate.IsChecked == true);

        private static string TextOf(TextBox box) => box.Text?.Trim() ?? string.Empty;
    }
}
