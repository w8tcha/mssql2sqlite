namespace DbAccess
{
    using System;
    using System.Collections.Generic;
    using System.Linq;

    /// <summary>
    /// Builds the triggers that enforce foreign keys. They are only needed for connections that do not enforce
    /// foreign keys themselves, but must not interfere with those that do.
    /// </summary>
    public static class TriggerBuilder
    {
        /// <param name="dt">The table with the foreign keys.</param>
        /// <param name="usedNames">The names of the existing triggers, to which the new ones are added.</param>
        public static IList<TriggerSchema> GetForeignKeyTriggers(TableSchema dt, ISet<string> usedNames)
        {
            var result = new List<TriggerSchema>();

            // Several foreign keys may be defined for the same columns, which need the triggers only once.
            foreach (var fks in dt.ForeignKeys.DistinctBy(GetIdentity))
            {
                result.Add(
                    CreateTrigger(
                        fks, "fki", usedNames, TriggerEvent.Insert, fks.TableName, null,
                        name => BuildReferenceCheck(fks, "insert", name)));
                result.Add(
                    CreateTrigger(
                        fks, "fku", usedNames, TriggerEvent.Update, fks.TableName, null,
                        name => BuildReferenceCheck(fks, "update", name)));

                // Triggers run per row, so in a hierarchy they would reject deleting a parent together with its
                // children, depending on the order of the rows. Only SQLite itself can check this.
                var isHierarchy = fks.TableName.Equals(fks.ForeignTableName, StringComparison.OrdinalIgnoreCase);
                if (!isHierarchy || fks.DeleteAction != ForeignKeyAction.NoAction)
                {
                    result.Add(
                        CreateTrigger(
                            fks, "fkd", usedNames, TriggerEvent.Delete, fks.ForeignTableName, null,
                            name => fks.DeleteAction == ForeignKeyAction.Cascade
                                        ? $"DELETE FROM {Names.QuoteSqlite(fks.TableName)} WHERE {MatchOldKey(fks)}; "
                                        : BuildAction(fks, fks.DeleteAction, "delete", name)));
                }

                var keyChanged = string.Join(
                    " OR ",
                    fks.Columns.Select(column => Names.QuoteSqlite(column.ForeignColumnName))
                        .Select(column => $"OLD.{column} IS NOT NEW.{column}"));
                result.Add(
                    CreateTrigger(
                        fks, "fkk", usedNames, TriggerEvent.Update, fks.ForeignTableName, keyChanged,
                        name => BuildAction(fks, fks.UpdateAction, "update", name)));
            }

            return result;
        }

        private static string GetIdentity(ForeignKeySchema fks) =>
            string.Join(
                    '\0',
                    fks.Columns.Select(column => $"{column.ColumnName}\0{column.ForeignColumnName}")
                        .Prepend(fks.ForeignTableName))
                .ToUpperInvariant();

        private static TriggerSchema CreateTrigger(
            ForeignKeySchema fks,
            string prefix,
            ISet<string> usedNames,
            TriggerEvent triggerEvent,
            string table,
            string condition,
            Func<string, string> buildBody)
        {
            var columns = string.Join("_", fks.Columns.Select(column => column.ColumnName));
            var foreignColumns = string.Join("_", fks.Columns.Select(column => column.ForeignColumnName));
            var name = Names.MakeUnique(
                $"{prefix}_{fks.TableName}_{columns}_{fks.ForeignTableName}_{foreignColumns}",
                usedNames);

            // Rows may reference themselves, so check them after the change.
            return new TriggerSchema
                       {
                           Name = name, Type = TriggerType.After, Event = triggerEvent, Table = table,
                           Condition = condition, Body = buildBody(name)
                       };
        }

        /// <summary>
        /// Rejects rows without a matching row in the referenced table.
        /// </summary>
        private static string BuildReferenceCheck(ForeignKeySchema fks, string action, string triggerName)
        {
            // As in SQL Server, a foreign key is not checked if any of its columns is NULL.
            var notNull = string.Join(
                " AND ",
                fks.Columns.Select(column => $"NEW.{Names.QuoteSqlite(column.ColumnName)} IS NOT NULL"));
            var condition = string.Join(
                " AND ",
                fks.Columns.Select(
                    column =>
                        $"{Names.QuoteSqlite(column.ForeignColumnName)} = NEW.{Names.QuoteSqlite(column.ColumnName)}"));

            return
                $"{BuildRaise(action, fks.TableName, triggerName)} WHERE {notNull} AND NOT EXISTS (SELECT 1 FROM {Names.QuoteSqlite(fks.ForeignTableName)} WHERE {condition}); ";
        }

        /// <summary>
        /// Changes the referencing rows after the referenced row was changed or deleted, or rejects the change.
        /// </summary>
        private static string BuildAction(
            ForeignKeySchema fks,
            ForeignKeyAction action,
            string eventName,
            string triggerName)
        {
            var table = Names.QuoteSqlite(fks.TableName);
            if (action == ForeignKeyAction.NoAction)
            {
                return
                    $"{BuildRaise(eventName, fks.ForeignTableName, triggerName)} WHERE EXISTS (SELECT 1 FROM {table} WHERE {MatchOldKey(fks)}); ";
            }

            var values = fks.Columns.Select(
                column => $"{Names.QuoteSqlite(column.ColumnName)} = " + action switch
                    {
                        ForeignKeyAction.Cascade => $"NEW.{Names.QuoteSqlite(column.ForeignColumnName)}",
                        ForeignKeyAction.SetDefault => column.DefaultValue ?? "NULL",
                        _ => "NULL"
                    });
            return $"UPDATE {table} SET {string.Join(", ", values)} WHERE {MatchOldKey(fks)}; ";
        }

        private static string MatchOldKey(ForeignKeySchema fks) =>
            string.Join(
                " AND ",
                fks.Columns.Select(
                    column =>
                        $"{Names.QuoteSqlite(column.ColumnName)} = OLD.{Names.QuoteSqlite(column.ForeignColumnName)}"));

        private static string BuildRaise(string action, string table, string triggerName)
        {
            var message = $"{action} on table {table} violates foreign key constraint {triggerName}".Replace("'", "''");
            return $"SELECT RAISE(ROLLBACK, '{message}')";
        }
    }
}
