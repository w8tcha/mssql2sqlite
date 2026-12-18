namespace DbAccess
{
    using System.Collections.Generic;
    using System.Linq;

    /// <summary>
    /// Builds the triggers that enforce foreign keys.
    /// </summary>
    public static class TriggerBuilder
    {
        public static IList<TriggerSchema> GetForeignKeyTriggers(TableSchema dt)
        {
            // Several foreign keys may be defined for the same columns, which need the triggers only once.
            return dt.ForeignKeys
                .DistinctBy(fks => MakeTriggerName(fks, string.Empty).ToUpperInvariant())
                .SelectMany(
                    fks => new[]
                               {
                                   GenerateInsertTrigger(fks), GenerateUpdateTrigger(fks), GenerateDeleteTrigger(fks)
                               })
                .ToList();
        }

        private static string MakeTriggerName(ForeignKeySchema fks, string prefix)
        {
            var columns = string.Join("_", fks.Columns.Select(column => column.ColumnName));
            var foreignColumns = string.Join("_", fks.Columns.Select(column => column.ForeignColumnName));
            return $"{prefix}_{fks.TableName}_{columns}_{fks.ForeignTableName}_{foreignColumns}";
        }

        /// <summary>
        /// Creates the trigger that rejects inserted rows without a matching row in the referenced table.
        /// </summary>
        public static TriggerSchema GenerateInsertTrigger(ForeignKeySchema fks)
        {
            var name = MakeTriggerName(fks, "fki");
            return new TriggerSchema
                       {
                           Name = name, Type = TriggerType.Before, Event = TriggerEvent.Insert, Table = fks.TableName,
                           Body = BuildReferenceCheck(fks, "insert", name)
                       };
        }

        /// <summary>
        /// Creates the trigger that rejects updated rows without a matching row in the referenced table.
        /// </summary>
        public static TriggerSchema GenerateUpdateTrigger(ForeignKeySchema fks)
        {
            var name = MakeTriggerName(fks, "fku");
            return new TriggerSchema
                       {
                           Name = name, Type = TriggerType.Before, Event = TriggerEvent.Update, Table = fks.TableName,
                           Body = BuildReferenceCheck(fks, "update", name)
                       };
        }

        /// <summary>
        /// Creates the trigger that deletes the referencing rows of a deleted row, or rejects deleting it.
        /// </summary>
        public static TriggerSchema GenerateDeleteTrigger(ForeignKeySchema fks)
        {
            var name = MakeTriggerName(fks, "fkd");
            var condition = string.Join(
                " AND ",
                fks.Columns.Select(column => $"[{column.ColumnName}] = OLD.[{column.ForeignColumnName}]"));

            return new TriggerSchema
                       {
                           Name = name, Type = TriggerType.Before, Event = TriggerEvent.Delete,
                           Table = fks.ForeignTableName,
                           Body = fks.CascadeOnDelete
                                      ? $"DELETE FROM [{fks.TableName}] WHERE {condition}; "
                                      : $"{BuildRaise("delete", fks.ForeignTableName, name)} WHERE EXISTS (SELECT 1 FROM [{fks.TableName}] WHERE {condition}); "
                       };
        }

        private static string BuildReferenceCheck(ForeignKeySchema fks, string action, string triggerName)
        {
            // As in SQL Server, a foreign key is not checked if any of its columns is NULL.
            var notNull = string.Join(" AND ", fks.Columns.Select(column => $"NEW.[{column.ColumnName}] IS NOT NULL"));
            var condition = string.Join(
                " AND ",
                fks.Columns.Select(column => $"[{column.ForeignColumnName}] = NEW.[{column.ColumnName}]"));

            return
                $"{BuildRaise(action, fks.TableName, triggerName)} WHERE {notNull} AND NOT EXISTS (SELECT 1 FROM [{fks.ForeignTableName}] WHERE {condition}); ";
        }

        private static string BuildRaise(string action, string table, string triggerName)
        {
            var message = $"{action} on table {table} violates foreign key constraint {triggerName}".Replace("'", "''");
            return $"SELECT RAISE(ROLLBACK, '{message}')";
        }
    }
}
