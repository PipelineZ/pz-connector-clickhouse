using System.Text;

namespace Pz.Connector.ClickHouse;

/// <summary>A table named the way ClickHouse names it: <c>table</c> (in the connection's database) or
/// <c>database.table</c>. A name is an object name, never a SQL fragment, so a backtick is refused
/// rather than escaped -- there is no legitimate ClickHouse object a user would name that way through
/// pz, and accepting one would make the quoted form ambiguous to a reader of the logs.</summary>
internal readonly record struct ChTableRef(string Database, string Table)
{
    public string Quoted => $"{ChSql.Quote(Database)}.{ChSql.Quote(Table)}";

    public string Display => $"{Database}.{Table}";

    public ChTableRef WithTable(string table) => this with { Table = table };

    public static bool TryParse(string entity, string defaultDatabase, out ChTableRef table, out string? error)
    {
        table = default;
        if (string.IsNullOrEmpty(entity) || entity.Contains('`'))
        {
            error = $"entity '{entity}' must be 'table' or 'database.table' and must not contain a backtick";
            return false;
        }

        var parts = entity.Split('.');
        if (parts.Length > 2 || parts.Any(p => p.Length == 0))
        {
            error = $"entity '{entity}' must be 'table' or 'database.table' (one dot at most, no empty part)";
            return false;
        }

        table = parts.Length == 2 ? new ChTableRef(parts[0], parts[1]) : new ChTableRef(defaultDatabase, parts[0]);
        error = null;
        return true;
    }
}

internal static class ChSql
{
    /// <summary>ClickHouse reads backslash escapes inside backquotes, so a backslash needs escaping as much as
    /// a backtick does: a name ending in one would otherwise swallow the closing quote.</summary>
    public static string Quote(string identifier) =>
        $"`{identifier.Replace(@"\", @"\\", StringComparison.Ordinal).Replace("`", "``", StringComparison.Ordinal)}`";

    /// <summary>The name inside a backquoted identifier. ClickHouse prints special characters with a
    /// backslash (<c>\`</c>, <c>\\</c>, <c>\n</c>) and accepts a doubled backtick as well.</summary>
    public static string Unquote(string quoted)
    {
        var name = new StringBuilder(quoted.Length);
        for (var i = 1; i < quoted.Length - 1; i++)
        {
            var c = quoted[i];
            if (c == '\\' && i + 1 < quoted.Length - 1)
            {
                c = quoted[++i] switch
                {
                    'b' => '\b', 'f' => '\f', 'n' => '\n', 'r' => '\r', 't' => '\t', '0' => '\0', 'a' => '\a', 'v' => '\v',
                    var other => other,
                };
            }
            else if (c == '`')
            {
                i++; // the first of a doubled backtick
            }

            name.Append(c);
        }

        return name.ToString();
    }

    public static string Literal(string value) =>
        $"'{value.Replace(@"\", @"\\", StringComparison.Ordinal).Replace("'", @"\'", StringComparison.Ordinal)}'";

    public static string Columns(IEnumerable<string> names) => string.Join(", ", names.Select(Quote));
}
