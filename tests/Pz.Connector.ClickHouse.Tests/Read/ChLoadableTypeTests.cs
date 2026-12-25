using Apache.Arrow;
using Apache.Arrow.Types;
using Pz.Connectors.Abstractions;

namespace Pz.Connector.ClickHouse.Tests;

/// <summary>pz can load only the Arrow types below, and one column of any other type fails the whole
/// read. So every readable ClickHouse type is read from a real server and held to that list.</summary>
[Collection("clickhouse")]
[Trait("Category", "Docker")]
public sealed class ChLoadableTypeTests
{
    private readonly ClickHouseFixture _ch;

    public ChLoadableTypeTests(ClickHouseFixture ch)
    {
        _ch = ch;
        DockerFacts.SkipUnlessDocker();
    }

    /// <summary>pz's own list: <c>ArrowInterop.ToDuckDbType</c>.</summary>
    private static bool Loads(IArrowType type) => type switch
    {
        ListType list => Loads(list.ValueDataType),
        MapType map => Loads(map.KeyField.DataType) && Loads(map.ValueField.DataType),
        StructType row => row.Fields.All(f => Loads(f.DataType)),
        TimestampType time => time.Unit == TimeUnit.Microsecond,
        Int32Type or Int64Type or DoubleType or Decimal128Type or StringType or BooleanType or Date32Type => true,
        _ => false,
    };

    private async Task<RecordBatch> ReadAsync(string sql)
    {
        await using var source = await ((ISourceConnector)new ChConnector()).OpenAsync(new ConnectorConfig(_ch.ConnectionConfig("default")), default);
        var spec = new DatasetSpec("clickhouse", "t", new Dictionary<string, object?> { ["query"] = sql });
        var schema = (await source.GetSchemaAsync(spec, default)).Schema;
        RecordBatch? only = null;
        foreach (var partition in await source.PlanReadAsync(spec, ReadHints.None, default))
        {
            await foreach (var batch in partition.ReadAsync(BatchOptions.Default, default))
            {
                Assert.Null(only);
                only = batch;
            }
        }

        Assert.Equal(schema.FieldsList.Select(f => f.DataType.TypeId), only!.Schema.FieldsList.Select(f => f.DataType.TypeId));
        return only;
    }

    [SkippableFact]
    public async Task Every_readable_type_arrives_as_one_pz_can_load()
    {
        string[] values =
        [
            "toInt8(-1)", "toInt16(-1)", "toInt32(-1)", "toInt64(-1)", "toUInt8(1)", "toUInt16(1)", "toUInt32(1)", "toUInt64(1)",
            "toInt128(1)", "toUInt256(1)", "toFloat32(1)", "toFloat64(1)", "toDecimal32(1, 2)", "toDecimal64(1, 2)", "toDecimal128(1, 2)",
            "toDecimal256(1, 40)", "true", "'a'", "toFixedString('ab', 4)", "toLowCardinality('a')", "toLowCardinality(toNullable('a'))",
            "toDate('2024-01-01')", "toDate32('2024-01-01')", "toDateTime(1)", "toDateTime(1, 'Asia/Tokyo')",
            "toDateTime64(1, 0)", "toDateTime64(1, 3, 'UTC')", "toDateTime64(1, 6)", "toDateTime64(1, 9, 'UTC')",
            "toNullable(toUInt16(1))", "CAST(NULL AS Nullable(DateTime))", "CAST(NULL AS Nullable(Float32))",
            "generateUUIDv4()", "toIPv4('1.2.3.4')", "CAST('a' AS Enum8('a' = 1))",
            "[1, 2]", "[[toFloat32(1)]]", "[toNullable(toUInt64(1)), NULL]", "[toDate('2024-01-01')]", "[toDateTime64(1, 3)]",
            "map('a', 1)", "map(toUInt8(1), [toInt16(2)])", "tuple(1, 'a')", "CAST((1, 2) AS Tuple(`a b` UInt8, `c{d}` Array(Float32)))"
                .Replace("(1, 2)", "(1, [2])"),
        ];
        var batch = await ReadAsync("SELECT " + string.Join(", ", values.Select((v, i) => $"{v} AS c{i}")));

        var wrong = batch.Schema.FieldsList.Select((f, i) => (Field: f, Value: values[i])).Where(c => !Loads(c.Field.DataType))
            .Select(c => $"{c.Value} -> {c.Field.DataType.Name}");
        Assert.Empty(wrong);
    }

    /// <summary>The server prints these names escaped, and the cast has to quote them again: getting either
    /// side wrong lets a name end its quotes and be read as SQL.</summary>
    [SkippableFact]
    public async Task Field_and_column_names_with_quotes_and_backslashes_stay_names()
    {
        string[] names = ["a`b", @"a\", @"a\`b", @"x` UInt8), 1) AS y, (SELECT 1 --"];
        var fields = string.Join(", ", names.Select(n => $"{ChSql.Quote(n)} UInt8"));
        var batch = await ReadAsync($"SELECT CAST((1, 2, 3, 4) AS Tuple({fields})) AS t, toUInt8(5) AS {ChSql.Quote(@"c`\")}");

        Assert.Equal(["t", @"c`\"], batch.Schema.FieldsList.Select(f => f.Name));
        var row = (StructArray)batch.Column(0);
        Assert.Equal(names, ((StructType)row.Data.DataType).Fields.Select(f => f.Name));
        Assert.Equal([1, 2, 3, 4], row.Fields.Select(f => ((Int32Array)f).GetValue(0)!.Value));
    }

    [SkippableFact]
    public async Task Converted_values_are_the_same_values()
    {
        var batch = await ReadAsync("""
            SELECT toUInt64(18446744073709551615) AS u64, toUInt32(4294967295) AS u32, toUInt8(255) AS u8, toInt8(-128) AS i8,
              toFloat32(0.5) AS f32, toDateTime('2024-01-02 03:04:05', 'Asia/Tokyo') AS dt,
              toDateTime64('2024-01-02 03:04:05.123456789', 9, 'UTC') AS ns, CAST(NULL AS Nullable(UInt16)) AS nothing,
              [toUInt8(1), 255] AS list, toFixedString('ab', 4) AS fixed, toDate32('1900-01-02') AS old
            """);

        Assert.Equal("18446744073709551615", ((Decimal128Array)batch.Column("u64")).GetString(0));
        Assert.Equal(4294967295, ((Int64Array)batch.Column("u32")).GetValue(0));
        Assert.Equal(255, ((Int32Array)batch.Column("u8")).GetValue(0));
        Assert.Equal(-128, ((Int32Array)batch.Column("i8")).GetValue(0));
        Assert.Equal(0.5, ((DoubleArray)batch.Column("f32")).GetValue(0));
        Assert.Equal(new DateTimeOffset(2024, 1, 1, 18, 4, 5, TimeSpan.Zero), ((TimestampArray)batch.Column("dt")).GetTimestamp(0));
        Assert.Equal(new DateTimeOffset(2024, 1, 2, 3, 4, 5, TimeSpan.Zero).AddMicroseconds(123456), ((TimestampArray)batch.Column("ns")).GetTimestamp(0));
        Assert.True(batch.Column("nothing").IsNull(0));
        Assert.Equal([1, 255], ((Int32Array)((ListArray)batch.Column("list")).Values).Select(v => v!.Value));
        Assert.Equal("ab", ((StringArray)batch.Column("fixed")).GetString(0));
        Assert.Equal(new DateOnly(1900, 1, 2), ((Date32Array)batch.Column("old")).GetDateOnly(0));
    }
}
