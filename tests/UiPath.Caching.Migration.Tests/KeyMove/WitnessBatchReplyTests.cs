using StackExchange.Redis;
using UiPath.Caching.Migration.KeyMove;

namespace UiPath.Caching.Migration.Tests.KeyMove;

public sealed class WitnessBatchReplyTests
{
    private const string Id = "id5";

    // The places of a valid answer of two keys, with one checkpoint token and two witnesses.
    private const int TokenCountAt = 1;
    private const int TokenAt = 2;
    private const int PeerCountAt = 3;
    private const int ValueAt = 6;
    private const int SizeAt = 7;
    private const int DigestAt = 9;

    private static readonly RedisResult Null = Text(null);

    public static TheoryData<string> Malformed => ["short", "long", "count beyond the list", "negative count", "count as text", "null count", "member as number", "null member", "value as number", "value as list", "size as text", "negative size", "digest as number", "digest not decimal", "other identity", "identity as number", "null identity", "empty"];

    [Fact]
    public void A_valid_answer_gives_each_key_its_sample_and_the_shared_checkpoints()
    {
        var samples = WitnessBatchReply.Parse(RedisResult.Create(Valid()), Id, 2)!;

        samples.Should().HaveCount(2);
        samples[0].Value.Should().Be((RedisValue)"v");
        samples[0].Summary.Should().Be(new WitnessSummary(2, new WitnessDigest(2, 77, true), 1, new WitnessDigest(1, 33, true)));
        samples[1].Value.IsNull.Should().BeTrue();
        samples[1].Summary!.Value.Tokens.Should().Be(0);
        samples.Should().OnlyContain(sample => sample.Id == Id && sample.Checkpoints.Tokens.Length == 1 && sample.Checkpoints.PeerWitnesses.Length == 2);
    }

    [Theory]
    [MemberData(nameof(Malformed))]
    public void No_part_of_a_malformed_answer_is_used(string fault) =>
        WitnessBatchReply.Parse(RedisResult.Create(Broken(fault)), Id, 2).Should().BeNull();

    [Fact]
    public void A_refusal_or_an_answer_that_is_no_list_gives_nothing()
    {
        WitnessBatchReply.Parse(Null, Id, 2).Should().BeNull();
        WitnessBatchReply.Parse(Text("OK"), Id, 2).Should().BeNull();
        WitnessBatchReply.Parse(Number(1), Id, 2).Should().BeNull();
    }

    // The answer of keys with these values, no evidence and no checkpoint.
    internal static RedisResult Answer(string id, string[] values) =>
        RedisResult.Create([Text(id), Number(0), Number(0), .. values.SelectMany(value => new[] { Text(value), Number(0), Number(0), Null, Null, Null, Null })]);

    private static RedisResult[] Valid() =>
    [
        Text(Id), Number(1), Text("c1"), Number(2), Text("p1"), Text("p2"),
        Text("v"), Number(2), Number(1), Text("2"), Text("77"), Text("1"), Text("33"),
        Null, Number(0), Number(0), Null, Null, Null, Null,
    ];

    private static RedisResult[] Broken(string fault) => fault switch
    {
        "short" => Valid()[..^1],
        "long" => [.. Valid(), Null],
        "count beyond the list" => With(PeerCountAt, Number(1000)),
        "negative count" => With(TokenCountAt, Number(-1)),
        "count as text" => With(TokenCountAt, Text("1")),
        "null count" => With(TokenCountAt, Null),
        "member as number" => With(TokenAt, Number(5)),
        "null member" => With(TokenAt, Null),
        "value as number" => With(ValueAt, Number(5)),
        "value as list" => With(ValueAt, RedisResult.Create([Text("v")])),
        "size as text" => With(SizeAt, Text("2")),
        "negative size" => With(SizeAt, Number(-2)),
        "digest as number" => With(DigestAt, Number(2)),
        "digest not decimal" => With(DigestAt, Text("2x")),
        "other identity" => With(0, Text("id6")),
        "identity as number" => With(0, Number(5)),
        "null identity" => With(0, Null),
        _ => [],
    };

    private static RedisResult[] With(int at, RedisResult part)
    {
        var parts = Valid();
        parts[at] = part;
        return parts;
    }

    private static RedisResult Text(string? value) => RedisResult.Create((RedisValue)value, ResultType.BulkString);

    private static RedisResult Number(long value) => RedisResult.Create((RedisValue)value, ResultType.Integer);
}
