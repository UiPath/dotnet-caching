using StackExchange.Redis;
using UiPath.Caching.Migration.KeyMove;
using UiPath.Caching.Tests.Redis;

namespace UiPath.Caching.Migration.Tests.LibraryTests.KeyMove;

[Collection("RedisIntegration")]
[Trait("Category", "Integration")]
public class GuardedDeleteTests(RedisContainerFixture fixture)
{
    private static readonly TimeSpan Life = TimeSpan.FromMinutes(5);

    private static KeyCheck Expiring => new(KeyMoveKind.String, RequireExpiry: true);

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task An_identity_guard_deletes_under_the_identity_and_refuses_another_or_an_absent_record(bool useScripts)
    {
        await using var env = await MoveTestEnvironment.CreateAsync(fixture, useScripts);
        var key = env.Make("data");
        await env.Db.StringSetAsync(key, "v");

        (await env.Scripts.GuardedDeleteAsync(key, env.Ctl, DeleteGuard.Identity, "other")).Should().Be(MoveScripts.IdentityMismatch);
        (await env.Db.KeyExistsAsync(key)).Should().BeTrue();
        (await env.Scripts.GuardedDeleteAsync(key, env.Make("nothing"), DeleteGuard.Identity, MoveTestEnvironment.Id)).Should().Be(MoveScripts.IdentityMismatch, "an absent record is a mismatch");
        (await env.Scripts.GuardedDeleteAsync(key, env.Ctl, DeleteGuard.Identity, MoveTestEnvironment.Id)).Should().Be(1);
        (await env.Scripts.GuardedDeleteAsync(key, env.Ctl, DeleteGuard.Identity, MoveTestEnvironment.Id)).Should().Be(0);
    }

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task A_guard_that_allows_no_record_deletes_when_none_exists_and_still_refuses_another_identity(bool useScripts)
    {
        await using var env = await MoveTestEnvironment.CreateAsync(fixture, useScripts);
        var key = env.Make("data");
        await env.Db.StringSetAsync(key, "v");
        var absent = env.Make("absent-record");

        (await env.Scripts.GuardedDeleteAsync(key, env.Ctl, DeleteGuard.IdentityOrNoRecord, "other")).Should().Be(MoveScripts.IdentityMismatch);
        (await env.Db.KeyExistsAsync(key)).Should().BeTrue();
        (await env.Scripts.GuardedDeleteAsync(key, absent, DeleteGuard.IdentityOrNoRecord, "any")).Should().Be(1);
    }

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task An_epoch_guard_deletes_a_record_not_above_the_epoch_and_keeps_a_newer_one(bool useScripts)
    {
        await using var env = await MoveTestEnvironment.CreateAsync(fixture, useScripts);

        (await env.Scripts.GuardedDeleteAsync(env.Ctl, env.Ctl, DeleteGuard.EpochAtMost, "0")).Should().Be(MoveScripts.IdentityMismatch);
        (await env.Db.KeyExistsAsync(env.Ctl)).Should().BeTrue("the record is at epoch 1");
        (await env.Scripts.GuardedDeleteAsync(env.Ctl, env.Ctl, DeleteGuard.EpochAtMost, "1")).Should().Be(1);
        (await env.Db.KeyExistsAsync(env.Ctl)).Should().BeFalse();
    }

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task A_lease_in_the_guard_slot_must_still_be_the_callers(bool useScripts)
    {
        await using var env = await MoveTestEnvironment.CreateAsync(fixture, useScripts);
        var lease = env.Make("lease");
        await env.Db.StringSetAsync(lease, "mine");
        var target = env.Ctl;

        (await env.Scripts.GuardedDeleteAsync(target, target, DeleteGuard.Identity, MoveTestEnvironment.Id, new LeaseFence(lease, "theirs"))).Should().Be(MoveScripts.LeaseNotHeld);
        (await env.Db.KeyExistsAsync(target)).Should().BeTrue();
        (await env.Scripts.GuardedDeleteAsync(target, target, DeleteGuard.Identity, MoveTestEnvironment.Id, new LeaseFence(lease, "mine"))).Should().Be(1);
    }

    [Fact]
    public async Task One_aborted_exec_with_every_predicate_holding_is_sent_again_in_the_fallback()
    {
        await using var env = await MoveTestEnvironment.CreateAsync(fixture, useScripts: false);
        var key = env.Make("data");
        await env.Db.StringSetAsync(key, "v");
        await using var harness = await WatchAbortHarness.CreateAsync(env, fixture.ConnectionString, toForce: 1);

        var code = await new MoveScripts(harness.Database, useScripts: false, env.ServerVersion).GuardedDeleteAsync(key, env.Ctl, DeleteGuard.Identity, MoveTestEnvironment.Id);

        code.Should().Be(1);
        harness.Aborted.Should().Be(1);
        harness.Executions.Should().BeGreaterThanOrEqualTo(2);
        (await env.Db.KeyExistsAsync(key)).Should().BeFalse();
    }

    [Fact]
    public async Task An_exec_that_aborts_on_every_attempt_throws_and_deletes_nothing()
    {
        await using var env = await MoveTestEnvironment.CreateAsync(fixture, useScripts: false);
        var key = env.Make("data");
        await env.Db.StringSetAsync(key, "v");
        await using var harness = await WatchAbortHarness.CreateAsync(env, fixture.ConnectionString, toForce: int.MaxValue);

        var act = () => new MoveScripts(harness.Database, useScripts: false, env.ServerVersion).GuardedDeleteAsync(key, env.Ctl, DeleteGuard.Identity, MoveTestEnvironment.Id);

        await act.Should().ThrowAsync<RedisException>();
        harness.Executions.Should().Be(MoveScripts.MaxWatchAborts);
        (await env.Db.KeyExistsAsync(key)).Should().BeTrue();
    }

    [Fact]
    public async Task A_record_that_changes_identity_under_the_aborted_exec_refuses_the_delete()
    {
        await using var env = await MoveTestEnvironment.CreateAsync(fixture, useScripts: false);
        var key = env.Make("data");
        await env.Db.StringSetAsync(key, "v");
        await using var harness = await WatchAbortHarness.CreateAsync(env, fixture.ConnectionString, toForce: 1, touch: other => other.HashSetAsync(env.Ctl, "id", "moved"));

        var code = await new MoveScripts(harness.Database, useScripts: false, env.ServerVersion).GuardedDeleteAsync(key, env.Ctl, DeleteGuard.Identity, MoveTestEnvironment.Id);

        code.Should().Be(MoveScripts.IdentityMismatch);
        (await env.Db.KeyExistsAsync(key)).Should().BeTrue("the identity changed between the abort and the retry");
    }

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task A_checked_delete_leaves_a_key_of_another_type_or_without_a_TTL_and_deletes_one_that_passes(bool useScripts)
    {
        await using var env = await MoveTestEnvironment.CreateAsync(fixture, useScripts);
        Assert.SkipUnless(useScripts || env.ServerVersion >= MoveScripts.ExpiryFlagMinimum, "Without scripts the TTL is held to the delete only from Redis 7.0.");
        var hash = env.Make("hash");
        await env.Db.HashSetAsync(hash, "f", "live");
        await env.Db.KeyExpireAsync(hash, Life);
        var bare = env.Make("bare");
        await env.Db.StringSetAsync(bare, "live");
        var good = env.Make("good");
        await env.Db.StringSetAsync(good, "v", Life);

        (await DeleteAsync(env.Scripts, env, hash, Expiring)).Should().Be(MoveScripts.WrongKind);
        (await DeleteAsync(env.Scripts, env, bare, Expiring)).Should().Be(MoveScripts.NoKeyExpiry);
        (await env.Db.KeyExistsAsync(hash)).Should().BeTrue();
        (await env.Db.KeyExistsAsync(bare)).Should().BeTrue();
        (await env.Db.KeyTimeToLiveAsync(hash)).Should().NotBeNull("a refused delete changes nothing of the key");
        (await DeleteAsync(env.Scripts, env, good, Expiring)).Should().Be(1);
        (await DeleteAsync(env.Scripts, env, good, Expiring)).Should().Be(0, "a key that is gone needs no delete");
        (await DeleteAsync(env.Scripts, env, bare, new KeyCheck(KeyMoveKind.String, RequireExpiry: false))).Should().Be(1, "no TTL was asked for");
        (await DeleteAsync(env.Scripts, env, hash, new KeyCheck(KeyMoveKind.Hash, RequireExpiry: true))).Should().Be(1);
    }

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task A_checked_delete_asks_the_identity_before_the_key(bool useScripts)
    {
        await using var env = await MoveTestEnvironment.CreateAsync(fixture, useScripts);
        var bare = env.Make("bare");
        await env.Db.StringSetAsync(bare, "live");

        (await env.Scripts.GuardedDeleteAsync(bare, env.Ctl, DeleteGuard.Identity, "other", check: Expiring)).Should().Be(MoveScripts.IdentityMismatch);
        (await env.Db.KeyExistsAsync(bare)).Should().BeTrue();
    }

    // The fallback reads the key and then opens its transaction. The writer here lands between the two, the place a check made before the delete cannot see.
    [Theory]
    [InlineData("persist", true, MoveScripts.NoKeyExpiry)]
    [InlineData("hash", true, MoveScripts.WrongKind)]
    [InlineData("hash", false, MoveScripts.WrongKind)]
    public async Task A_key_a_writer_changes_between_the_read_and_the_transaction_of_the_fallback_is_kept(string change, bool requireExpiry, long expected)
    {
        await using var env = await MoveTestEnvironment.CreateAsync(fixture, useScripts: false);
        Assert.SkipUnless(env.ServerVersion >= MoveScripts.ExpiryFlagMinimum, "Without scripts the TTL is held to the delete only from Redis 7.0.");
        var key = env.Make("data");
        await env.Db.StringSetAsync(key, "v", Life);
        var changed = 0;
        var database = InterceptingProxy.Wrap(env.Db, (method, _) =>
        {
            if (method.Name == nameof(IDatabase.CreateTransaction) && Interlocked.Exchange(ref changed, 1) == 0)
            {
                Change(env.Db, key, change);
            }

            return InterceptingProxy.Proceed;
        });

        var code = await DeleteAsync(new MoveScripts(database, useScripts: false, env.ServerVersion), env, key, new KeyCheck(KeyMoveKind.String, requireExpiry));

        code.Should().Be(expected);
        changed.Should().Be(1, "the writer ran after the read of the first attempt");
        (await env.Db.KeyExistsAsync(key)).Should().BeTrue("the live value a writer put there is not the key the purge was to delete");
    }

    [Theory]
    [InlineData("persist", MoveScripts.NoKeyExpiry)]
    [InlineData("hash", MoveScripts.WrongKind)]
    public async Task A_key_a_writer_changes_under_the_watch_of_the_fallback_aborts_the_delete_and_is_kept(string change, long expected)
    {
        await using var env = await MoveTestEnvironment.CreateAsync(fixture, useScripts: false);
        Assert.SkipUnless(env.ServerVersion >= MoveScripts.ExpiryFlagMinimum, "Without scripts the TTL is held to the delete only from Redis 7.0.");
        var key = env.Make("data");
        await env.Db.StringSetAsync(key, "v", Life);
        await using var harness = await WatchAbortHarness.CreateAsync(env, fixture.ConnectionString, toForce: 1, watched: key, touch: other =>
        {
            Change(other, key, change);
            return Task.CompletedTask;
        });

        var code = await DeleteAsync(new MoveScripts(harness.Database, useScripts: false, env.ServerVersion), env, key, Expiring);

        code.Should().Be(expected);
        (await env.Db.KeyExistsAsync(key)).Should().BeTrue();
    }

    [Fact]
    public async Task The_fallback_on_a_server_too_old_to_hold_the_TTL_to_the_delete_leaves_a_key_that_must_have_one()
    {
        await using var env = await MoveTestEnvironment.CreateAsync(fixture, useScripts: false);
        var key = env.Make("data");
        await env.Db.StringSetAsync(key, "v", Life);
        var old = new MoveScripts(env.Db, useScripts: false, new Version(6, 2));

        (await DeleteAsync(old, env, key, Expiring)).Should().Be(MoveScripts.ExpiryUncheckable);
        (await env.Db.KeyExistsAsync(key)).Should().BeTrue();
        (await DeleteAsync(old, env, key, new KeyCheck(KeyMoveKind.String, RequireExpiry: false))).Should().Be(1, "the type alone is held by the watch on any version");
    }

    private static Task<long> DeleteAsync(MoveScripts scripts, MoveTestEnvironment env, RedisKey key, KeyCheck check) =>
        scripts.GuardedDeleteAsync(key, env.Ctl, DeleteGuard.Identity, MoveTestEnvironment.Id, check: check);

    // What a writer of live data does to a key the purge is about to delete: it drops the TTL, or it stores a value of another type under the name.
    private static void Change(IDatabase database, RedisKey key, string change)
    {
        if (change == "persist")
        {
            database.KeyPersist(key);
            return;
        }

        database.KeyDelete(key);
        database.HashSet(key, "f", "live");
        database.KeyExpire(key, Life);
    }
}
