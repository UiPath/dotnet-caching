using StackExchange.Redis;

namespace UiPath.Caching.Migration.Tests.KeyMove;

// The supersession marker of a key as the tests set it and read it back: a field of the control record of N's slot.
internal static class MarkerKit
{
    extension(KeyMoveKit kit)
    {
        public RedisKey Control(string key) => kit.Names.ControlFor(kit.Group, kit.N(key));

        public string Field(string key) => kit.Names.MarkerField(kit.L(key));

        public async Task<string?> MarkerAsync(string key) => await kit.Db.HashGetAsync(kit.Control(key), kit.Field(key));

        // A marker of the identity in force, with L holding an older copy, as a writer that stopped after its first step leaves them.
        public async Task LeaveSupersededAsync(string key, string older, string nonce = "n0")
        {
            await kit.Db.StringSetAsync(kit.L(key), older);
            await kit.Db.HashSetAsync(kit.Control(key), kit.Field(key), $"{kit.Id}|{nonce}");
        }
    }
}
