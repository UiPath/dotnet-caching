using System.Diagnostics;
using System.Globalization;
using System.Text.Json;

namespace UiPath.Caching.Migration.Tests.MixedVersion;

internal enum PeerBinary
{
    Released,
    Current,
    Source,
}

internal sealed class PeerProcess : IAsyncDisposable
{
    private readonly Process _process;
    private readonly Task<string> _errors;

    public PeerProcess(string endpoint, string scope, string name, TimeSpan cap, bool broadcast, PeerBinary binary = PeerBinary.Released, bool golden = false, bool holdSubscription = false)
    {
        var startInfo = new ProcessStartInfo(Environment.GetEnvironmentVariable("DOTNET_HOST_PATH") ?? "dotnet")
        {
            RedirectStandardInput = true,
            RedirectStandardOutput = true,
            RedirectStandardError = true,
            UseShellExecute = false,
        };
        var released = binary == PeerBinary.Released;
        startInfo.ArgumentList.Add(Path.Join(AppContext.BaseDirectory, "peers", released ? "legacy" : "current", released ? "LegacyPeer.dll" : "CurrentPeer.dll"));
        startInfo.ArgumentList.Add(endpoint);
        startInfo.ArgumentList.Add(scope);
        startInfo.ArgumentList.Add(name);
        startInfo.ArgumentList.Add(cap.Ticks.ToString(CultureInfo.InvariantCulture));
        startInfo.ArgumentList.Add(broadcast.ToString());
        startInfo.ArgumentList.Add(holdSubscription.ToString());
        startInfo.ArgumentList.Add(golden.ToString());
        startInfo.ArgumentList.Add((binary == PeerBinary.Source).ToString());
        _process = Process.Start(startInfo) ?? throw new InvalidOperationException($"Could not start {name}.");
        _errors = _process.StandardError.ReadToEndAsync();
    }

    public async Task<PeerReply> ExecuteAsync(PeerCommand command, CancellationToken token)
    {
        await _process.StandardInput.WriteLineAsync(JsonSerializer.Serialize(command).AsMemory(), token);
        var line = await _process.StandardOutput.ReadLineAsync(token);
        return line is not null
            ? JsonSerializer.Deserialize<PeerReply>(line) ?? throw new InvalidOperationException($"Invalid reply to {command.Operation}.")
            : throw new InvalidOperationException($"Peer exited during {command.Operation}: {await _errors.WaitAsync(token)}");
    }

    public async Task<int> CloseInputAsync(CancellationToken token)
    {
        _process.StandardInput.Close();
        await _process.WaitForExitAsync(token);
        return _process.ExitCode;
    }

    public async Task KillAsync()
    {
        try
        {
            _process.Kill(entireProcessTree: true);
        }
        catch (InvalidOperationException) when (_process.HasExited)
        {
        }

        await _process.WaitForExitAsync();
    }

    public async ValueTask DisposeAsync()
    {
        using (_process)
        {
            await KillAsync();
        }
    }
}
