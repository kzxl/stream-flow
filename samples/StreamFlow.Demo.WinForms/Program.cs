using System;
using System.Collections.Generic;
using System.Drawing;
using System.Globalization;
using System.IO;
using System.Runtime.InteropServices;
using System.Text;
using System.Threading.Tasks;
using System.Windows.Forms;
using StreamFlow.Client;

namespace StreamFlow.Demo.WinForms;

internal static class Program
{
    private const string DefaultServer = "http://127.0.0.1:5188";
    private const int ExitOk = 0;
    private const int ExitFailure = 1;
    private const int ExitTimeout = 2;
    private const int ExitUsage = 64;

#if NET462
    private const string RuntimeTag = "net462";
#else
    private const string RuntimeTag = "net8";
#endif

    /// <summary>
    /// <c>StreamFlow.Demo.WinForms [--server &lt;url&gt;] [--capture-dir &lt;dir&gt;]</c>.
    /// With <c>--capture-dir</c> the real form runs the burst, gap-replay, and epoch-resync flows against the live
    /// server, saves two screenshots, prints a JSON summary, and exits (0 = success).
    /// </summary>
    [STAThread]
    private static int Main(string[] args)
    {
        if (!TryParseArgs(args, out Uri? server, out string? captureDir, out string? error))
        {
            WriteStdErr(error + Environment.NewLine + "Usage: StreamFlow.Demo.WinForms [--server <url>] [--capture-dir <dir>]");
            return ExitUsage;
        }

#if NET8_0_OR_GREATER
        Application.SetHighDpiMode(HighDpiMode.SystemAware);
#endif
        Application.EnableVisualStyles();
        Application.SetCompatibleTextRenderingDefault(false);

        if (captureDir == null)
        {
            using var form = new DemoForm(server!);
            Application.Run(form);
            return ExitOk;
        }

        return RunCapture(server!, Path.GetFullPath(captureDir));
    }

    private static int RunCapture(Uri server, string captureDir)
    {
        int exitCode = ExitFailure;
        var summary = new CaptureSummary(server, captureDir);
        using (var form = new DemoForm(server)
        {
            AutoConnectOnShown = false,
            StartPosition = FormStartPosition.Manual,
            Location = new Point(40, 40)
        })
        {
            form.Shown += async (sender, e) =>
            {
                try
                {
                    await RunCaptureFlowAsync(form, captureDir, summary);
                    exitCode = ExitOk;
                }
                catch (Exception ex)
                {
                    exitCode = ex is TimeoutException ? ExitTimeout : ExitFailure;
                    summary.Error = ex.GetType().Name + ": " + ex.Message;
                    form.Log("capture failed · " + summary.Error);
                }
                finally
                {
                    summary.Log.AddRange(form.LogHistory);
                    form.Close();
                }
            };

            Application.Run(form);
        }

        summary.ExitCode = exitCode;
        string json = summary.ToJson();
        try
        {
            Directory.CreateDirectory(captureDir);
            File.WriteAllText(Path.Combine(captureDir, "winforms-" + RuntimeTag + "-summary.json"), json, new UTF8Encoding(false));
        }
        catch (Exception ex) when (ex is IOException || ex is UnauthorizedAccessException)
        {
            WriteStdErr("Could not write summary file: " + ex.Message);
        }

        WriteStdOut(json);
        return exitCode;
    }

    private static async Task RunCaptureFlowAsync(DemoForm form, string captureDir, CaptureSummary summary)
    {
        Directory.CreateDirectory(captureDir);

        await form.StartAsync();
        if (!await form.WaitForReadyAsync(TimeSpan.FromSeconds(10)))
        {
            throw new TimeoutException("Stream did not become ready (connected + snapshot rows bound) within 10 s.");
        }

        summary.ConnId = form.ConnectionId;
        summary.InitialRows = form.RowCount;

        BurstResult burst = await form.RunBurstAsync(2000, 25);
        summary.Burst = burst;
        string burstPng = Path.Combine(captureDir, "winforms-" + RuntimeTag + "-burst.png");
        form.SaveScreenshot(burstPng);
        summary.Screenshots.Add(burstPng);

        summary.GapReplay = await form.SimulateGapReplayAsync(50);
        summary.Resync = await form.ForceEpochResyncAsync();
        await Task.Delay(250);
        string replayPng = Path.Combine(captureDir, "winforms-" + RuntimeTag + "-replay-resync.png");
        form.SaveScreenshot(replayPng);
        summary.Screenshots.Add(replayPng);

        summary.Totals = new[]
        {
            new KeyValuePair<string, long>("rawEvents", form.RawEvents),
            new KeyValuePair<string, long>("uiRedraws", form.UiRedraws),
            new KeyValuePair<string, long>("staleDropped", form.StaleDropped),
            new KeyValuePair<string, long>("replayed", form.Replayed),
            new KeyValuePair<string, long>("resyncs", form.Resyncs)
        };
    }

    private static bool TryParseArgs(string[] args, out Uri? server, out string? captureDir, out string? error)
    {
        string serverText = DefaultServer;
        captureDir = null;
        server = null;
        error = null;

        for (int i = 0; i < args.Length; i++)
        {
            string arg = args[i];
            string? inlineValue = null;
            int eq = arg.IndexOf('=');
            if (arg.StartsWith("--", StringComparison.Ordinal) && eq > 0)
            {
                inlineValue = arg.Substring(eq + 1);
                arg = arg.Substring(0, eq);
            }

            switch (arg.ToLowerInvariant())
            {
                case "--server":
                    if (!TryTakeValue(args, ref i, inlineValue, out string? s))
                    {
                        error = "--server requires a value.";
                        return false;
                    }

                    serverText = s!;
                    break;
                case "--capture-dir":
                    if (!TryTakeValue(args, ref i, inlineValue, out string? d))
                    {
                        error = "--capture-dir requires a value.";
                        return false;
                    }

                    captureDir = d;
                    break;
                default:
                    error = "Unknown argument '" + args[i] + "'.";
                    return false;
            }
        }

        if (!Uri.TryCreate(serverText, UriKind.Absolute, out server)
            || (server.Scheme != Uri.UriSchemeHttp && server.Scheme != Uri.UriSchemeHttps))
        {
            error = "--server must be an absolute http(s) URL.";
            server = null;
            return false;
        }

        return true;
    }

    private static bool TryTakeValue(string[] args, ref int i, string? inlineValue, out string? value)
    {
        if (inlineValue != null)
        {
            value = inlineValue;
            return inlineValue.Length > 0;
        }

        if (i + 1 < args.Length && !args[i + 1].StartsWith("--", StringComparison.Ordinal))
        {
            value = args[++i];
            return true;
        }

        value = null;
        return false;
    }

    private static void WriteStdOut(string text)
    {
        EnsureConsole();
        try
        {
            Console.Out.WriteLine(text);
            Console.Out.Flush();
        }
        catch (IOException)
        {
            // No usable stdout (detached WinExe).
        }
    }

    private static void WriteStdErr(string text)
    {
        EnsureConsole();
        try
        {
            Console.Error.WriteLine(text);
            Console.Error.Flush();
        }
        catch (IOException)
        {
            // No usable stderr (detached WinExe).
        }
    }

    private static bool _consoleChecked;

    /// <summary>A WinExe has no console: attach to the parent's unless stdout is already redirected (pipe/file).</summary>
    private static void EnsureConsole()
    {
        if (_consoleChecked)
        {
            return;
        }

        _consoleChecked = true;
        if (!Console.IsOutputRedirected)
        {
            AttachConsole(AttachParentProcess);
        }
    }

    private const int AttachParentProcess = -1;

    [DllImport("kernel32.dll", SetLastError = true)]
    [return: MarshalAs(UnmanagedType.Bool)]
    private static extern bool AttachConsole(int processId);

    private sealed class CaptureSummary
    {
        public CaptureSummary(Uri server, string captureDir)
        {
            Server = server;
            CaptureDir = captureDir;
        }

        public Uri Server { get; }

        public string CaptureDir { get; }

        public int ExitCode { get; set; }

        public string? Error { get; set; }

        public string? ConnId { get; set; }

        public int InitialRows { get; set; }

        public BurstResult? Burst { get; set; }

        public GapReplayResult? GapReplay { get; set; }

        public ResyncResult? Resync { get; set; }

        public KeyValuePair<string, long>[] Totals { get; set; } = Array.Empty<KeyValuePair<string, long>>();

        public List<string> Screenshots { get; } = new List<string>();

        public List<string> Log { get; } = new List<string>();

        public string ToJson()
        {
            var sb = new StringBuilder(1024);
            sb.Append('{');
            Prop(sb, "ok", ExitCode == ExitOk ? "true" : "false", first: true);
            Prop(sb, "exitCode", Num(ExitCode));
            Prop(sb, "runtime", Str(RuntimeTag));
            Prop(sb, "server", Str(Server.ToString()));
            Prop(sb, "connId", ConnId == null ? "null" : Str(ConnId));
            Prop(sb, "initialRows", Num(InitialRows));

            if (Burst != null)
            {
                Prop(sb, "burst", "{"
                    + "\"published\":" + Num(Burst.Published)
                    + ",\"staleSent\":" + Num(Burst.StaleSent)
                    + ",\"rawEvents\":" + Num(Burst.RawEvents)
                    + ",\"uiRedraws\":" + Num(Burst.UiRedraws)
                    + ",\"redrawSavedPct\":" + Burst.RedrawSavedPercent.ToString("0.00", CultureInfo.InvariantCulture)
                    + ",\"staleDropped\":" + Num(Burst.StaleDropped)
                    + ",\"serverElapsedMs\":" + Burst.ServerElapsedMs.ToString("0.###", CultureInfo.InvariantCulture)
                    + ",\"clientElapsedMs\":" + Burst.ClientElapsedMs.ToString("0.#", CultureInfo.InvariantCulture)
                    + ",\"cursor\":" + Str(Burst.Cursor)
                    + "}");
            }

            if (GapReplay != null)
            {
                Prop(sb, "gapReplay", "{"
                    + "\"resumeCursor\":" + Str(GapReplay.ResumeCursor)
                    + ",\"finalCursor\":" + Str(GapReplay.FinalCursor)
                    + ",\"published\":" + Num(GapReplay.Published)
                    + ",\"replayed\":" + Num(GapReplay.Replayed)
                    + ",\"previousConnId\":" + (GapReplay.PreviousConnId == null ? "null" : Str(GapReplay.PreviousConnId))
                    + ",\"connId\":" + (GapReplay.ConnId == null ? "null" : Str(GapReplay.ConnId))
                    + "}");
            }

            if (Resync != null)
            {
                Prop(sb, "resync", "{"
                    + "\"previousCursor\":" + Str(Resync.PreviousCursor)
                    + ",\"finalCursor\":" + Str(Resync.FinalCursor)
                    + ",\"serverEpoch\":" + Str(Resync.ServerEpoch)
                    + ",\"rows\":" + Num(Resync.Rows)
                    + "}");
            }

            var totals = new StringBuilder("{");
            for (int i = 0; i < Totals.Length; i++)
            {
                if (i > 0)
                {
                    totals.Append(',');
                }

                totals.Append(Str(Totals[i].Key)).Append(':').Append(Num(Totals[i].Value));
            }

            Prop(sb, "totals", totals.Append('}').ToString());
            Prop(sb, "screenshots", JsonArray(Screenshots));
            Prop(sb, "log", JsonArray(Log));
            Prop(sb, "error", Error == null ? "null" : Str(Error));
            sb.Append('}');
            return sb.ToString();
        }

        private static void Prop(StringBuilder sb, string name, string rawValue, bool first = false)
        {
            if (!first)
            {
                sb.Append(',');
            }

            sb.Append(Str(name)).Append(':').Append(rawValue);
        }

        private static string Str(string value) => MinimalEnvelopeJson.EscapeString(value);

        private static string Num(long value) => value.ToString(CultureInfo.InvariantCulture);

        private static string JsonArray(List<string> values)
        {
            var sb = new StringBuilder("[");
            for (int i = 0; i < values.Count; i++)
            {
                if (i > 0)
                {
                    sb.Append(',');
                }

                sb.Append(Str(values[i]));
            }

            return sb.Append(']').ToString();
        }
    }
}
