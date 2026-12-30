// Result reporting for the client matrix, see ../PROTOCOL.md.
using System.Diagnostics;
using System.Reflection;
using System.Runtime.CompilerServices;
using System.Text.Encodings.Web;
using System.Text.Json;
using Google;
using Grpc.Core;

static class Harness
{
    static readonly List<(string Id, string Note, Func<Task> Run)> features = [];
    static readonly JsonSerializerOptions json = new() { IncludeFields = true, Encoder = JavaScriptEncoder.UnsafeRelaxedJsonEscaping };
    static readonly Lock output = new();

    class NotAvailable(string reason) : Exception(reason);

    public static void Feature(string id, Action run, string note = null) => Feature(id, () => { run(); return Task.CompletedTask; }, note);
    public static void Feature(string id, Func<Task> run, string note = null) => features.Add((id, note, run));
    public static void Na(string id, string reason) => Feature(id, () => NoApi(reason));

    /// <summary>A note for Google.Cloud.Storage.V1 4.x only.</summary>
#if V4
    public static string Note4(string note) => note;
#else
    public static string Note4(string note) => null;
#endif

    /// <summary>The SDK has no public API for the running feature.</summary>
    public static void NoApi(string reason) => throw new NotAvailable(reason);

    public static void Emit(string kind, object value)
    {
        lock (output) Console.WriteLine($"@{kind} {value as string ?? JsonSerializer.Serialize(value, json)}");
    }

    public static Task RunAll() =>
        Parallel.ForEachAsync(features, new ParallelOptions { MaxDegreeOfParallelism = 8 }, async (f, _) => Emit("matrix", await Result(f)));

    static async Task<Dictionary<string, object>> Result((string Id, string Note, Func<Task> Run) f)
    {
        var res = new Dictionary<string, object> { ["feature"] = f.Id, ["status"] = "pass" };
        var start = Stopwatch.GetTimestamp();
        try
        {
            await Task.Run(f.Run);
            if (f.Note != null) res["note"] = f.Note;
        }
        catch (NotAvailable e)
        {
            (res["status"], res["reason"]) = ("na", e.Message);
        }
        catch (Exception e)
        {
            Console.Error.WriteLine($"{f.Id}: {e}");
            var line = e.StackTrace?.Split('\n').FirstOrDefault(l => l.Contains("/src/") && !l.Contains("Harness.cs"))?.Split('/').Last();
            (res["status"], res["reason"]) = ("fail", $"{e.GetType().Name}: {e.Message} ({line})");
        }
        res["ms"] = Math.Round(Stopwatch.GetElapsedTime(start).TotalMilliseconds, 1);
        return res;
    }

    /// <summary>Emits the public members of an SDK's types; overrides are listed where they were first declared.</summary>
    public static void Surface(params Type[] types)
    {
        foreach (var type in types)
        {
            var names = type.IsEnum ? Enum.GetNames(type) : type.GetMembers().Where(m => m is not (ConstructorInfo or Type) && Declared(m)).Select(m => m.Name);
            foreach (var name in names.Distinct()) Emit("surface", $"{type.FullName[(type.Namespace.Length + 1)..].Replace('+', '.')}.{name}");
        }

        bool Declared(MemberInfo m)
        {
            var method = m as MethodInfo ?? (m as PropertyInfo)?.GetMethod;
            if (m is MethodInfo { IsSpecialName: true }) return false;
            var first = method?.GetBaseDefinition().DeclaringType ?? m.DeclaringType;
            return first != typeof(object) && (first == m.ReflectedType || first.Assembly != m.ReflectedType.Assembly);
        }
    }

    // Typed, so that tuples may contain null.
    public static void Eq<T>(T got, T want) => Eq((object)got, want);

    public static void Eq(object got, object want)
    {
        string g = JsonSerializer.Serialize(got, json), w = JsonSerializer.Serialize(want, json);
        if (g != w) throw new Exception($"got {Short(g)}, want {Short(w)}");
        static string Short(string s) => s.Length > 200 ? s[..200] + "…" : s;
    }

    public static void Check(bool ok, [CallerArgumentExpression(nameof(ok))] string what = null)
    {
        if (!ok) throw new Exception($"not true: {what}");
    }

    public static T Throws<T>(Action run, [CallerArgumentExpression(nameof(run))] string what = null) where T : Exception
    {
        try { run(); }
        catch (T e) { return e; }
        throw new Exception($"no {typeof(T).Name} from {what}");
    }

    public static GoogleApiException Fails(int status, Action run, [CallerArgumentExpression(nameof(run))] string what = null)
    {
        var e = Throws<GoogleApiException>(run, what);
        return (int)e.HttpStatusCode == status ? e : throw new Exception($"got {(int)e.HttpStatusCode}, want {status} from {what}: {e.Error?.Message}");
    }

    public static void Fails(StatusCode code, Action run, [CallerArgumentExpression(nameof(run))] string what = null)
    {
        var e = Throws<RpcException>(run, what);
        if (e.StatusCode != code) throw new Exception($"got {e.StatusCode}, want {code} from {what}: {e.Status.Detail}");
    }

    public static Task<GoogleApiException> FailsAsync(int status, Func<Task> run, [CallerArgumentExpression(nameof(run))] string what = null) =>
        Task.Run(() => Fails(status, () => run().GetAwaiter().GetResult(), what));
}
