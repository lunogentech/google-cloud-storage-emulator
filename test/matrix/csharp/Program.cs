// Google.Cloud.Storage.V1 (C#) against the emulator.
using System.Reflection;

ThreadPool.SetMinThreads(64, 64);
var sdk = typeof(StorageClient).Assembly;
var version = sdk.GetCustomAttribute<AssemblyInformationalVersionAttribute>().InformationalVersion.Split('+')[0];
Emit("sdk", new { name = "Google.Cloud.Storage.V1", version });
Surface(sdk);
Buckets.Register();
Configuration.Register();
Uploads.Register();
Downloads.Register();
Objects.Register();
Copying.Register();
Protection.Register();
Access.Register();
Signing.Register();
Resources.Register();
Clients.Register();
await RunAll();
