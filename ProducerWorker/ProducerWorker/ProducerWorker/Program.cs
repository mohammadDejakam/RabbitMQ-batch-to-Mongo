using System;
using System.Collections.Concurrent;
using System.Collections.Generic;
using System.IO.Compression;
using System.Text;
using System.Text.Json;
using System.Threading;
using System.Threading.Tasks;
using RabbitMQ.Client;
using RabbitMQ.Client.Events;
using RabbitMQ.Client.Exceptions;

internal static class Program
{
    private static readonly object _gate = new();
    private static readonly object _pubLock = new(); // serialize publish on a single channel
    private static ConnectionFactory _factory = default!;
    private static IConnection? _conn;
    private static IModel? _ch;
    private static string _queue = "myqueue";

    // نگه‌داری TCS براساس deliveryTag برای async confirms
    private static readonly ConcurrentDictionary<ulong, TaskCompletionSource<bool>> _confirms = new();

    private static volatile bool _channelInvalid = false;
    private static long _channelEpoch = 0;

    public static async Task Main(string[] args)
    {
        var uri = "amqp://guest:guest@localhost:5672/"; // اگر داخل کانتینر هستی نام سرویس را جایگزین کن
        SetupFactory(uri);

        EnsureConnectedAndDeclareQueue(_queue); // ConfirmSelect + handlers هم ست می‌شود

        var props = _ch!.CreateBasicProperties();
        props.Persistent = true;
        props.ContentType = "application/json";
        props.DeliveryMode = 2;

        int total = 1000_000;
        int maxParallelPublishes = 8192;             // اندازه‌ی پنجره‌ی in-flight
        int maxRetries = 8;                          // تلاش برای re-publish وقتی کانال افتاده
        var confirmTimeout = TimeSpan.FromSeconds(10);

        using var sem = new SemaphoreSlim(maxParallelPublishes);
        var tasks = new List<Task>(Math.Min(total, maxParallelPublishes * 2));

        for (int i = 0; i < total; i++)
        {
            await sem.WaitAsync().ConfigureAwait(false);

            var msgObj = new
            {
                MessageId = Guid.NewGuid().ToString("N"),
                body = Compress(new { Payload = $"hello-{i}", CreatedAtUtc = DateTime.UtcNow })
            };
            var body = Encoding.UTF8.GetBytes(JsonSerializer.Serialize(msgObj));

            // ارسال موازی با تضمین confirm (ولی publish روی کانال سریال است)
            tasks.Add(Task.Run(async () =>
            {
                try
                {
                    await PublishWithConfirmAsync(
                        body,
                        props,
                        exchange: "",
                        routingKey: _queue,
                        confirmTimeout: confirmTimeout,
                        maxRetries: maxRetries,
                        uri: uri
                    ).ConfigureAwait(false);
                }
                finally
                {
                    sem.Release();
                }
            }));
        }

        await Task.WhenAll(tasks).ConfigureAwait(false);

        Console.WriteLine($"Published (attempted): {total}. All confirmed ✔");
        Dispose();
    }

    // -------- Producer With Async Confirms (robust) --------

    private static async Task PublishWithConfirmAsync(
        ReadOnlyMemory<byte> payload,
        IBasicProperties props,
        string exchange,
        string routingKey,
        TimeSpan confirmTimeout,
        int maxRetries,
        string uri)
    {
        int attempt = 0;

        while (true)
        {
            attempt++;
            try
            {
                EnsureConnectedAndDeclareQueue(_queue);

                TaskCompletionSource<bool> tcs;
                ulong seqNo;
                long epochAtPublish;

                // ثبت TCS قبل از Publish و هر دو زیر لاک یکسان (No duplicate seqno)
                lock (_pubLock)
                {
                    if (_channelInvalid || _ch is not { IsOpen: true })
                        throw new InvalidOperationException("Channel not open while publishing.");

                    epochAtPublish = Interlocked.Read(ref _channelEpoch);
                    seqNo = _ch!.NextPublishSeqNo;

                    tcs = new TaskCompletionSource<bool>(TaskCreationOptions.RunContinuationsAsynchronously);
                    if (!_confirms.TryAdd(seqNo, tcs))
                        throw new InvalidOperationException("Failed to register confirm TCS.");

                    _ch.BasicPublish(exchange, routingKey, mandatory: false, basicProperties: props, body: payload);
                }

                // منتظر Ack/Nack می‌مانیم. اگر Timeout شد ولی epoch تغییر نکرده، re-publish نکن—فقط صبر کن.
                while (true)
                {
                    var completed = await Task.WhenAny(tcs.Task, Task.Delay(confirmTimeout)).ConfigureAwait(false);

                    if (completed == tcs.Task)
                    {
                        // Ack/Nack رسید
                        if (tcs.Task.Result) return;                  // ACK
                        throw new Exception("Publish NACKed by broker.");
                    }

                    // Timeout: اگر کانال همان است، ادامهٔ انتظار (بدون re-publish برای جلوگیری از Duplicate)
                    if (epochAtPublish == Interlocked.Read(ref _channelEpoch))
                        continue;

                    // کانال عوض شد؛ pending قبلی Fail شده‌اند → برو برای تلاش دوباره (re-publish)
                    ThrowIfExceeds(attempt, maxRetries, "channel changed");
                    break; // خروج از حلقهٔ انتظار و برگشت به حلقهٔ بیرونی برای re-publish
                }
            }
            catch (AlreadyClosedException ace)
            {
                Backoff(attempt);
                ThrowIfExceeds(attempt, maxRetries, $"closed: {ace.Message}");
            }
            catch (OperationInterruptedException oie)
            {
                Backoff(attempt);
                ThrowIfExceeds(attempt, maxRetries, $"interrupted: {oie.Message}");
            }
            catch (InvalidOperationException ioe) when (ioe.Message.Contains("register confirm TCS"))
            {
                // معمولاً فقط وقتی رخ می‌دهد که publish بدون لاک سریال انجام شده باشد.
                Backoff(attempt);
                ThrowIfExceeds(attempt, maxRetries, ioe.Message);
            }
            catch (Exception ex)
            {
                Backoff(attempt);
                ThrowIfExceeds(attempt, maxRetries, ex.Message);
            }
        }
    }

    private static void WireConfirmHandlers(IModel ch)
    {
        ch.BasicAcks += (_, ea) =>
        {
            if (ea.Multiple)
            {
                foreach (var k in _confirms.Keys.ToArray())
                {
                    if (k <= ea.DeliveryTag && _confirms.TryRemove(k, out var tcs))
                        tcs.TrySetResult(true);
                }
            }
            else
            {
                if (_confirms.TryRemove(ea.DeliveryTag, out var tcs))
                    tcs.TrySetResult(true);
            }
        };

        ch.BasicNacks += (_, ea) =>
        {
            if (ea.Multiple)
            {
                foreach (var k in _confirms.Keys.ToArray())
                {
                    if (k <= ea.DeliveryTag && _confirms.TryRemove(k, out var tcs))
                        tcs.TrySetResult(false);
                }
            }
            else
            {
                if (_confirms.TryRemove(ea.DeliveryTag, out var tcs))
                    tcs.TrySetResult(false);
            }
        };

        ch.BasicReturn += (_, ea) =>
        {
            Console.Error.WriteLine($"[Return] reply={ea.ReplyCode} {ea.ReplyText}, routingKey={ea.RoutingKey}");
        };
    }

    private static void FailAllPending(Exception ex)
    {
        foreach (var kv in _confirms)
        {
            if (_confirms.TryRemove(kv.Key, out var tcs))
                tcs.TrySetException(ex);
        }
    }

    // -------- Setup / Plumbing --------

    private static void SetupFactory(string uri)
    {
        _factory = new ConnectionFactory
        {
            Uri = new Uri(uri),
            AutomaticRecoveryEnabled = false, // خودمان مدیریت می‌کنیم تا ابهام seqno نداشته باشیم
            TopologyRecoveryEnabled = false,
            NetworkRecoveryInterval = TimeSpan.FromSeconds(5),
            RequestedHeartbeat = TimeSpan.FromSeconds(30),
            RequestedConnectionTimeout = TimeSpan.FromSeconds(15),
            SocketReadTimeout = TimeSpan.FromSeconds(30),
            SocketWriteTimeout = TimeSpan.FromSeconds(30),
            DispatchConsumersAsync = true
        };
    }

    private static void EnsureConnectedAndDeclareQueue(string queue)
    {
        lock (_gate)
        {
            if (_conn is { IsOpen: true } && _ch is { IsOpen: true } && !_channelInvalid) return;

            try { _ch?.Dispose(); } catch { }
            try { _conn?.Dispose(); } catch { }

            _conn = _factory.CreateConnection();
            _conn.ConnectionShutdown += (_, ea) =>
            {
                Console.WriteLine($"[RMQ] ConnectionShutdown: {ea.ReplyCode} {ea.ReplyText}");
            };
            _conn.CallbackException += (_, ea) =>
                Console.WriteLine($"[RMQ] Connection CallbackException: {ea.Exception.Message}");

            _ch = _conn.CreateModel();
            _ch.ModelShutdown += (_, ea) =>
            {
                Console.WriteLine($"[RMQ] ModelShutdown: {ea.ReplyCode} {ea.ReplyText}");
                _channelInvalid = true;
                Interlocked.Increment(ref _channelEpoch);
                // Fail همه pending‌ها با جزئیات خاموشی
                FailAllPending(new OperationInterruptedException(ea));
            };

            // صف durable + lazy (برای فشار کمتر روی RAM)
            var args = new Dictionary<string, object>
            {
                ["x-queue-mode"] = "lazy"
                // ["x-max-length"] = 10_000_000,
                // ["x-overflow"] = "reject-publish"
            };
            _ch.QueueDeclare(queue: queue, durable: true, exclusive: false, autoDelete: false, arguments: args);

            // Publisher confirms برای این کانال
            _ch.ConfirmSelect();
            WireConfirmHandlers(_ch);

            // کانال تازه معتبر است
            _channelInvalid = false;
        }
    }

    private static void Dispose()
    {
        lock (_gate)
        {
            try { _ch?.Close(); } catch { }
            try { _ch?.Dispose(); } catch { }
            try { _conn?.Close(); } catch { }
            try { _conn?.Dispose(); } catch { }
        }
    }

    private static void Backoff(int attempt)
    {
        var delay = TimeSpan.FromMilliseconds(Math.Min(2000, 150 * attempt * attempt));
        Thread.Sleep(delay);
    }

    private static void ThrowIfExceeds(int attempt, int max, string reason)
    {
        if (attempt >= max)
            throw new Exception($"Publish failed after {attempt} attempts: {reason}");
    }

    // -------- Compression helper --------

    public enum CompressionAlgorithm { Gzip, Brotli }

    private static byte[] Compress(object body,
        CompressionAlgorithm algo = CompressionAlgorithm.Gzip,
        CompressionLevel level = CompressionLevel.SmallestSize)
    {
        var data = Encoding.UTF8.GetBytes(JsonSerializer.Serialize(body));
        using var input = new MemoryStream(data);
        using var output = new MemoryStream();

        switch (algo)
        {
            case CompressionAlgorithm.Gzip:
                using (var gz = new GZipStream(output, level, leaveOpen: true))
                    input.CopyTo(gz);
                break;
            case CompressionAlgorithm.Brotli:
                using (var br = new BrotliStream(output, level, leaveOpen: true))
                    input.CopyTo(br);
                break;
        }
        return output.ToArray();
    }
}
