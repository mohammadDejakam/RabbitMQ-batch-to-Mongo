using System.IO.Compression;
using System.Text;
using System.Text.Json;
using System.Linq;
using System.Threading;
using System.Collections.Generic;
using Microsoft.Extensions.Configuration;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using MongoDB.Bson;
using MongoDB.Driver;
using RabbitMQ.Client;
using RabbitMQ.Client.Events;

internal static class Program
{
    internal static string QueueName = "my-queue";

    public static async Task Main(string[] args)
    {
        var builder = Host.CreateApplicationBuilder(args);
        var cfg = builder.Configuration;

        var batchSize   = cfg.GetValue<int>("Batching:Size", 1000);
        var maxWaitMs   = cfg.GetValue<int>("Batching:MaxWaitMs", 50);
        var prefetch    = cfg.GetValue<ushort>("Rabbit:Prefetch", (ushort)(batchSize * 2));

        var rabbitUri   = cfg.GetValue<string>("Rabbit:Uri")!;
        QueueName       = cfg.GetValue<string>("Rabbit:Queue", QueueName)!;

        var mongoConn   = cfg.GetValue<string>("Mongo:ConnectionString")!;
        var mongoDb     = cfg.GetValue<string>("Mongo:Database")!;
        var mongoColl   = cfg.GetValue<string>("Mongo:Collection")!;
        var writeConcern= cfg.GetValue<string>("Mongo:WriteConcern", "w1");

        // Mongo
        builder.Services.AddSingleton(sp =>
        {
            var client = new MongoClient(mongoConn);
            var db = client.GetDatabase(mongoDb);

            var wc = writeConcern.Equals("majority", StringComparison.OrdinalIgnoreCase)
                     ? WriteConcern.WMajority
                     : WriteConcern.W1;

            var coll = db.GetCollection<BsonDocument>(mongoColl, new MongoCollectionSettings { WriteConcern = wc });

            var idxKeys  = Builders<BsonDocument>.IndexKeys.Ascending("messageId");
            var idxModel = new CreateIndexModel<BsonDocument>(idxKeys, new CreateIndexOptions { Unique = true, Name = "ux_messageId" });
            try { coll.Indexes.CreateOne(idxModel); } catch { /* ignore if exists */ }

            return coll;
        });

        // Rabbit
        builder.Services.AddSingleton(sp =>
        {
            var factory = new ConnectionFactory
            {
                Uri = new Uri(rabbitUri),
                AutomaticRecoveryEnabled = true,
                TopologyRecoveryEnabled = true,
                RequestedHeartbeat = TimeSpan.FromSeconds(30),
                NetworkRecoveryInterval = TimeSpan.FromSeconds(5),
                DispatchConsumersAsync = true
            };

            var conn = factory.CreateConnection();
            var ch = conn.CreateModel();

            var args = new Dictionary<string, object> { ["x-queue-mode"] = "lazy" };
            ch.QueueDeclare(queue: QueueName, durable: true, exclusive: false, autoDelete: false, arguments: args);

            ch.BasicQos(0, prefetch, false);

            conn.ConnectionShutdown += (_, ea) => Console.WriteLine($"[RMQ] ConnectionShutdown: {ea.ReplyCode} {ea.ReplyText}");
            ch.ModelShutdown +=     (_, ea) => Console.WriteLine($"[RMQ] ModelShutdown: {ea.ReplyCode} {ea.ReplyText}");

            return ch;
        });

        builder.Services.AddHostedService<BatchWorker>();

        await builder.Build().RunAsync();
    }
}

public record WireMessage(string MessageId, string body);

public class OriginalPayload
{
    public string   Payload       { get; set; } = default!;
    public DateTime CreatedAtUtc  { get; set; }
}

public class BatchWorker : BackgroundService
{
    private readonly IModel _channel;
    private readonly IMongoCollection<BsonDocument> _collection;
    private readonly int _batchSize;
    private readonly int _maxWaitMs;

    private readonly object _stateLock = new();        // یک لاک برای buf + inflight
    private readonly object _chLock = new();           // لاک اختصاصی برای Ack/Nack
    private volatile bool _channelInvalid = false;
    private long _channelEpoch = 0;

    private readonly List<(ulong tag, long epoch, WireMessage? wire, bool parseFailed)> _buf;
    private readonly SortedSet<ulong> _inflight = new(); // فقط با _stateLock دست بزن!

    private readonly System.Timers.Timer _timer;
    private readonly JsonSerializerOptions _jsonOpts = new() { PropertyNameCaseInsensitive = true };

    public BatchWorker(IModel channel, IMongoCollection<BsonDocument> collection, IConfiguration cfg)
    {
        _channel     = channel;
        _collection  = collection;
        _batchSize   = cfg.GetValue<int>("Batching:Size", 1000);
        _maxWaitMs   = cfg.GetValue<int>("Batching:MaxWaitMs", 50);
        _buf         = new List<(ulong, long, WireMessage?, bool)>(_batchSize);

        _timer = new System.Timers.Timer(_maxWaitMs) { AutoReset = false, Enabled = false };
        _timer.Elapsed += (_, __) => Flush(forceByTime: true);

        _channel.ModelShutdown += (_, ea) =>
        {
            Console.WriteLine($"[RMQ] ModelShutdown: {ea.ReplyCode} {ea.ReplyText}");
            _channelInvalid = true;
            Interlocked.Increment(ref _channelEpoch);
            SafeDropState();
        };
    }

    protected override Task ExecuteAsync(CancellationToken stoppingToken)
    {
        var consumer = new AsyncEventingBasicConsumer(_channel);

        consumer.Received += async (sender, ea) =>
        {
            WireMessage? wire = null;
            bool parseFailed = false;
            try
            {
                var json = Encoding.UTF8.GetString(ea.Body.ToArray());
                wire = JsonSerializer.Deserialize<WireMessage>(json, _jsonOpts);
                if (wire is null || string.IsNullOrWhiteSpace(wire.MessageId) || string.IsNullOrWhiteSpace(wire.body))
                    throw new Exception("invalid message");
            }
            catch
            {
                parseFailed = true; // در Flush رسیدگی می‌شود
            }

            var epochNow = Interlocked.Read(ref _channelEpoch);
            lock (_stateLock)
            {
                _buf.Add((ea.DeliveryTag, epochNow, wire, parseFailed));
                _inflight.Add(ea.DeliveryTag);

                if (_buf.Count == 1) _timer.Start();
                if (_buf.Count >= _batchSize)
                    Flush(forceBySize: true);
            }

            await Task.CompletedTask;
        };

        consumer.ConsumerCancelled += async (_, ea) =>
        {
            Console.WriteLine("[Consumer] Cancelled");
            _channelInvalid = true;
            SafeDropState();
            await Task.CompletedTask;
        };

        consumer.Shutdown += async (_, ea) =>
        {
            Console.WriteLine($"[Consumer] Shutdown: {ea.ReplyCode} {ea.ReplyText}");
            _channelInvalid = true;
            SafeDropState();
            await Task.CompletedTask;
        };

        consumer.Registered += async (_, ea) =>
        {
            Console.WriteLine("[Consumer] Registered");
            _channelInvalid = false;
            await Task.CompletedTask;
        };

        consumer.Unregistered += async (_, ea) =>
        {
            Console.WriteLine("[Consumer] Unregistered");
            _channelInvalid = true;
            await Task.CompletedTask;
        };

        _channel.BasicConsume(queue: Program.QueueName, autoAck: false, consumer: consumer);
        _channelInvalid = false;

        return Task.CompletedTask;
    }

    private void SafeDropState()
    {
        lock (_stateLock)
        {
            _buf.Clear();
            _inflight.Clear();
            _timer.Stop();
        }
    }

    private void Flush(bool forceBySize = false, bool forceByTime = false)
    {
        if (!forceBySize && !forceByTime) return;

        List<(ulong tag, long epoch, WireMessage? wire, bool parseFailed)> batch;
        lock (_stateLock)
        {
            if (_buf.Count == 0) return;
            if (forceByTime && _buf.Count < _batchSize && _timer.Enabled) return;

            batch = new List<(ulong, long, WireMessage?, bool)>(_buf);
            _buf.Clear();
            _timer.Stop();
        }

        var ch = _channel;
        if (_channelInvalid || ch is not { IsOpen: true }) return;

        var nowEpoch = Interlocked.Read(ref _channelEpoch);
        var batchForThisEpoch = batch.Where(x => x.epoch == nowEpoch).ToList();
        if (batchForThisEpoch.Count == 0) return;

        // پردازش و آماده‌سازی نوشتن
        var writes = new List<WriteModel<BsonDocument>>(batchForThisEpoch.Count);
        var successTags = new List<ulong>(batchForThisEpoch.Count);
        var earlyFailTags = new List<ulong>();

        foreach (var (tag, _, wire, parseFailed) in batchForThisEpoch)
        {
            if (parseFailed || wire is null)
            {
                earlyFailTags.Add(tag);
                continue;
            }

            try
            {
                var compressed = Convert.FromBase64String(wire.body);
                var bytes = Decompress(compressed, CompressionAlgorithm.Gzip);
                var original = JsonSerializer.Deserialize<OriginalPayload>(Encoding.UTF8.GetString(bytes))!;
                if (original == null) throw new Exception("null original");

                var filter = Builders<BsonDocument>.Filter.Eq("messageId", wire.MessageId);
                var update = Builders<BsonDocument>.Update
                    .SetOnInsert("messageId", wire.MessageId)
                    .Set("payload", original.Payload)
                    .Set("createdAtUtc", original.CreatedAtUtc);

                writes.Add(new UpdateOneModel<BsonDocument>(filter, update) { IsUpsert = true });
                successTags.Add(tag);
            }
            catch
            {
                earlyFailTags.Add(tag);
            }
        }

        var finalSuccess = new HashSet<ulong>(successTags);
        var finalFail    = new HashSet<ulong>(earlyFailTags);

        try
        {
            if (writes.Count > 0)
            {
                _collection.BulkWrite(
                    writes,
                    new BulkWriteOptions { IsOrdered = false, BypassDocumentValidation = true }
                );
            }
        }
        catch (MongoBulkWriteException ex)
        {
            var failedIdx = ex.WriteErrors.Select(e => e.Index).ToHashSet();
            finalSuccess.Clear();
            for (int i = 0; i < successTags.Count; i++)
            {
                var tag = successTags[i];
                if (failedIdx.Contains(i)) finalFail.Add(tag);
                else                       finalSuccess.Add(tag);
            }
        }
        catch (RabbitMQ.Client.Exceptions.AlreadyClosedException) { return; }
        catch (ObjectDisposedException) { return; }
        catch
        {
            // خطای نامشخص → همه requeue
            List<ulong> toNack;
            lock (_stateLock)
            {
                toNack = batchForThisEpoch.Select(x => x.tag).Where(t => _inflight.Contains(t)).ToList();
            }
            lock (_chLock)
            {
                var ch2 = _channel;
                if (_channelInvalid || ch2 is not { IsOpen: true }) return;
                foreach (var tag in toNack)
                    ch2.BasicNack(tag, false, requeue: true);
            }
            // به‌روزرسانی inflight
            lock (_stateLock)
            {
                foreach (var tag in toNack) _inflight.Remove(tag);
            }
            return;
        }

        // --- Ack/Nack امن با snapshot از inflight ---
        List<ulong> inflightSnapshot;
        lock (_stateLock)
        {
            inflightSnapshot = _inflight.ToList(); // snapshot برای جلوگیری از تغییر حین enumerate
        }

        // پیدا کردن بلندترین prefix پیوستهٔ موفق
        ulong? lastOk = null;
        foreach (var t in inflightSnapshot)
        {
            if (finalFail.Contains(t)) break;
            if (finalSuccess.Contains(t)) lastOk = t;
            else break;
        }

        // لیست‌های Ack/Nack تکی
        var ackSingles = finalSuccess.Where(tag => !lastOk.HasValue || tag > lastOk.Value).ToList();
        ackSingles.Sort();

        var nackSingles = finalFail.ToList();
        nackSingles.Sort();
        // اعمال Ack/Nack روی کانال
        lock (_chLock)
        {
            var ch2 = _channel;
            if (_channelInvalid || ch2 is not { IsOpen: true }) return;

            if (lastOk.HasValue)
            {
                ch2.BasicAck(lastOk.Value, multiple: true);
            }

            foreach (var t in ackSingles)
                ch2.BasicAck(t, multiple: false);

            foreach (var t in nackSingles)
                ch2.BasicNack(t, multiple: false, requeue: false); // اگر می‌خواهی دوباره امتحان شوند: true
        }

        // به‌روزرسانی inflight (با لاک مشترک)
        lock (_stateLock)
        {
            if (lastOk.HasValue)
                _inflight.RemoveWhere(x => x <= lastOk.Value);

            foreach (var t in ackSingles)  _inflight.Remove(t);
            foreach (var t in nackSingles) _inflight.Remove(t);
        }
    }

    // === utils ===

    public enum CompressionAlgorithm { Gzip, Brotli }

    public static byte[] Decompress(byte[] compressed, CompressionAlgorithm algo = CompressionAlgorithm.Gzip)
    {
        using var input = new MemoryStream(compressed);
        using var output = new MemoryStream();

        switch (algo)
        {
            case CompressionAlgorithm.Gzip:
                using (var gz = new GZipStream(input, CompressionMode.Decompress, leaveOpen: true))
                    gz.CopyTo(output);
                break;
            case CompressionAlgorithm.Brotli:
                using (var br = new BrotliStream(input, CompressionMode.Decompress, leaveOpen: true))
                    br.CopyTo(output);
                break;
        }
        return output.ToArray();
    }
}
