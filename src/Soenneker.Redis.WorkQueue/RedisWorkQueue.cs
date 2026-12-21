using System.Text.Json.Serialization;
using System.Diagnostics.CodeAnalysis;
using System.Text.Json.Serialization.Metadata;
using Soenneker.Extensions.ValueTask;
using Soenneker.Extensions.Task;
using System;
using System.Collections.Generic;
using System.Text.Json;
using System.Threading;
using System.Threading.Tasks;
using Microsoft.Extensions.Logging;
using Soenneker.Redis.Semaphores;
using Soenneker.Redis.Semaphores.Abstract;
using Soenneker.Redis.Util.Abstract;
using Soenneker.Redis.WorkQueue.Abstract;
using Soenneker.Hashing.Sha256;
using Soenneker.Utils.Json;
using StackExchange.Redis;

namespace Soenneker.Redis.WorkQueue;

public sealed class RedisWorkQueue<T> : IRedisWorkQueue<T> where T : class
{
    [UnconditionalSuppressMessage("Trimming", "IL2026", Justification = "The reflection entry points are annotated; context overloads use generated metadata.")]
    [UnconditionalSuppressMessage("AOT", "IL3050", Justification = "The reflection entry points are annotated; context overloads use generated metadata.")]
    private static byte[] SerializePayload<TPayload>(TPayload payload, JsonSerializerContext? jsonContext) =>
        jsonContext is null ? JsonUtil.SerializeToUtf8Bytes(payload!) : JsonUtil.SerializeToUtf8Bytes(payload, GetJsonTypeInfo<TPayload>(jsonContext));

    [UnconditionalSuppressMessage("Trimming", "IL2026", Justification = "The reflection entry points are annotated; context overloads use generated metadata.")]
    [UnconditionalSuppressMessage("AOT", "IL3050", Justification = "The reflection entry points are annotated; context overloads use generated metadata.")]
    private static TPayload? DeserializePayload<TPayload>(string payload, JsonSerializerContext? jsonContext) =>
        jsonContext is null ? JsonUtil.Deserialize<TPayload>(payload) : JsonUtil.Deserialize(payload, GetJsonTypeInfo<TPayload>(jsonContext));

    private static JsonTypeInfo<TPayload> GetJsonTypeInfo<TPayload>(JsonSerializerContext jsonContext) =>
        (JsonTypeInfo<TPayload>)(jsonContext.GetTypeInfo(typeof(TPayload)) ??
            throw new NotSupportedException($"No generated JSON metadata for {typeof(TPayload)}."));

    private static readonly Sha256HashingUtil _sha256 = new();

    private readonly IRedisUtil _redis;
    private readonly IRedisSemaphore _semaphore;
    private readonly ILogger<RedisWorkQueue<T>> _logger;
    private readonly RedisWorkQueueOptions _options;
    private readonly string _prefix;
    private readonly string _initialQueueName;
    private readonly string _queueTag;
    private readonly string _maintenanceSemaphoreName;
    private readonly string _itemsKey;
    private readonly string _partitionsKey;
    private readonly string _readyPartitionsKey;
    private readonly string _readyPartitionSetKey;
    private readonly string _knownPartitionsKey;
    private readonly string _scheduledKey;
    private readonly string _leasesKey;
    private readonly string _ownersKey;
    private readonly string _attemptsKey;
    private readonly string _completedKey;
    private readonly string _deadLettersKey;
    private readonly TimeSpan _renewalInterval;
    private readonly RedisSemaphoreOptions _semaphoreOptions;

    public RedisWorkQueue(IRedisUtil redis, IRedisSemaphore semaphore, ILogger<RedisWorkQueue<T>> logger, RedisWorkQueueOptions options)
    {
        _redis = redis;
        _semaphore = semaphore;
        _logger = logger;
        _options = Validate(options);
        _renewalInterval = options.ClaimRenewalInterval ?? TimeSpan.FromTicks(options.ClaimLeaseDuration.Ticks / 3);

        _initialQueueName = options.QueueName;
        _queueTag = _sha256.Hash(_initialQueueName)[..24];
        _maintenanceSemaphoreName = string.Concat("workqueue:", _queueTag, ":maintenance");
        _prefix = $"workqueue:{{{_queueTag}}}";
        _itemsKey = $"{_prefix}:items";
        _partitionsKey = $"{_prefix}:partitions";
        _readyPartitionsKey = $"{_prefix}:ready-partitions";
        _readyPartitionSetKey = $"{_prefix}:ready-partition-set";
        _knownPartitionsKey = $"{_prefix}:known-partitions";
        _scheduledKey = $"{_prefix}:scheduled";
        _leasesKey = $"{_prefix}:leases";
        _ownersKey = $"{_prefix}:owners";
        _attemptsKey = $"{_prefix}:attempts";
        _completedKey = $"{_prefix}:completed";
        _deadLettersKey = $"{_prefix}:dead-letters";

        _semaphoreOptions = new RedisSemaphoreOptions
        {
            LeaseDuration = options.ClaimLeaseDuration,
            AutoRenew = true,
            RenewalInterval = _renewalInterval
        };
    }

    [RequiresUnreferencedCode("Reflection-based JSON serialization requires preserved payload types. Use the overload accepting JsonSerializerContext instead.")]
    [RequiresDynamicCode("Reflection-based JSON serialization may require runtime code generation. Use the overload accepting JsonSerializerContext instead.")]
    public ValueTask<bool> Enqueue(RedisWorkQueueItem<T> item, CancellationToken cancellationToken = default)
    {
        return EnqueueCore(null, item, cancellationToken);
    }

    public ValueTask<bool> Enqueue(RedisWorkQueueItem<T> item, JsonSerializerContext jsonContext, CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(jsonContext);
        return EnqueueCore(jsonContext, item, cancellationToken);
    }

    private async ValueTask<bool> EnqueueCore(JsonSerializerContext? jsonContext, RedisWorkQueueItem<T> item, CancellationToken cancellationToken = default)
    {
        ValidateItem(item);
        cancellationToken.ThrowIfCancellationRequested();

        DateTimeOffset now = DateTimeOffset.UtcNow;
        bool scheduled = item.AvailableAt is { } availableAt && availableAt > now;
        byte[] serialized = SerializePayload(item, jsonContext);
        string partitionQueueKey = GetPartitionQueueKey(item.PartitionKey);

        bool added = await _redis.ExecuteTransaction(transaction =>
        {
            transaction.AddCondition(Condition.HashNotExists(_itemsKey, item.Id));
            transaction.AddCondition(Condition.HashNotExists(_deadLettersKey, item.Id));
            transaction.AddCondition(Condition.SortedSetNotContains(_completedKey, item.Id));
            _ = transaction.HashSetAsync(_itemsKey, item.Id, serialized);
            _ = transaction.HashSetAsync(_partitionsKey, item.Id, item.PartitionKey);
            _ = transaction.SetAddAsync(_knownPartitionsKey, item.PartitionKey);

            if (scheduled)
                _ = transaction.SortedSetAddAsync(_scheduledKey, item.Id, ToScore(item.AvailableAt!.Value));
            else
                _ = transaction.ListRightPushAsync(partitionQueueKey, item.Id);
        }, cancellationToken).NoSync();

        if (added && !scheduled)
            await EnsurePartitionReady(item.PartitionKey, cancellationToken).NoSync();

        return added;
    }

    [RequiresUnreferencedCode("Reflection-based JSON serialization requires preserved payload types. Use the overload accepting JsonSerializerContext instead.")]
    [RequiresDynamicCode("Reflection-based JSON serialization may require runtime code generation. Use the overload accepting JsonSerializerContext instead.")]
    public ValueTask<RedisWorkQueueClaim<T>?> TryClaim(string ownerId, CancellationToken cancellationToken = default)
    {
        return TryClaimCore(null, ownerId, cancellationToken);
    }

    public ValueTask<RedisWorkQueueClaim<T>?> TryClaim(string ownerId, JsonSerializerContext jsonContext, CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(jsonContext);
        return TryClaimCore(jsonContext, ownerId, cancellationToken);
    }

    private async ValueTask<RedisWorkQueueClaim<T>?> TryClaimCore(JsonSerializerContext? jsonContext, string ownerId, CancellationToken cancellationToken = default)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(ownerId);

        long readyCount = await _redis.GetListLength(_readyPartitionsKey, cancellationToken).NoSync() ?? 0;
        int scans = (int) Math.Min(readyCount, _options.PartitionScanLimit);

        for (var index = 0; index < scans; index++)
        {
            string? partitionKey = await PopReadyPartition(cancellationToken).NoSync();

            if (partitionKey is null)
                return null;

            string partitionHash = _sha256.Hash(partitionKey);
            RedisSemaphoreHandle? permit = await _semaphore.TryAcquire(GetSemaphoreName(partitionHash),
                _options.MaxConcurrentItemsPerPartition, _semaphoreOptions, cancellationToken).NoSync();

            if (permit is null)
            {
                await EnsurePartitionReady(partitionKey, cancellationToken).NoSync();
                continue;
            }

            RedisWorkQueueClaim<T>? claim = await TryClaimFromPartition(partitionKey, BuildPartitionQueueKey(partitionHash), ownerId, permit, jsonContext, cancellationToken).NoSync();

            if (claim is not null)
                return claim;

            await permit.DisposeAsync().NoSync();
        }

        return null;
    }

    public async ValueTask<bool> Complete(RedisWorkQueueClaim<T> claim, CancellationToken cancellationToken = default)
    {
        ValidateClaim(claim);

        if (!claim.TrySettle())
            return false;

        bool completed = await _redis.ExecuteTransaction(transaction =>
        {
            transaction.AddCondition(Condition.HashEqual(_ownersKey, claim.Item.Id, claim.ClaimToken));
            _ = transaction.HashDeleteAsync(_ownersKey, claim.Item.Id);
            _ = transaction.SortedSetRemoveAsync(_leasesKey, claim.Item.Id);
            _ = transaction.HashDeleteAsync(_itemsKey, claim.Item.Id);
            _ = transaction.HashDeleteAsync(_partitionsKey, claim.Item.Id);
            _ = transaction.HashDeleteAsync(_attemptsKey, claim.Item.Id);
            _ = transaction.SortedSetAddAsync(_completedKey, claim.Item.Id, ToScore(DateTimeOffset.UtcNow));
        }, cancellationToken).NoSync();

        if (!completed)
        {
            claim.RestoreUnsettled();
            return false;
        }

        await claim.DisposeAsync().NoSync();
        return true;
    }

    [RequiresUnreferencedCode("Reflection-based JSON serialization requires preserved payload types. Use the overload accepting JsonSerializerContext instead.")]
    [RequiresDynamicCode("Reflection-based JSON serialization may require runtime code generation. Use the overload accepting JsonSerializerContext instead.")]
    public ValueTask<bool> Retry(RedisWorkQueueClaim<T> claim, TimeSpan? delay = null, CancellationToken cancellationToken = default)
    {
        return RetryCore(null, claim, delay, cancellationToken);
    }

    public ValueTask<bool> Retry(RedisWorkQueueClaim<T> claim, JsonSerializerContext jsonContext, TimeSpan? delay = null, CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(jsonContext);
        return RetryCore(jsonContext, claim, delay, cancellationToken);
    }

    private ValueTask<bool> RetryCore(JsonSerializerContext? jsonContext, RedisWorkQueueClaim<T> claim, TimeSpan? delay = null, CancellationToken cancellationToken = default) =>
        RetryInternal(claim, null, delay, jsonContext, cancellationToken);

    [RequiresUnreferencedCode("Reflection-based JSON serialization requires preserved payload types. Use the overload accepting JsonSerializerContext instead.")]
    [RequiresDynamicCode("Reflection-based JSON serialization may require runtime code generation. Use the overload accepting JsonSerializerContext instead.")]
    public ValueTask<bool> Retry(RedisWorkQueueClaim<T> claim, RedisWorkQueueFailure failure, TimeSpan? delay = null,
        CancellationToken cancellationToken = default)
    {
        return RetryCore(null, claim, failure, delay, cancellationToken);
    }

    public ValueTask<bool> Retry(RedisWorkQueueClaim<T> claim, RedisWorkQueueFailure failure, JsonSerializerContext jsonContext, TimeSpan? delay = null, CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(jsonContext);
        return RetryCore(jsonContext, claim, failure, delay, cancellationToken);
    }

    private ValueTask<bool> RetryCore(JsonSerializerContext? jsonContext, RedisWorkQueueClaim<T> claim, RedisWorkQueueFailure failure, TimeSpan? delay = null,
        CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(failure);
        return RetryInternal(claim, failure, delay, jsonContext, cancellationToken);
    }

    public ValueTask<bool> Abandon(RedisWorkQueueClaim<T> claim, CancellationToken cancellationToken = default) =>
        RetryInternal(claim, null, TimeSpan.Zero, null, cancellationToken, enforceMaximumAttempts: false);

    private async ValueTask<bool> RetryInternal(RedisWorkQueueClaim<T> claim, RedisWorkQueueFailure? failure, TimeSpan? delay,
        JsonSerializerContext? jsonContext, CancellationToken cancellationToken, bool enforceMaximumAttempts = true)
    {
        ValidateClaim(claim);

        if (enforceMaximumAttempts && _options.MaximumAttempts is { } maximumAttempts && claim.Attempt >= maximumAttempts)
        {
            RedisWorkQueueFailure terminalFailure = failure ?? new RedisWorkQueueFailure
            {
                Reason = "MaximumAttemptsExceeded",
                Details = $"The item reached the configured maximum of {maximumAttempts} attempts."
            };
            return await DeadLetterCore(jsonContext, claim, terminalFailure, cancellationToken).NoSync();
        }

        TimeSpan retryDelay = delay ?? _options.DefaultRetryDelay;

        if (retryDelay < TimeSpan.Zero)
            throw new ArgumentOutOfRangeException(nameof(delay), "Retry delay cannot be negative.");

        if (!claim.TrySettle())
            return false;

        bool retryImmediately = retryDelay == TimeSpan.Zero;
        DateTimeOffset availableAt = DateTimeOffset.UtcNow + retryDelay;
        string partitionQueueKey = GetPartitionQueueKey(claim.Item.PartitionKey);

        bool retried = await _redis.ExecuteTransaction(transaction =>
        {
            transaction.AddCondition(Condition.HashEqual(_ownersKey, claim.Item.Id, claim.ClaimToken));
            _ = transaction.HashDeleteAsync(_ownersKey, claim.Item.Id);
            _ = transaction.SortedSetRemoveAsync(_leasesKey, claim.Item.Id);

            if (retryImmediately)
                _ = transaction.ListRightPushAsync(partitionQueueKey, claim.Item.Id);
            else
                _ = transaction.SortedSetAddAsync(_scheduledKey, claim.Item.Id, ToScore(availableAt));
        }, cancellationToken).NoSync();

        if (!retried)
        {
            claim.RestoreUnsettled();
            return false;
        }

        if (retryImmediately)
            await EnsurePartitionReady(claim.Item.PartitionKey, cancellationToken).NoSync();

        await claim.DisposeAsync().NoSync();
        return true;
    }

    [RequiresUnreferencedCode("Reflection-based JSON serialization requires preserved payload types. Use the overload accepting JsonSerializerContext instead.")]
    [RequiresDynamicCode("Reflection-based JSON serialization may require runtime code generation. Use the overload accepting JsonSerializerContext instead.")]
    public ValueTask<bool> DeadLetter(RedisWorkQueueClaim<T> claim, RedisWorkQueueFailure failure,
        CancellationToken cancellationToken = default)
    {
        return DeadLetterCore(null, claim, failure, cancellationToken);
    }

    public ValueTask<bool> DeadLetter(RedisWorkQueueClaim<T> claim, RedisWorkQueueFailure failure, JsonSerializerContext jsonContext, CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(jsonContext);
        return DeadLetterCore(jsonContext, claim, failure, cancellationToken);
    }

    private async ValueTask<bool> DeadLetterCore(JsonSerializerContext? jsonContext, RedisWorkQueueClaim<T> claim, RedisWorkQueueFailure failure,
        CancellationToken cancellationToken = default)
    {
        ValidateClaim(claim);
        ArgumentNullException.ThrowIfNull(failure);

        if (!claim.TrySettle())
            return false;

        var deadLetter = new RedisWorkQueueDeadLetter<T>
        {
            ItemId = claim.Item.Id,
            PartitionKey = claim.Item.PartitionKey,
            Item = claim.Item,
            Failure = failure,
            Attempt = claim.Attempt,
            DeadLetteredAt = DateTimeOffset.UtcNow
        };
        byte[] serialized = SerializePayload(deadLetter, jsonContext);

        bool moved = await _redis.ExecuteTransaction(transaction =>
        {
            transaction.AddCondition(Condition.HashEqual(_ownersKey, claim.Item.Id, claim.ClaimToken));
            _ = transaction.HashDeleteAsync(_ownersKey, claim.Item.Id);
            _ = transaction.SortedSetRemoveAsync(_leasesKey, claim.Item.Id);
            _ = transaction.SortedSetRemoveAsync(_scheduledKey, claim.Item.Id);
            _ = transaction.HashDeleteAsync(_itemsKey, claim.Item.Id);
            _ = transaction.HashDeleteAsync(_partitionsKey, claim.Item.Id);
            _ = transaction.HashDeleteAsync(_attemptsKey, claim.Item.Id);
            _ = transaction.HashSetAsync(_deadLettersKey, claim.Item.Id, serialized);
        }, cancellationToken).NoSync();

        if (!moved)
        {
            claim.RestoreUnsettled();
            return false;
        }

        await claim.DisposeAsync().NoSync();
        return true;
    }

    [RequiresUnreferencedCode("Reflection-based JSON serialization requires preserved payload types. Use the overload accepting JsonSerializerContext instead.")]
    [RequiresDynamicCode("Reflection-based JSON serialization may require runtime code generation. Use the overload accepting JsonSerializerContext instead.")]
    public ValueTask<RedisWorkQueueDeadLetter<T>?> GetDeadLetter(string itemId, CancellationToken cancellationToken = default)
    {
        return GetDeadLetterCore(null, itemId, cancellationToken);
    }

    public ValueTask<RedisWorkQueueDeadLetter<T>?> GetDeadLetter(string itemId, JsonSerializerContext jsonContext, CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(jsonContext);
        return GetDeadLetterCore(jsonContext, itemId, cancellationToken);
    }

    private async ValueTask<RedisWorkQueueDeadLetter<T>?> GetDeadLetterCore(JsonSerializerContext? jsonContext, string itemId, CancellationToken cancellationToken = default)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(itemId);
        string? serialized = await _redis.GetHash(_deadLettersKey, itemId, cancellationToken).NoSync();

        if (serialized is null)
            return null;

        try
        {
            return DeserializePayload<RedisWorkQueueDeadLetter<T>>(serialized, jsonContext);
        }
        catch (Exception exception) when (exception is JsonException or NotSupportedException)
        {
            _logger.LogError(exception, "Could not deserialize dead-letter record {ItemId} in queue {QueueName}", itemId, _options.QueueName);
            return null;
        }
    }

    [RequiresUnreferencedCode("Reflection-based JSON serialization requires preserved payload types. Use the overload accepting JsonSerializerContext instead.")]
    [RequiresDynamicCode("Reflection-based JSON serialization may require runtime code generation. Use the overload accepting JsonSerializerContext instead.")]
    public ValueTask<bool> RequeueDeadLetter(string itemId, CancellationToken cancellationToken = default)
    {
        return RequeueDeadLetterCore(null, itemId, cancellationToken);
    }

    public ValueTask<bool> RequeueDeadLetter(string itemId, JsonSerializerContext jsonContext, CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(jsonContext);
        return RequeueDeadLetterCore(jsonContext, itemId, cancellationToken);
    }

    private async ValueTask<bool> RequeueDeadLetterCore(JsonSerializerContext? jsonContext, string itemId, CancellationToken cancellationToken = default)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(itemId);
        RedisWorkQueueDeadLetter<T>? deadLetter = await GetDeadLetterCore(jsonContext, itemId, cancellationToken).NoSync();

        if (deadLetter?.Item is null)
            return false;

        RedisWorkQueueItem<T> item = deadLetter.Item;
        byte[] serializedItem = SerializePayload(item, jsonContext);

        bool moved = await _redis.ExecuteTransaction(transaction =>
        {
            transaction.AddCondition(Condition.HashExists(_deadLettersKey, itemId));
            transaction.AddCondition(Condition.HashNotExists(_itemsKey, itemId));
            transaction.AddCondition(Condition.SortedSetNotContains(_completedKey, itemId));
            _ = transaction.HashDeleteAsync(_deadLettersKey, itemId);
            _ = transaction.HashSetAsync(_itemsKey, itemId, serializedItem);
            _ = transaction.HashSetAsync(_partitionsKey, itemId, item.PartitionKey);
            _ = transaction.HashDeleteAsync(_attemptsKey, itemId);
            _ = transaction.SetAddAsync(_knownPartitionsKey, item.PartitionKey);
            _ = transaction.ListRightPushAsync(GetPartitionQueueKey(item.PartitionKey), itemId);
        }, cancellationToken).NoSync();

        if (moved)
            await EnsurePartitionReady(item.PartitionKey, cancellationToken).NoSync();

        return moved;
    }

    public async ValueTask<RedisWorkQueueMaintenanceResult> RunMaintenance(CancellationToken cancellationToken = default)
    {
        RedisSemaphoreHandle? maintenancePermit = await _semaphore.TryAcquire(GetMaintenanceSemaphoreName(), 1,
            _semaphoreOptions, cancellationToken).NoSync();

        if (maintenancePermit is null)
            return new RedisWorkQueueMaintenanceResult();

        await using (maintenancePermit.ConfigureAwait(false))
        {
            int promoted = await PromoteScheduled(cancellationToken).NoSync();
            int recovered = await RecoverExpired(cancellationToken).NoSync();
            int repaired = await RepairReadyPartitions(cancellationToken).NoSync();
            int removed = await RemoveExpiredCompletedMarkers(cancellationToken).NoSync();

            return new RedisWorkQueueMaintenanceResult
            {
                ScheduledItemsPromoted = promoted,
                ExpiredClaimsRecovered = recovered,
                PartitionsRepaired = repaired,
                CompletedMarkersRemoved = removed
            };
        }
    }

    private async ValueTask<RedisWorkQueueClaim<T>?> TryClaimFromPartition(string partitionKey, string partitionQueueKey, string ownerId,
        RedisSemaphoreHandle permit, JsonSerializerContext? jsonContext, CancellationToken cancellationToken)
    {
        string? itemId = await _redis.GetListValue(partitionQueueKey, 0, cancellationToken).NoSync();

        if (itemId is null)
            return null;

        string? serialized = await _redis.GetHash(_itemsKey, itemId, cancellationToken).NoSync();
        RedisWorkQueueItem<T>? item = null;
        Exception? deserializationException = null;

        if (serialized is not null)
        {
            try
            {
                item = DeserializePayload<RedisWorkQueueItem<T>>(serialized, jsonContext);
            }
            catch (Exception exception) when (exception is JsonException or NotSupportedException)
            {
                deserializationException = exception;
            }
        }

        if (item is null)
        {
            _logger.LogError(deserializationException, "Dead-lettering unreadable Redis work queue item {ItemId} in queue {QueueName}", itemId,
                _options.QueueName);
            await MovePoisonItemToDeadLetter(partitionKey, partitionQueueKey, itemId, serialized, deserializationException, jsonContext, cancellationToken)
                .NoSync();
            return null;
        }

        string claimToken = $"{ownerId}:{Guid.NewGuid():N}";
        DateTimeOffset leaseExpiresAt = DateTimeOffset.UtcNow + _options.ClaimLeaseDuration;
        Task<long>? attemptTask = null;

        bool claimed = await _redis.ExecuteTransaction(transaction =>
        {
            transaction.AddCondition(Condition.ListIndexEqual(partitionQueueKey, 0, itemId));
            transaction.AddCondition(Condition.HashExists(_itemsKey, itemId));
            _ = transaction.ListLeftPopAsync(partitionQueueKey);
            _ = transaction.HashSetAsync(_ownersKey, itemId, claimToken);
            _ = transaction.SortedSetAddAsync(_leasesKey, itemId, ToScore(leaseExpiresAt));
            attemptTask = transaction.HashIncrementAsync(_attemptsKey, itemId);
        }, cancellationToken).NoSync();

        if (!claimed)
            return null;

        int attempt = checked((int) await attemptTask!.NoSync());
        await EnsurePartitionReadyIfNeeded(partitionKey, partitionQueueKey, cancellationToken).NoSync();

        if (_options.MaximumAttempts is { } maximumAttempts && attempt > maximumAttempts)
        {
            await MoveOwnedItemToDeadLetter(item, itemId, claimToken, attempt, new RedisWorkQueueFailure
            {
                Reason = "MaximumAttemptsExceeded",
                Details = $"The item exceeded the configured maximum of {maximumAttempts} attempts after an abandoned or expired claim."
            }, jsonContext, cancellationToken).NoSync();
            return null;
        }

        RedisWorkQueueClaim<T>? claim = null;
        claim = new RedisWorkQueueClaim<T>(item, ownerId, attempt, leaseExpiresAt, _prefix, claimToken, permit, _renewalInterval,
            async token =>
            {
                DateTimeOffset nextExpiration = DateTimeOffset.UtcNow + _options.ClaimLeaseDuration;
                bool renewed = await RenewClaim(itemId, claimToken, nextExpiration, token).NoSync();

                if (renewed && claim is not null)
                    claim.LeaseExpiresAt = nextExpiration;

                return renewed;
            });

        return claim;
    }

    private async ValueTask MovePoisonItemToDeadLetter(string partitionKey, string partitionQueueKey, string itemId, string? rawPayload,
        Exception? exception, JsonSerializerContext? jsonContext, CancellationToken cancellationToken)
    {
        var deadLetter = new RedisWorkQueueDeadLetter<T>
        {
            ItemId = itemId,
            PartitionKey = partitionKey,
            RawPayload = rawPayload,
            Failure = new RedisWorkQueueFailure
            {
                Reason = rawPayload is null ? "MissingPayload" : "PayloadDeserializationFailed",
                Details = exception?.Message
            },
            DeadLetteredAt = DateTimeOffset.UtcNow
        };
        byte[] serializedDeadLetter = SerializePayload(deadLetter, jsonContext);

        bool moved = await _redis.ExecuteTransaction(transaction =>
        {
            transaction.AddCondition(Condition.ListIndexEqual(partitionQueueKey, 0, itemId));
            _ = transaction.ListLeftPopAsync(partitionQueueKey);
            _ = transaction.HashDeleteAsync(_itemsKey, itemId);
            _ = transaction.HashDeleteAsync(_partitionsKey, itemId);
            _ = transaction.HashDeleteAsync(_attemptsKey, itemId);
            _ = transaction.SortedSetRemoveAsync(_scheduledKey, itemId);
            _ = transaction.HashSetAsync(_deadLettersKey, itemId, serializedDeadLetter);
        }, cancellationToken).NoSync();

        if (moved)
            await EnsurePartitionReadyIfNeeded(partitionKey, partitionQueueKey, cancellationToken).NoSync();
    }

    private async ValueTask<bool> MoveOwnedItemToDeadLetter(RedisWorkQueueItem<T> item, string itemId, string claimToken, int attempt,
        RedisWorkQueueFailure failure, JsonSerializerContext? jsonContext, CancellationToken cancellationToken)
    {
        var deadLetter = new RedisWorkQueueDeadLetter<T>
        {
            ItemId = itemId,
            PartitionKey = item.PartitionKey,
            Item = item,
            Failure = failure,
            Attempt = attempt,
            DeadLetteredAt = DateTimeOffset.UtcNow
        };
        byte[] serialized = SerializePayload(deadLetter, jsonContext);

        return await _redis.ExecuteTransaction(transaction =>
        {
            transaction.AddCondition(Condition.HashEqual(_ownersKey, itemId, claimToken));
            _ = transaction.HashDeleteAsync(_ownersKey, itemId);
            _ = transaction.SortedSetRemoveAsync(_leasesKey, itemId);
            _ = transaction.HashDeleteAsync(_itemsKey, itemId);
            _ = transaction.HashDeleteAsync(_partitionsKey, itemId);
            _ = transaction.HashDeleteAsync(_attemptsKey, itemId);
            _ = transaction.HashSetAsync(_deadLettersKey, itemId, serialized);
        }, cancellationToken).NoSync();
    }

    private ValueTask<bool> RenewClaim(string itemId, string claimToken, DateTimeOffset leaseExpiresAt, CancellationToken cancellationToken) =>
        _redis.ExecuteTransaction(transaction =>
        {
            transaction.AddCondition(Condition.HashEqual(_ownersKey, itemId, claimToken));
            _ = transaction.SortedSetAddAsync(_leasesKey, itemId, ToScore(leaseExpiresAt));
        }, cancellationToken);

    private async ValueTask<int> PromoteScheduled(CancellationToken cancellationToken)
    {
        IReadOnlyList<string>? due = await _redis.GetSortedSetValuesByScore(_scheduledKey, maximumScore: ToScore(DateTimeOffset.UtcNow),
            take: _options.MaintenanceBatchSize, cancellationToken: cancellationToken).NoSync();

        if (due is null)
            return 0;

        var promoted = 0;

        for (int i = 0, count = due.Count; i < count; i++)
        {
            string itemId = due[i];
            double? score = await _redis.GetSortedSetScore(_scheduledKey, itemId, cancellationToken).NoSync();
            string? partitionKey = await _redis.GetHash(_partitionsKey, itemId, cancellationToken).NoSync();

            if (score is null || partitionKey is null)
                continue;

            bool moved = await _redis.ExecuteTransaction(transaction =>
            {
                transaction.AddCondition(Condition.SortedSetEqual(_scheduledKey, itemId, score.Value));
                _ = transaction.SortedSetRemoveAsync(_scheduledKey, itemId);
                _ = transaction.ListRightPushAsync(GetPartitionQueueKey(partitionKey), itemId);
            }, cancellationToken).NoSync();

            if (!moved)
                continue;

            await EnsurePartitionReady(partitionKey, cancellationToken).NoSync();
            promoted++;
        }

        return promoted;
    }

    private async ValueTask<int> RecoverExpired(CancellationToken cancellationToken)
    {
        IReadOnlyList<string>? expired = await _redis.GetSortedSetValuesByScore(_leasesKey, maximumScore: ToScore(DateTimeOffset.UtcNow),
            take: _options.MaintenanceBatchSize, cancellationToken: cancellationToken).NoSync();

        if (expired is null)
            return 0;

        var recovered = 0;

        for (int i = 0, count = expired.Count; i < count; i++)
        {
            string itemId = expired[i];
            double? score = await _redis.GetSortedSetScore(_leasesKey, itemId, cancellationToken).NoSync();
            string? partitionKey = await _redis.GetHash(_partitionsKey, itemId, cancellationToken).NoSync();

            if (score is null || partitionKey is null)
                continue;

            bool moved = await _redis.ExecuteTransaction(transaction =>
            {
                transaction.AddCondition(Condition.SortedSetEqual(_leasesKey, itemId, score.Value));
                _ = transaction.SortedSetRemoveAsync(_leasesKey, itemId);
                _ = transaction.HashDeleteAsync(_ownersKey, itemId);
                _ = transaction.ListRightPushAsync(GetPartitionQueueKey(partitionKey), itemId);
            }, cancellationToken).NoSync();

            if (!moved)
                continue;

            await EnsurePartitionReady(partitionKey, cancellationToken).NoSync();
            recovered++;
        }

        return recovered;
    }

    private async ValueTask<int> RepairReadyPartitions(CancellationToken cancellationToken)
    {
        IReadOnlyList<string>? partitions = await _redis.GetSetValues(_knownPartitionsKey, cancellationToken).NoSync();

        if (partitions is null)
            return 0;

        var repaired = 0;

        for (int i = 0, count = partitions.Count; i < count; i++)
        {
            string partition = partitions[i];
            if (await EnsurePartitionReadyIfNeeded(partition, GetPartitionQueueKey(partition), cancellationToken).NoSync())
                repaired++;
        }

        return repaired;
    }

    private async ValueTask<int> RemoveExpiredCompletedMarkers(CancellationToken cancellationToken)
    {
        double maximumScore = ToScore(DateTimeOffset.UtcNow - _options.CompletedItemRetention);
        IReadOnlyList<string>? expired = await _redis.GetSortedSetValuesByScore(_completedKey, maximumScore: maximumScore,
            take: _options.MaintenanceBatchSize, cancellationToken: cancellationToken).NoSync();

        if (expired is null)
            return 0;

        var removed = 0;

        for (int i = 0, count = expired.Count; i < count; i++)
        {
            string itemId = expired[i];
            if (await _redis.RemoveSortedSetValue(_completedKey, itemId, cancellationToken).NoSync())
                removed++;
        }

        return removed;
    }

    private async ValueTask<string?> PopReadyPartition(CancellationToken cancellationToken)
    {
        string? partitionKey = await _redis.GetListValue(_readyPartitionsKey, 0, cancellationToken).NoSync();

        if (partitionKey is null)
            return null;

        bool popped = await _redis.ExecuteTransaction(transaction =>
        {
            transaction.AddCondition(Condition.ListIndexEqual(_readyPartitionsKey, 0, partitionKey));
            _ = transaction.ListLeftPopAsync(_readyPartitionsKey);
            _ = transaction.SetRemoveAsync(_readyPartitionSetKey, partitionKey);
        }, cancellationToken).NoSync();

        return popped ? partitionKey : null;
    }

    private async ValueTask<bool> EnsurePartitionReadyIfNeeded(string partitionKey, string partitionQueueKey, CancellationToken cancellationToken)
    {
        long length = await _redis.GetListLength(partitionQueueKey, cancellationToken).NoSync() ?? 0;
        return length > 0 && await EnsurePartitionReady(partitionKey, cancellationToken).NoSync();
    }

    private ValueTask<bool> EnsurePartitionReady(string partitionKey, CancellationToken cancellationToken) =>
        _redis.ExecuteTransaction(transaction =>
        {
            transaction.AddCondition(Condition.SetNotContains(_readyPartitionSetKey, partitionKey));
            _ = transaction.SetAddAsync(_readyPartitionSetKey, partitionKey);
            _ = transaction.ListRightPushAsync(_readyPartitionsKey, partitionKey);
        }, cancellationToken);

    private string GetPartitionQueueKey(string partitionKey) => BuildPartitionQueueKey(_sha256.Hash(partitionKey));

    private string BuildPartitionQueueKey(string partitionHash) => string.Concat(_prefix, ":partition:", partitionHash.AsSpan(0, 24));

    private string GetQueueTag()
    {
        string name = _options.QueueName;
        return name == _initialQueueName ? _queueTag : _sha256.Hash(name)[..24];
    }

    private string GetSemaphoreName(string partitionHash) => string.Concat("workqueue:", GetQueueTag(), ":", partitionHash.AsSpan(0, 24));

    private string GetMaintenanceSemaphoreName()
    {
        string tag = GetQueueTag();
        return ReferenceEquals(tag, _queueTag) ? _maintenanceSemaphoreName : string.Concat("workqueue:", tag, ":maintenance");
    }

    private static double ToScore(DateTimeOffset value) => value.ToUnixTimeMilliseconds();

    private void ValidateClaim(RedisWorkQueueClaim<T> claim)
    {
        ArgumentNullException.ThrowIfNull(claim);

        if (!StringComparer.Ordinal.Equals(claim.QueueIdentity, _prefix))
            throw new ArgumentException("The claim belongs to a different Redis work queue.", nameof(claim));
    }

    private static void ValidateItem(RedisWorkQueueItem<T> item)
    {
        ArgumentNullException.ThrowIfNull(item);
        ArgumentException.ThrowIfNullOrWhiteSpace(item.Id);
        ArgumentException.ThrowIfNullOrWhiteSpace(item.PartitionKey);
        ArgumentNullException.ThrowIfNull(item.Value);
    }

    private static RedisWorkQueueOptions Validate(RedisWorkQueueOptions options)
    {
        ArgumentNullException.ThrowIfNull(options);
        ArgumentException.ThrowIfNullOrWhiteSpace(options.QueueName);

        if (options.MaxConcurrentItemsPerPartition <= 0)
            throw new ArgumentOutOfRangeException(nameof(options), "Per-partition concurrency must be greater than zero.");

        if (options.ClaimLeaseDuration <= TimeSpan.Zero)
            throw new ArgumentOutOfRangeException(nameof(options), "Claim lease duration must be greater than zero.");

        TimeSpan renewal = options.ClaimRenewalInterval ?? TimeSpan.FromTicks(options.ClaimLeaseDuration.Ticks / 3);

        if (renewal <= TimeSpan.Zero || renewal >= options.ClaimLeaseDuration)
            throw new ArgumentOutOfRangeException(nameof(options), "Claim renewal interval must be greater than zero and less than the lease duration.");

        if (options.DefaultRetryDelay < TimeSpan.Zero || options.CompletedItemRetention <= TimeSpan.Zero || options.MaintenanceInterval <= TimeSpan.Zero ||
            options.MaintenanceBatchSize <= 0 || options.PartitionScanLimit <= 0 || options.MaximumAttempts is <= 0)
            throw new ArgumentOutOfRangeException(nameof(options), "Retry, retention, and batch settings are invalid.");

        return options;
    }
}
