using Mambo.Core.Contracts;

namespace Mambo.Core.Networking;

public enum RequestPriority { Foreground, Visible, Background }
public enum RequestLane { Metadata, Reliability }

/// <summary>metadata 四并发，后台最多三；reliability 两并发。遇到第三方服务器限流 (429/502/503/504) 自动退避重试。</summary>
public sealed class RequestScheduler(TimeProvider? timeProvider = null) : IDisposable
{
    private static readonly int[] RateLimitBackoffMs = [800, 1800, 3200];
    private readonly object gate = new();
    private readonly TimeProvider clock = timeProvider ?? TimeProvider.System;
    private readonly PriorityQueue<Work, (int Priority, long Sequence)> queue = new();
    private readonly CancellationTokenSource lifetime = new();
    private long sequence;
    private int metadata, background, reliability;
    private bool disposed;

    public async Task<T> RunAsync<T>(Func<CancellationToken, Task<T>> operation, RequestPriority priority = RequestPriority.Foreground,
        RequestLane lane = RequestLane.Metadata, bool idempotent = true, CancellationToken scopeToken = default)
    {
        var timeout = TimeSpan.FromSeconds(20);
        using var deadline = new CancellationTokenSource(timeout, clock);
        using var linked = CancellationTokenSource.CreateLinkedTokenSource(scopeToken, deadline.Token, lifetime.Token);
        var requestToken = linked.Token;
        var completion = new TaskCompletionSource<T>(TaskCreationOptions.RunContinuationsAsynchronously);
        var work = new Work(priority, lane, async () =>
        {
            try
            {
                T value;
                var backoffAttempt = 0;
                var immediateRetried = false;
                while (true)
                {
                    try
                    {
                        value = await operation(requestToken).ConfigureAwait(false);
                        break;
                    }
                    catch (AppException error) when (idempotent && error.Error.Retryable && !requestToken.IsCancellationRequested)
                    {
                        if (error.Error.Status is 429 or 502 or 503 or 504 && backoffAttempt < RateLimitBackoffMs.Length)
                        {
                            var waitMs = RateLimitBackoffMs[backoffAttempt++];
                            await Task.Delay(TimeSpan.FromMilliseconds(waitMs), clock, requestToken).ConfigureAwait(false);
                            continue;
                        }
                        if (!immediateRetried && backoffAttempt == 0)
                        {
                            immediateRetried = true;
                            continue;
                        }
                        throw;
                    }
                }
                completion.TrySetResult(value);
            }
            catch (OperationCanceledException) when (requestToken.IsCancellationRequested) { completion.TrySetCanceled(requestToken); }
            catch (Exception exception) { completion.TrySetException(exception); }
        }, () => completion.TrySetCanceled(requestToken), clock.GetUtcNow() + timeout, requestToken);
        lock (gate) { ObjectDisposedException.ThrowIf(disposed, this); queue.Enqueue(work, ((int)priority, sequence++)); }
        using var registration = requestToken.Register(Pump);
        Pump();
        try { return await completion.Task.WaitAsync(requestToken).ConfigureAwait(false); }
        catch (OperationCanceledException) when (!scopeToken.IsCancellationRequested && !lifetime.IsCancellationRequested)
        { throw new AppException(ErrorText.Network("请求")); }
    }

    private void Pump()
    {
        var start = new List<Work>();
        var cancel = new List<Work>();
        lock (gate)
        {
            var pending = new List<(Work Work, (int, long) Priority)>();
            while (queue.TryDequeue(out var work, out var priority))
            {
                if (work.Token.IsCancellationRequested || clock.GetUtcNow() >= work.Deadline) { cancel.Add(work); continue; }
                var available = work.Lane == RequestLane.Reliability ? reliability < 2 : metadata < 4 && (work.Priority == RequestPriority.Foreground || background < 3);
                if (!available) { pending.Add((work, priority)); continue; }
                if (work.Lane == RequestLane.Reliability) reliability++;
                else { metadata++; if (work.Priority != RequestPriority.Foreground) background++; }
                start.Add(work);
            }
            foreach (var item in pending) queue.Enqueue(item.Work, item.Priority);
        }
        foreach (var work in cancel) work.Cancel();
        foreach (var work in start) _ = ExecuteAsync(work);
    }

    private async Task ExecuteAsync(Work work)
    {
        try { await work.Run().ConfigureAwait(false); }
        finally
        {
            lock (gate)
            {
                if (work.Lane == RequestLane.Reliability) reliability--;
                else { metadata--; if (work.Priority != RequestPriority.Foreground) background--; }
            }
            Pump();
        }
    }

    public void Dispose()
    {
        lock (gate) { if (disposed) return; disposed = true; }
        lifetime.Cancel();
        Pump();
    }

    private sealed record Work(RequestPriority Priority, RequestLane Lane, Func<Task> Run, Action Cancel, DateTimeOffset Deadline, CancellationToken Token);
}
