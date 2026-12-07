// Copyright (c) 2011-2025 Roland Pheasant. All rights reserved.
// Roland Pheasant licenses this file to you under the MIT license.
// See the LICENSE file in the project root for full license information.

using System.Collections.Concurrent;

namespace DynamicData.Tests.Internal;

[NotInParallel]
public class SharedDeliveryQueueFixture
{
    private readonly Bogus.Randomizer _randomizer = new(0x1162_5EED);

    private readonly Lock _gate = new();

    [Test]
    public async Task SingleSourceDeliversItems()
    {
        var queue = new SharedDeliveryQueue(_gate);
        var delivered = new List<int>();
        var observer = new TestObserver<int>(delivered.Add);
        var sub = queue.CreateQueue(observer);

        using (var scope = sub.AcquireLock())
        {
            scope.EnqueueNext(1);
            scope.EnqueueNext(2);
            scope.EnqueueNext(3);
        }

        await Assert.That(delivered).IsEquivalentTo(new[] { 1, 2, 3 }, TUnit.Assertions.Enums.CollectionOrdering.Matching);
    }

    [Test]
    public async Task MultipleSourcesSerializeDelivery()
    {
        var queue = new SharedDeliveryQueue(_gate);
        var delivered = new List<string>();
        var obs1 = new TestObserver<int>(i => delivered.Add($"int:{i}"));
        var obs2 = new TestObserver<string>(s => delivered.Add($"str:{s}"));
        var sub1 = queue.CreateQueue(obs1);
        var sub2 = queue.CreateQueue(obs2);

        using (var scope1 = sub1.AcquireLock())
        {
            scope1.EnqueueNext(1);
        }

        using (var scope2 = sub2.AcquireLock())
        {
            scope2.EnqueueNext("hello");
        }

        await Assert.That(delivered).IsEquivalentTo(new[] { "int:1", "str:hello" }, TUnit.Assertions.Enums.CollectionOrdering.Matching);
    }

    [Test]
    public async Task ErrorTerminatesAllSubQueues()
    {
        var queue = new SharedDeliveryQueue(_gate);
        var delivered1 = new List<int>();
        var delivered2 = new List<string>();
        var obs1 = new TestObserver<int>(delivered1.Add);
        var obs2 = new TestObserver<string>(delivered2.Add);
        var sub1 = queue.CreateQueue(obs1);
        var sub2 = queue.CreateQueue(obs2);

        using (var scope1 = sub1.AcquireLock())
        {
            scope1.EnqueueNext(1);
            scope1.EnqueueError(new InvalidOperationException("boom"));
        }

        await Assert.That(queue.IsTerminated).IsTrue();

        // Further enqueues should be ignored
        using (var scope2 = sub2.AcquireLock())
        {
            scope2.EnqueueNext("ignored");
        }

        await Assert.That(delivered1).IsEquivalentTo(new[] { 1 }, TUnit.Assertions.Enums.CollectionOrdering.Matching);
        await Assert.That(obs1.Error).IsNotNull();
        await Assert.That(delivered2).IsEmpty();
    }

    [Test]
    public async Task CompletionDoesNotTerminateParent()
    {
        var queue = new SharedDeliveryQueue(_gate);
        var delivered1 = new List<int>();
        var delivered2 = new List<string>();
        var obs1 = new TestObserver<int>(delivered1.Add);
        var obs2 = new TestObserver<string>(delivered2.Add);
        var sub1 = queue.CreateQueue(obs1);
        var sub2 = queue.CreateQueue(obs2);

        using (var scope1 = sub1.AcquireLock())
        {
            scope1.EnqueueNext(1);
            scope1.EnqueueCompleted();
        }

        await Assert.That(queue.IsTerminated).IsFalse();
        await Assert.That(obs1.IsCompleted).IsTrue();

        // Other sub-queue should still work
        using (var scope2 = sub2.AcquireLock())
        {
            scope2.EnqueueNext("still alive");
        }

        await Assert.That(delivered2).IsEquivalentTo(new[] { "still alive" }, TUnit.Assertions.Enums.CollectionOrdering.Matching);
    }

    [Test]
    public async Task DisposeTerminatesAndWaits()
    {
        var queue = new SharedDeliveryQueue(_gate);
        var observer = new TestObserver<int>(_ => { });
        var sub = queue.CreateQueue(observer);

        using (var scope = sub.AcquireLock())
        {
            scope.EnqueueNext(1);
        }

        queue.Dispose();

        await Assert.That(queue.IsTerminated).IsTrue();
    }

    [Test]
    public async Task ConcurrentMultiSourceDelivery()
    {
        const int threadCount = 4;
        const int itemsPerThread = 200;
        var queue = new SharedDeliveryQueue(_gate);
        var delivered = new ConcurrentBag<string>();

        var subQueues = Enumerable.Range(0, threadCount).Select(t =>
        {
            var obs = new TestObserver<int>(i => delivered.Add($"{t}:{i}"));
            return queue.CreateQueue(obs);
        }).ToArray();

        var tasks = Enumerable.Range(0, threadCount).Select(t => Task.Run(() =>
        {
            for (var i = 0; i < itemsPerThread; i++)
            {
                using var scope = subQueues[t].AcquireLock();
                scope.EnqueueNext(i);
            }
        })).ToArray();

        await Task.WhenAll(tasks);

        await Assert.That(delivered.Count).IsEqualTo(threadCount * itemsPerThread);

        // Each thread's items should all be present
        for (var t = 0; t < threadCount; t++)
        {
            var threadItems = delivered.Where(s => s.StartsWith($"{t}:")).Count();
            await Assert.That(threadItems).IsEqualTo(itemsPerThread);
        }
    }

    [Test]
    public async Task ReceiptOrderIsPreservedAcrossSubQueues()
    {
        var queue = new SharedDeliveryQueue(_gate);
        var delivered = new List<string>();
        var blockFirst = new ManualResetEventSlim(false);
        var firstIsDelivering = new ManualResetEventSlim(false);

        var sub1 = queue.CreateQueue(new TestObserver<int>(i =>
        {
            lock (delivered) { delivered.Add($"int:{i}"); }

            if (i == 1)
            {
                firstIsDelivering.Set();
                blockFirst.Wait();
            }
        }));

        var sub2 = queue.CreateQueue(new TestObserver<string>(s =>
        {
            lock (delivered) { delivered.Add($"str:{s}"); }
        }));

        // Park a drain part-way through, so the notifications below get queued rather than
        // delivered inline.
        var drainer = Task.Factory.StartNew(() =>
        {
            using var scope = sub1.AcquireLock();
            scope.EnqueueNext(1);
        }, CancellationToken.None, TaskCreationOptions.LongRunning, TaskScheduler.Default);

        await Assert.That(firstIsDelivering.Wait(TimeSpan.FromSeconds(5))).IsTrue();

        using (var scope = sub1.AcquireLock())
        {
            scope.EnqueueNext(2);
        }

        using (var scope = sub2.AcquireLock())
        {
            scope.EnqueueNext("hello");
        }

        blockFirst.Set();
        await Assert.That(drainer.Wait(TimeSpan.FromSeconds(5))).IsTrue();

        await Assert.That(delivered).IsEquivalentTo(new[] { "int:1", "int:2", "str:hello" }, TUnit.Assertions.Enums.CollectionOrdering.Matching);
    }

    [Test]
    public async Task InterleavedSubQueuesDeliverInReceiptOrder()
    {
        var queue = new SharedDeliveryQueue(_gate);
        var delivered = new List<string>();
        var block = new ManualResetEventSlim(false);
        var parked = new ManualResetEventSlim(false);

        var sub1 = queue.CreateQueue(new TestObserver<int>(i =>
        {
            lock (delivered) { delivered.Add($"int:{i}"); }

            if (i == 0)
            {
                parked.Set();
                block.Wait();
            }
        }));

        var sub2 = queue.CreateQueue(new TestObserver<string>(s =>
        {
            lock (delivered) { delivered.Add($"str:{s}"); }
        }));

        var drainer = Task.Factory.StartNew(() =>
        {
            using var scope = sub1.AcquireLock();
            scope.EnqueueNext(0);
        }, CancellationToken.None, TaskCreationOptions.LongRunning, TaskScheduler.Default);

        await Assert.That(parked.Wait(TimeSpan.FromSeconds(5))).IsTrue();

        using (var scope = sub2.AcquireLock())
        {
            scope.EnqueueNext("a");
        }

        using (var scope = sub1.AcquireLock())
        {
            scope.EnqueueNext(2);
        }

        using (var scope = sub2.AcquireLock())
        {
            scope.EnqueueNext("b");
        }

        using (var scope = sub1.AcquireLock())
        {
            scope.EnqueueNext(4);
        }

        block.Set();
        await Assert.That(drainer.Wait(TimeSpan.FromSeconds(5))).IsTrue();

        await Assert.That(delivered).IsEquivalentTo(new[] { "int:0", "str:a", "int:2", "str:b", "int:4" }, TUnit.Assertions.Enums.CollectionOrdering.Matching);
    }

    [Test]
    public async Task DisposedSubQueueDoesNotDeliverQueuedItems()
    {
        var queue = new SharedDeliveryQueue(_gate);
        var delivered = new List<string>();
        var block = new ManualResetEventSlim(false);
        var parked = new ManualResetEventSlim(false);

        var sub1 = queue.CreateQueue(new TestObserver<int>(i =>
        {
            lock (delivered) { delivered.Add($"int:{i}"); }

            if (i == 0)
            {
                parked.Set();
                block.Wait();
            }
        }));

        var sub2 = queue.CreateQueue(new TestObserver<string>(s =>
        {
            lock (delivered) { delivered.Add($"str:{s}"); }
        }));

        var drainer = Task.Factory.StartNew(() =>
        {
            using var scope = sub1.AcquireLock();
            scope.EnqueueNext(0);
        }, CancellationToken.None, TaskCreationOptions.LongRunning, TaskScheduler.Default);

        await Assert.That(parked.Wait(TimeSpan.FromSeconds(5))).IsTrue();

        using (var scope = sub2.AcquireLock())
        {
            scope.EnqueueNext("dropped");
        }

        sub2.Dispose();

        block.Set();
        await Assert.That(drainer.Wait(TimeSpan.FromSeconds(5))).IsTrue();

        await Assert.That(delivered).IsEquivalentTo(new[] { "int:0" }, TUnit.Assertions.Enums.CollectionOrdering.Matching);
    }

    [Test]
    [Timeout(10_000)]
    public async Task ReentrantNotificationIsDeliveredBeforeNotificationsQueuedByOtherThreads(CancellationToken cancellationToken)
    {
        // Arrange
        var (first, second, childValue) = (_randomizer.Int(), _randomizer.Int(), _randomizer.Word());
        var queue = new SharedDeliveryQueue(_gate);
        var delivered = new List<string>();
        var parked = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        using var release = new ManualResetEventSlim();
        var isFirst = true;
        DeliverySubQueue<string>? child = null;

        var parent = queue.CreateQueue(new TestObserver<int>(value =>
        {
            Record(delivered, $"parent:{value}:start");

            if (isFirst)
            {
                isFirst = false;
                parked.SetResult();
                release.Wait(cancellationToken);
                child!.OnNext(childValue);
            }

            Record(delivered, $"parent:{value}:end");
        }));

        child = queue.CreateQueue(new TestObserver<string>(value => Record(delivered, $"child:{value}")));

        var drainer = Task.Run(() => parent.OnNext(first), cancellationToken);
        await parked.Task.WaitAsync(cancellationToken);
        parent.OnNext(second);

        // Act
        release.Set();
        await drainer.WaitAsync(cancellationToken);

        // Assert
        await Assert.That(delivered).IsEquivalentTo(new[] { $"parent:{first}:start", $"child:{childValue}", $"parent:{first}:end", $"parent:{second}:start", $"parent:{second}:end" }, TUnit.Assertions.Enums.CollectionOrdering.Matching).Because("a notification raised during a delivery is delivered inline, and one queued by another thread waits for that delivery to finish");
    }

    [Test]
    [Timeout(10_000)]
    public async Task ReentrantNotificationForTheDeliveringSourceWaitsForItsTurn(CancellationToken cancellationToken)
    {
        // Arrange
        var (first, second, third) = (_randomizer.Int(), _randomizer.Int(), _randomizer.Int());
        var queue = new SharedDeliveryQueue(_gate);
        var delivered = new List<string>();
        var parked = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        using var release = new ManualResetEventSlim();
        var isFirst = true;
        DeliverySubQueue<int>? source = null;

        source = queue.CreateQueue(new TestObserver<int>(value =>
        {
            Record(delivered, $"{value}:start");

            if (isFirst)
            {
                isFirst = false;
                parked.SetResult();
                release.Wait(cancellationToken);
                source!.OnNext(third);
            }

            Record(delivered, $"{value}:end");
        }));

        var drainer = Task.Run(() => source.OnNext(first), cancellationToken);
        await parked.Task.WaitAsync(cancellationToken);
        source.OnNext(second);

        // Act
        release.Set();
        await drainer.WaitAsync(cancellationToken);

        // Assert
        await Assert.That(delivered).IsEquivalentTo(new[] { $"{first}:start", $"{first}:end", $"{second}:start", $"{second}:end", $"{third}:start", $"{third}:end" }, TUnit.Assertions.Enums.CollectionOrdering.Matching).Because("an observer is never re-entered, so its own reentrant notification is delivered in the order it was received");
    }

    [Test]
    [Timeout(10_000)]
    public async Task InlineDeliveryKeepsTheSourcesEarlierNotificationsFirst(CancellationToken cancellationToken)
    {
        // Arrange
        var (first, second) = (_randomizer.Int(), _randomizer.Int());
        var (queuedChildValue, reentrantChildValue) = (_randomizer.Word(), _randomizer.Word());
        var queue = new SharedDeliveryQueue(_gate);
        var delivered = new List<string>();
        var parked = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        using var release = new ManualResetEventSlim();
        var isFirst = true;
        DeliverySubQueue<string>? child = null;

        var parent = queue.CreateQueue(new TestObserver<int>(value =>
        {
            Record(delivered, $"parent:{value}:start");

            if (isFirst)
            {
                isFirst = false;
                parked.SetResult();
                release.Wait(cancellationToken);
                child!.OnNext(reentrantChildValue);
            }

            Record(delivered, $"parent:{value}:end");
        }));

        child = queue.CreateQueue(new TestObserver<string>(value => Record(delivered, $"child:{value}")));

        var drainer = Task.Run(() => parent.OnNext(first), cancellationToken);
        await parked.Task.WaitAsync(cancellationToken);
        parent.OnNext(second);
        child.OnNext(queuedChildValue);

        // Act
        release.Set();
        await drainer.WaitAsync(cancellationToken);

        // Assert
        await Assert.That(delivered).IsEquivalentTo(new[] { $"parent:{first}:start", $"child:{queuedChildValue}", $"child:{reentrantChildValue}", $"parent:{first}:end", $"parent:{second}:start", $"parent:{second}:end" }, TUnit.Assertions.Enums.CollectionOrdering.Matching).Because("a source's notifications stay in the order it raised them, even when the later one is delivered inline");
    }

    [Test]
    [Timeout(10_000)]
    public async Task InlineDeliveryDoesNotLetLaterNotificationsJumpTheQueue(CancellationToken cancellationToken)
    {
        // Arrange
        var (first, second, third) = (_randomizer.Int(), _randomizer.Int(), _randomizer.Int());
        var (queuedChildValue, reentrantChildValue, laterChildValue) = (_randomizer.Word(), _randomizer.Word(), _randomizer.Word());
        var queue = new SharedDeliveryQueue(_gate);
        var delivered = new List<string>();
        var parked = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var parkedAgain = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        using var release = new ManualResetEventSlim();
        using var releaseAgain = new ManualResetEventSlim();
        var isFirst = true;
        DeliverySubQueue<string>? child = null;

        var parent = queue.CreateQueue(new TestObserver<int>(value =>
        {
            Record(delivered, $"parent:{value}:start");

            if (isFirst)
            {
                isFirst = false;
                parked.SetResult();
                release.Wait(cancellationToken);
                child!.OnNext(reentrantChildValue);
                parkedAgain.SetResult();
                releaseAgain.Wait(cancellationToken);
            }

            Record(delivered, $"parent:{value}:end");
        }));

        child = queue.CreateQueue(new TestObserver<string>(value => Record(delivered, $"child:{value}")));

        // The child's first two notifications are delivered inline, leaving their places in the receipt order
        // behind. The child's next notification has to wait for its own place, after the parent's third.
        // The observer blocks at both handshakes, so do not occupy a shared thread-pool worker.
        var drainer = Task.Factory.StartNew(
            () => parent.OnNext(first),
            CancellationToken.None,
            TaskCreationOptions.LongRunning,
            TaskScheduler.Default);
        try
        {
            await parked.Task.WaitAsync(cancellationToken);
            parent.OnNext(second);
            child.OnNext(queuedChildValue);
            parent.OnNext(third);
            release.Set();
            await parkedAgain.Task.WaitAsync(cancellationToken);
            child.OnNext(laterChildValue);
        }
        finally
        {
            // Act (and release the drainer if an earlier step failed)
            release.Set();
            releaseAgain.Set();
        }

        await drainer.WaitAsync(cancellationToken);

        // Assert
        await Assert.That(delivered).IsEquivalentTo(new[]
            {
                $"parent:{first}:start", $"child:{queuedChildValue}", $"child:{reentrantChildValue}", $"parent:{first}:end",
                $"parent:{second}:start", $"parent:{second}:end", $"parent:{third}:start", $"parent:{third}:end", $"child:{laterChildValue}",
            }, TUnit.Assertions.Enums.CollectionOrdering.Matching).Because("notifications delivered inline must not hand their places in the receipt order to later ones");
    }

    private static void Record(List<string> delivered, string entry)
    {
        lock (delivered)
        {
            delivered.Add(entry);
        }
    }

    private sealed class TestObserver<T>(Action<T> onNext) : IObserver<T>
    {
        public Exception? Error { get; private set; }
        public bool IsCompleted { get; private set; }

        public void OnNext(T value) => onNext(value);
        public void OnError(Exception error) => Error = error;
        public void OnCompleted() => IsCompleted = true;
    }
}
