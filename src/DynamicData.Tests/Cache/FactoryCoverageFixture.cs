#if REACTIVE_TESTS
using DynamicData.Reactive;
#endif
using DynamicData.Tests.Domain;

namespace DynamicData.Tests.Cache;

public class FactoryCoverageFixture
{
    [Test]
    public async Task CacheActionFactoryPublishesItemsAndRunsDisposeAction()
    {
        var disposed = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var received = new TaskCompletionSource<IChangeSet<Person, string>>(TaskCreationOptions.RunContinuationsAsynchronously);
        var first = new Person("Alpha", 1);
        var second = new Person("Beta", 2);

        var changes = ObservableChangeSet.Create<Person, string>(
            cache =>
            {
                cache.AddOrUpdate(new[] { first, second });
                return () => disposed.TrySetResult();
            },
            static person => person.Name);

        using var subscription = changes.Subscribe(value => received.TrySetResult(value));

        var changeSet = await received.Task.WaitAsync(TimeSpan.FromSeconds(10));
        var itemsByKey = changeSet.ToDictionary(static change => change.Key, static change => change.Current);

        await Assert.That(itemsByKey[first.Name]).IsSameReferenceAs(first);
        await Assert.That(itemsByKey[second.Name]).IsSameReferenceAs(second);

        subscription.Dispose();

        await disposed.Task.WaitAsync(TimeSpan.FromSeconds(10));
    }

    [Test]
    public async Task CacheAsyncDisposableFactoryPublishesItemsAndDisposesReturnedResource()
    {
        var allowReturn = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var returned = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var disposed = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var received = new TaskCompletionSource<IChangeSet<Person, string>>(TaskCreationOptions.RunContinuationsAsynchronously);
        var person = new Person("Async", 3);

        var changes = ObservableChangeSet.Create<Person, string>(
            async (cache, _) =>
            {
                cache.AddOrUpdate(person);
                await allowReturn.Task;
                returned.TrySetResult();
                return Disposable.Create(() => disposed.TrySetResult());
            },
            static item => item.Name);

        using var subscription = changes.Subscribe(value => received.TrySetResult(value));
        var changeSet = await received.Task.WaitAsync(TimeSpan.FromSeconds(10));

        await Assert.That(changeSet.Single().Current).IsSameReferenceAs(person);

        allowReturn.SetResult();
        await returned.Task.WaitAsync(TimeSpan.FromSeconds(10));
        subscription.Dispose();

        await disposed.Task.WaitAsync(TimeSpan.FromSeconds(10));
    }

    [Test]
    public async Task CacheAsyncActionFactoryPropagatesErrors()
    {
        var error = new InvalidOperationException("cache failed");
        var allowError = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var received = new TaskCompletionSource<IChangeSet<Person, string>>(TaskCreationOptions.RunContinuationsAsynchronously);
        var receivedError = new TaskCompletionSource<Exception>(TaskCreationOptions.RunContinuationsAsynchronously);

        var changes = ObservableChangeSet.Create<Person, string>(
            async (cache, _) =>
            {
                cache.AddOrUpdate(new Person("BeforeError", 4));
                await allowError.Task;
                throw error;
            },
            static item => item.Name);

        using var subscription = changes.Subscribe(value => received.TrySetResult(value), error => receivedError.TrySetResult(error));
        var changeSet = await received.Task.WaitAsync(TimeSpan.FromSeconds(10));

        await Assert.That(changeSet.Single().Key).IsEqualTo("BeforeError");

        allowError.SetResult();
        var observed = await receivedError.Task.WaitAsync(TimeSpan.FromSeconds(10));

        await Assert.That(observed).IsSameReferenceAs(error);
    }

    [Test]
    public async Task CacheAsyncFactoryDisposalCancelsToken()
    {
        var started = new TaskCompletionSource<CancellationToken>(TaskCreationOptions.RunContinuationsAsynchronously);
        var factoryTask = new TaskCompletionSource();
        var notifications = 0;

        var changes = ObservableChangeSet.Create<Person, string>(
            (cache, token) =>
            {
                started.TrySetResult(token);
                _ = token.Register(static state => ((TaskCompletionSource)state!).TrySetCanceled(), factoryTask);
                return factoryTask.Task;
            },
            static item => item.Name);

        using var subscription = changes.Subscribe(
            _ => Interlocked.Increment(ref notifications),
            _ => Interlocked.Increment(ref notifications),
            () => Interlocked.Increment(ref notifications));

        var token = await started.Task.WaitAsync(TimeSpan.FromSeconds(10));

        await Assert.That(token.CanBeCanceled).IsTrue();
        await Assert.That(token.IsCancellationRequested).IsFalse();

        subscription.Dispose();

        await AssertDisposalCancelledFactory(factoryTask.Task, Volatile.Read(ref notifications), token);
    }

    [Test]
    public async Task ListActionFactoryPublishesItemsAndRunsDisposeAction()
    {
        var disposed = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var received = new TaskCompletionSource<IChangeSet<int>>(TaskCreationOptions.RunContinuationsAsynchronously);

        var changes = ObservableChangeSet.Create<int>(
            list =>
            {
                list.AddRange(new[] { 1, 2, 3 });
                return () => disposed.TrySetResult();
            });

        using var subscription = changes.Subscribe(value => received.TrySetResult(value));

        var changeSet = await received.Task.WaitAsync(TimeSpan.FromSeconds(10));

        await Assert.That(GetCurrentItems(changeSet)).IsEquivalentTo(new[] { 1, 2, 3 });

        subscription.Dispose();

        await disposed.Task.WaitAsync(TimeSpan.FromSeconds(10));
    }

    [Test]
    public async Task ListAsyncDisposableFactoryPublishesItemsAndDisposesReturnedResource()
    {
        var allowReturn = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var returned = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var disposed = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var received = new TaskCompletionSource<IChangeSet<int>>(TaskCreationOptions.RunContinuationsAsynchronously);

        var changes = ObservableChangeSet.Create<int>(
            async (list, _) =>
            {
                list.AddRange(new[] { 7, 8 });
                await allowReturn.Task;
                returned.TrySetResult();
                return Disposable.Create(() => disposed.TrySetResult());
            });

        using var subscription = changes.Subscribe(value => received.TrySetResult(value));
        var changeSet = await received.Task.WaitAsync(TimeSpan.FromSeconds(10));

        await Assert.That(GetCurrentItems(changeSet)).IsEquivalentTo(new[] { 7, 8 });

        allowReturn.SetResult();
        await returned.Task.WaitAsync(TimeSpan.FromSeconds(10));
        subscription.Dispose();

        await disposed.Task.WaitAsync(TimeSpan.FromSeconds(10));
    }

    [Test]
    public async Task ListAsyncActionFactoryPropagatesErrors()
    {
        var error = new InvalidOperationException("list failed");
        var allowError = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var received = new TaskCompletionSource<IChangeSet<int>>(TaskCreationOptions.RunContinuationsAsynchronously);
        var receivedError = new TaskCompletionSource<Exception>(TaskCreationOptions.RunContinuationsAsynchronously);

        var changes = ObservableChangeSet.Create<int>(
            async (list, _) =>
            {
                list.AddRange(new[] { 11, 12 });
                await allowError.Task;
                throw error;
            });

        using var subscription = changes.Subscribe(value => received.TrySetResult(value), error => receivedError.TrySetResult(error));
        var changeSet = await received.Task.WaitAsync(TimeSpan.FromSeconds(10));

        await Assert.That(GetCurrentItems(changeSet)).IsEquivalentTo(new[] { 11, 12 }).Because("the list async factory publishes edits as they happen, before the delegate fails");

        allowError.SetResult();
        var observed = await receivedError.Task.WaitAsync(TimeSpan.FromSeconds(10));

        await Assert.That(observed).IsSameReferenceAs(error);
    }

    [Test]
    public async Task ListAsyncFactoryDisposalCancelsToken()
    {
        var started = new TaskCompletionSource<CancellationToken>(TaskCreationOptions.RunContinuationsAsynchronously);
        var factoryTask = new TaskCompletionSource();
        var notifications = 0;

        var changes = ObservableChangeSet.Create<int>(
            (list, token) =>
            {
                started.TrySetResult(token);
                _ = token.Register(static state => ((TaskCompletionSource)state!).TrySetCanceled(), factoryTask);
                return factoryTask.Task;
            });

        using var subscription = changes.Subscribe(
            _ => Interlocked.Increment(ref notifications),
            _ => Interlocked.Increment(ref notifications),
            () => Interlocked.Increment(ref notifications));

        var token = await started.Task.WaitAsync(TimeSpan.FromSeconds(10));

        await Assert.That(token.CanBeCanceled).IsTrue();
        await Assert.That(token.IsCancellationRequested).IsFalse();

        subscription.Dispose();

        await AssertDisposalCancelledFactory(factoryTask.Task, Volatile.Read(ref notifications), token);
    }

    // The factories' tasks complete on the thread that cancels their token, inside Dispose, so their outcome reaches
    // the operator before Dispose returns and these checks wait for no thread-pool work. A factory that awaits
    // Task.Delay instead resumes on the thread pool (a cancelled Task.Delay runs its continuations asynchronously); a
    // token registration it disposes on resuming can then remove one that the disposing thread has not run yet,
    // which made the earlier form of these tests time out under load (issue 68).
    private static async Task AssertDisposalCancelledFactory(Task factoryTask, int notifications, CancellationToken token)
    {
        await Assert.That(token.IsCancellationRequested).IsTrue();
        await Assert.That(factoryTask.IsCanceled).IsTrue();
        await Assert.That(notifications).IsEqualTo(0).Because("the cancelled factory task completes after unsubscription and is ignored");
    }

    private static IEnumerable<int> GetCurrentItems(IChangeSet<int> changeSet) =>
        changeSet.SelectMany(static change => change.Range.Count == 0 ? Enumerable.Repeat(change.Item.Current, 1) : change.Range);
}
