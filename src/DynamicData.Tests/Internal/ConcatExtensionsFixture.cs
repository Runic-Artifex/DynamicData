#if !REACTIVE_TESTS
using ReactiveUI.Primitives.Signals;

namespace DynamicData.Tests.Internal;

/// <summary>
/// DD-044: the Primitives flavour's <c>Concat</c> follows the System.Reactive contract. Primitives 10.2+ delivers a
/// subscriber exception thrown while the first source delivers as <c>OnError</c> (or loses it behind a further operator).
/// </summary>
public class ConcatExtensionsFixture
{
    [Test]
    public async Task PairDeliversBothSourcesInOrderAndCompletes()
    {
        using var second = new Signal<int>();
        var values = new List<int>();
        var completed = false;

        using var subscription = ConcatExtensions.Concat(Return(1, 2), second).Subscribe(values.Add, () => completed = true);
        second.OnNext(3);
        await Assert.That(completed).IsFalse();
        second.OnCompleted();

        await Assert.That(string.Join(",", values)).IsEqualTo("1,2,3");
        await Assert.That(completed).IsTrue();
    }

    [Test]
    public async Task SubscriberExceptionAtTheFirstSourceIsThrownFromSubscribe()
    {
        using var second = new Signal<int>();
        var expected = new InvalidOperationException("subscriber");
        Exception? error = null;

        var thrown = Capture(() => ConcatExtensions.Concat(Return(1), second).Subscribe(_ => throw expected, ex => error = ex));

        await Assert.That(thrown).IsSameReferenceAs(expected);
        await Assert.That(error).IsNull();
    }

    [Test]
    public async Task SourceErrorIsDeliveredAndTheNextSourceIsNotSubscribed()
    {
        var expected = new InvalidOperationException("source");
        var secondSubscribed = false;
        var second = Observable.Create<int>(_ =>
        {
            secondSubscribed = true;
            return Disposable.Empty;
        });
        Exception? error = null;

        using var subscription = ConcatExtensions.Concat(Observable.Throw<int>(expected), second).Subscribe(_ => { }, ex => error = ex);

        await Assert.That(error).IsSameReferenceAs(expected);
        await Assert.That(secondSubscribed).IsFalse();
    }

    [Test]
    public async Task ManySynchronouslyCompletingSourcesDoNotRecurse()
    {
        // Each inner source completes inside Subscribe; a recursive implementation would need one stack frame per source.
        const int count = 100_000;
        using var outer = new Signal<IObservable<int>>();
        var sum = 0L;
        var completed = false;

        using var subscription = ConcatExtensions.Concat(outer).Subscribe(value => sum += value, () => completed = true);
        for (var i = 0; i < count; i++)
        {
            outer.OnNext(Return(1));
        }

        outer.OnCompleted();

        await Assert.That(sum).IsEqualTo(count);
        await Assert.That(completed).IsTrue();
    }

    [Test]
    public async Task InnerSourcesAreSubscribedOneAtATime()
    {
        using var outer = new Signal<IObservable<int>>();
        using var first = new Signal<int>();
        using var second = new Signal<int>();
        var values = new List<int>();

        using var subscription = ConcatExtensions.Concat(outer).Subscribe(values.Add);
        outer.OnNext(first);
        outer.OnNext(second);
        second.OnNext(99);
        first.OnNext(1);
        first.OnCompleted();
        second.OnNext(2);

        await Assert.That(string.Join(",", values)).IsEqualTo("1,2");
    }

    [Test]
    public async Task DisposingUnsubscribesTheActiveSource()
    {
        using var outer = new Signal<IObservable<int>>();
        using var inner = new Signal<int>();
        var values = new List<int>();

        var subscription = ConcatExtensions.Concat(outer).Subscribe(values.Add);
        outer.OnNext(inner);
        inner.OnNext(1);
        subscription.Dispose();
        inner.OnNext(2);

        await Assert.That(string.Join(",", values)).IsEqualTo("1");
        await Assert.That(inner.HasObservers).IsFalse();
    }

    private static IObservable<int> Return(params int[] values) => Observable.Create<int>(observer =>
    {
        foreach (var value in values)
        {
            observer.OnNext(value);
        }

        observer.OnCompleted();
        return Disposable.Empty;
    });

    private static Exception? Capture(Func<IDisposable> subscribe)
    {
        try
        {
            subscribe().Dispose();
            return null;
        }
        catch (Exception ex)
        {
            return ex;
        }
    }
}
#endif
