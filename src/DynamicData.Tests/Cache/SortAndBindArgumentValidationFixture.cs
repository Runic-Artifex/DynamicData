#if REACTIVE_TESTS
using DynamicData.Reactive.Binding;
#else
using DynamicData.Binding;
#endif

namespace DynamicData.Tests.Cache;

// Fork issue #57 (upstream #1233/#1234): every SortAndBind entry point reports a null argument by name when it is
// called, not later from inside the operator.
public class SortAndBindArgumentValidationFixture
{
    private static readonly IObservable<IChangeSet<string, string>> Source = Observable.Empty<IChangeSet<string, string>>();

    private static readonly SortAndBindOptions Options = DynamicDataOptions.SortAndBind;

    [Test]
    public async Task ListWithComparer_RejectsNullSource() =>
        await Assert.That(() => ObservableCacheEx.SortAndBind<string, string>(null!, new List<string>(), StringComparer.Ordinal, Options))
            .Throws<ArgumentNullException>().WithParameterName("source");

    [Test]
    public async Task ListWithComparer_RejectsNullTargetList() =>
        await Assert.That(() => Source.SortAndBind(null!, StringComparer.Ordinal, Options))
            .Throws<ArgumentNullException>().WithParameterName("targetList");

    [Test]
    public async Task ListWithComparer_RejectsNullComparer() =>
        await Assert.That(() => Source.SortAndBind(new List<string>(), (IComparer<string>)null!, Options))
            .Throws<ArgumentNullException>().WithParameterName("comparer");

    [Test]
    public async Task ListWithComparer_ForwardingOverloadsRejectNullArguments()
    {
        await Assert.That(() => Source.SortAndBind((IList<string>)null!, StringComparer.Ordinal))
            .Throws<ArgumentNullException>().WithParameterName("targetList");
        await Assert.That(() => Source.SortAndBind(new List<string>(), (IComparer<string>)null!))
            .Throws<ArgumentNullException>().WithParameterName("comparer");
        await Assert.That(() => Source.SortAndBind((IList<string>)null!))
            .Throws<ArgumentNullException>().WithParameterName("targetList");
        await Assert.That(() => Source.SortAndBind((IList<string>)null!, Options))
            .Throws<ArgumentNullException>().WithParameterName("targetList");
    }

    [Test]
    public async Task ListWithComparerChanged_RejectsNullArguments()
    {
        var comparers = Observable.Never<IComparer<string>>();

        await Assert.That(() => ObservableCacheEx.SortAndBind<string, string>(null!, new List<string>(), comparers, Options))
            .Throws<ArgumentNullException>().WithParameterName("source");
        await Assert.That(() => Source.SortAndBind(null!, comparers, Options))
            .Throws<ArgumentNullException>().WithParameterName("targetList");
        await Assert.That(() => Source.SortAndBind(new List<string>(), (IObservable<IComparer<string>>)null!, Options))
            .Throws<ArgumentNullException>().WithParameterName("comparerChanged");
        await Assert.That(() => Source.SortAndBind((IList<string>)null!, comparers))
            .Throws<ArgumentNullException>().WithParameterName("targetList");
    }

    [Test]
    public async Task ReadOnlyCollectionOverloads_RejectNullArguments()
    {
        await Assert.That(() => ObservableCacheEx.SortAndBind<string, string>(null!, out _, StringComparer.Ordinal, Options))
            .Throws<ArgumentNullException>().WithParameterName("source");
        await Assert.That(() => Source.SortAndBind(out _, (IComparer<string>)null!, Options))
            .Throws<ArgumentNullException>().WithParameterName("comparer");
        await Assert.That(() => ObservableCacheEx.SortAndBind<string, string>(null!, out _, Observable.Never<IComparer<string>>(), Options))
            .Throws<ArgumentNullException>().WithParameterName("source");
        await Assert.That(() => Source.SortAndBind(out _, (IObservable<IComparer<string>>)null!, Options))
            .Throws<ArgumentNullException>().WithParameterName("comparerChanged");
    }
}
