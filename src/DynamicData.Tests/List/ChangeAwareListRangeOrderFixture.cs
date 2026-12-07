#if REACTIVE_TESTS
using DynamicData.Reactive.Binding;
#else
using DynamicData.Binding;
#endif
using Bogus;

namespace DynamicData.Tests.List;

// Fork issue #56, ported from upstream #1225 / PR #1227: ChangeAwareList merged an insert one slot before a pending
// AddRange into that range, so the recorded changes replayed in a different order from the list. The seeded
// constructor's range (index -1) had the same defect, and the recorded range aliased a caller's List<T>.
public class ChangeAwareListRangeOrderFixture
{
    private const int Seed = 0x0C4A_0617;
    private const int MaxRangeSize = 5;

    private readonly Randomizer _randomizer = new(Seed);

    [Test]
    public async Task InsertOneSlotBeforePendingAddRange_Replays()
    {
        var list = new ChangeAwareList<int>();
        list.Add(10);
        list.CaptureChanges();
        var replica = new List<int>(list);

        list.AddRange([20, 30]);
        list.Insert(0, 1);

        replica.Clone(list.CaptureChanges());
        await Assert.That(string.Join(",", list)).IsEqualTo("1,10,20,30");
        await AssertSameOrder(replica, list);
    }

    [Test]
    public async Task InsertImmediatelyBeforeAnAppendedRange_Replays()
    {
        var list = CreateCapturedList(_randomizer.Int(1, MaxRangeSize), out var replica);

        list.AddRange(NextValues(_randomizer.Int(1, MaxRangeSize)));
        list.Insert(replica.Count - 1, _randomizer.Int());

        replica.Clone(list.CaptureChanges());
        await AssertSameOrder(replica, list);
    }

    [Test]
    public async Task InsertAtAnyIndexAfterAPendingInsertRange_Replays()
    {
        var initialCount = _randomizer.Int(2, MaxRangeSize);
        var rangeIndex = _randomizer.Int(1, initialCount - 1);
        var range = NextValues(_randomizer.Int(1, MaxRangeSize));
        var item = _randomizer.Int();

        for (var index = 0; index <= initialCount + range.Length; index++)
        {
            var list = CreateCapturedList(initialCount, out var replica);

            list.InsertRange(range, rangeIndex);
            list.Insert(index, item);

            replica.Clone(list.CaptureChanges());
            await AssertSameOrder(replica, list, $"insert at {index} after a range inserted at {rangeIndex}");
        }
    }

    [Test]
    public async Task InsertIntoASeededListBeforeCapture_Replays()
    {
        var seeded = new ChangeAwareList<int>([1, 2, 3]);
        seeded.Insert(1, 9);
        var replica = new List<int>();
        replica.Clone(seeded.CaptureChanges());
        await Assert.That(string.Join(",", replica)).IsEqualTo("1,9,2,3");

        for (var index = 0; index <= MaxRangeSize; index++)
        {
            var list = new ChangeAwareList<int>(NextValues(MaxRangeSize));
            list.Insert(index, _randomizer.Int());

            var copy = new List<int>();
            copy.Clone(list.CaptureChanges());
            await AssertSameOrder(copy, list, $"seeded insert at {index}");
        }
    }

    [Test]
    public async Task RemoveAtAnyIndexAfterAPendingRemove_Replays()
    {
        var initialCount = _randomizer.Int(3, MaxRangeSize * 2);
        var firstIndex = _randomizer.Int(1, initialCount - 2);

        for (var index = 0; index < initialCount - 1; index++)
        {
            var list = CreateCapturedList(initialCount, out var replica);

            list.RemoveAt(firstIndex);
            list.RemoveAt(index);

            replica.Clone(list.CaptureChanges());
            await AssertSameOrder(replica, list, $"remove at {index} after removing at {firstIndex}");
        }
    }

    [Test]
    public async Task RemoveAtAnyIndexAfterAPendingRemoveRange_Replays()
    {
        var initialCount = _randomizer.Int(MaxRangeSize + 2, MaxRangeSize * 3);
        var rangeCount = _randomizer.Int(2, MaxRangeSize);
        var rangeIndex = _randomizer.Int(1, initialCount - rangeCount - 1);

        for (var index = 0; index < initialCount - rangeCount; index++)
        {
            var list = CreateCapturedList(initialCount, out var replica);

            list.RemoveRange(rangeIndex, rangeCount);
            list.RemoveAt(index);

            replica.Clone(list.CaptureChanges());
            await AssertSameOrder(replica, list, $"remove at {index} after removing a range at {rangeIndex}");
        }
    }

    [Test]
    public async Task RandomEditBatches_Replay()
    {
        const int batchCount = 2_000;
        const int maxOperationsPerBatch = 12;

        var list = new ChangeAwareList<int>();
        var replica = new List<int>();

        for (var batch = 0; batch < batchCount; batch++)
        {
            var operations = new List<string>();
            var operationCount = _randomizer.Int(1, maxOperationsPerBatch);

            for (var i = 0; i < operationCount; i++)
            {
                operations.Add(ApplyRandomOperation(list));
            }

            replica.Clone(list.CaptureChanges());
            await AssertSameOrder(replica, list, $"batch {batch} [{string.Join(", ", operations)}]");
        }
    }

    [Test]
    public async Task AddRangeThenAdd_DoesNotModifyTheCallersList()
    {
        var mine = new List<int> { 1, 2 };

        using var source = new SourceList<int>();
        using var mirror = source.Connect().AsObservableList();
        source.Edit(list =>
        {
            list.AddRange(mine);
            list.Add(3);
        });

        await Assert.That(string.Join(",", mine)).IsEqualTo("1,2");
        await Assert.That(string.Join(",", mirror.Items)).IsEqualTo("1,2,3");

        var direct = new ChangeAwareList<int>();
        var theirs = new List<int> { 4, 5 };
        direct.InsertRange(theirs, 0);
        direct.Insert(2, 6);
        await Assert.That(string.Join(",", theirs)).IsEqualTo("4,5");
        await Assert.That(string.Join(",", direct)).IsEqualTo("4,5,6");
    }

    [Test]
    public async Task SourceListEditInsertingOneSlotBeforeAppendedRange_AsObservableListMirrorsSource()
    {
        using var source = new SourceList<string>();
        source.Add("x");
        using var mirror = source.Connect().AsObservableList();

        source.Edit(list =>
        {
            list.AddRange(["b", "c"]);
            list.Insert(0, "a");
        });

        await Assert.That(string.Join(",", source.Items)).IsEqualTo("a,x,b,c");
        await Assert.That(string.Join(",", mirror.Items)).IsEqualTo("a,x,b,c");
    }

    [Test]
    public async Task SourceListEditInsertingBeforeAppendedRange_TransformAndBindFollowSourceOrder()
    {
        using var source = new SourceList<int>();
        source.AddRange(NextValues(_randomizer.Int(1, MaxRangeSize)));

        var bound = new ObservableCollectionExtended<string>();
        using var transformed = source.Connect().Transform(static i => $"#{i}").AsObservableList();
        using var binding = source.Connect().Transform(static i => $"#{i}").Bind(bound).Subscribe();

        source.Edit(list =>
        {
            var appendedAt = list.Count;
            list.AddRange(NextValues(_randomizer.Int(1, MaxRangeSize)));
            list.Insert(appendedAt - 1, _randomizer.Int());
        });

        var expected = source.Items.Select(static i => $"#{i}").ToList();
        await AssertSameOrder(transformed.Items.ToList(), expected, "Transform");
        await AssertSameOrder(bound.ToList(), expected, "Bind");
    }

    [Test]
    public async Task SortEmittingInsertBeforeItsJustSortedRange_ReplaysToTheSortedList()
    {
        // The edit produces [AddRange, Add] at the source. Sort places the range at the end and the single item one slot
        // before the range, so only Sort's own ChangeAwareList decides the emitted indexes.
        var values = new SortedSet<int>();
        while (values.Count < 5)
        {
            values.Add(_randomizer.Int());
        }

        var ordered = values.ToArray();
        var (lowest, inserted, middle, rangeFirst, rangeSecond) = (ordered[0], ordered[1], ordered[2], ordered[3], ordered[4]);

        using var source = new SourceList<int>();
        source.AddRange([middle, lowest]);

        using var results = source.Connect().Sort(Comparer<int>.Default).AsAggregator();
        using var sortedMirror = source.Connect().Sort(Comparer<int>.Default).AsObservableList();

        source.Edit(list =>
        {
            list.AddRange([rangeFirst, rangeSecond]);
            list.Insert(0, inserted);
        });

        int[] expected = [lowest, inserted, middle, rangeFirst, rangeSecond];
        await AssertSameOrder(results.Data.Items.ToList(), expected, "Sort aggregator");
        await AssertSameOrder(sortedMirror.Items.ToList(), expected, "Sort mirror");
    }

    private static async Task AssertSameOrder<T>(IReadOnlyList<T> actual, IEnumerable<T> expected, string? because = null)
    {
        var expectedText = string.Join(",", expected);
        var actualText = string.Join(",", actual);
        await Assert.That(actualText).IsEqualTo(expectedText).Because(because ?? "the replayed changes must match the list");
    }

    private ChangeAwareList<int> CreateCapturedList(int count, out List<int> replica)
    {
        var list = new ChangeAwareList<int>();
        list.AddRange(NextValues(count));
        list.CaptureChanges();

        replica = [.. list];
        return list;
    }

    private int[] NextValues(int count) => Enumerable.Range(0, count).Select(_ => _randomizer.Int()).ToArray();

    private string ApplyRandomOperation(ChangeAwareList<int> list)
    {
        var count = list.Count;
        var operation = count == 0 ? _randomizer.Int(0, 3) : _randomizer.Int(0, 9);

        switch (operation)
        {
            case 0:
                list.Add(_randomizer.Int());
                return "Add";

            case 1:
                {
                    var index = _randomizer.Int(0, count);
                    list.Insert(index, _randomizer.Int());
                    return $"Insert({index})";
                }

            case 2:
                {
                    var values = NextValues(_randomizer.Int(1, MaxRangeSize));
                    list.AddRange(values);
                    return $"AddRange({values.Length})";
                }

            case 3:
                {
                    var index = _randomizer.Int(0, count);
                    var values = NextValues(_randomizer.Int(1, MaxRangeSize));
                    list.InsertRange(values, index);
                    return $"InsertRange({index}, {values.Length})";
                }

            case 4:
                {
                    var index = _randomizer.Int(0, count - 1);
                    list.Remove(list[index]);
                    return $"Remove(item@{index})";
                }

            case 5:
                {
                    var index = _randomizer.Int(0, count - 1);
                    list.RemoveAt(index);
                    return $"RemoveAt({index})";
                }

            case 6:
                {
                    var index = _randomizer.Int(0, count - 1);
                    var rangeCount = _randomizer.Int(1, count - index);
                    list.RemoveRange(index, rangeCount);
                    return $"RemoveRange({index}, {rangeCount})";
                }

            case 7:
                {
                    var original = _randomizer.Int(0, count - 1);
                    var destination = _randomizer.Int(0, count - 1);
                    list.Move(original, destination);
                    return $"Move({original}, {destination})";
                }

            case 8:
                {
                    var index = _randomizer.Int(0, count - 1);
                    list[index] = _randomizer.Int();
                    return $"Set({index})";
                }

            default:
                list.Clear();
                return "Clear";
        }
    }
}
