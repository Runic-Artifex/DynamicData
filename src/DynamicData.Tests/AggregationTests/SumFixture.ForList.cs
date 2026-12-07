#if REACTIVE_TESTS
using DynamicData.Reactive.Aggregation;
#else
using DynamicData.Aggregation;
#endif
using DynamicData.Tests.Domain;
using Randomizer = Bogus.Randomizer;

namespace DynamicData.Tests.AggregationTests;

public partial class SumFixture
{
    public class ForList
    {
        [Test]
        [Arguments(1, 10)]
        [Arguments(3, 60)]
        public async Task ItemsAreAdded_SumReflectsAllItems(int itemCount, int expectedSum)
        {
            var items = new[] { 10, 20, 30 };
            using var source = new TestSourceList<int>();

            // UUT Construction
            using var subscription = source.Connect()
                .Sum(x => x)
                .ValidateSynchronization()
                .RecordValues(out var results);

            await Assert.That(results.Error).IsNull();
            await Assert.That(results.HasCompleted).IsFalse();
            await Assert.That(results.RecordedValues).IsEmpty();

            // UUT Action
            source.AddRange(items.Take(itemCount));

            await Assert.That(results.Error).IsNull();
            await Assert.That(results.HasCompleted).IsFalse();
            await Assert.That(await Assert.That(results.RecordedValues).HasSingleItem()).IsEqualTo(expectedSum).Because($"the sum of the first {itemCount} items should be {expectedSum}");
        }

        [Test]
        [Arguments(0, 50)]
        [Arguments(1, 40)]
        [Arguments(2, 30)]
        public async Task ItemIsRemoved_SumReflectsRemoval(int removalIndex, int expectedSum)
        {
            using var source = new TestSourceList<int>();

            source.AddRange(new[] { 10, 20, 30 });

            // UUT Construction
            using var subscription = source.Connect()
                .Sum(x => x)
                .ValidateSynchronization()
                .RecordValues(out var results);

            await Assert.That(results.Error).IsNull();
            await Assert.That(results.HasCompleted).IsFalse();
            await Assert.That(await Assert.That(results.RecordedValues).HasSingleItem()).IsEqualTo(60).Because("the sum of items 10 + 20 + 30 is 60");

            // UUT Action
            source.RemoveAt(removalIndex);

            await Assert.That(results.Error).IsNull();
            await Assert.That(results.HasCompleted).IsFalse();
            await Assert.That(results.RecordedValues).HasCount(2).Because("one additional sum value should have been emitted after the removal");
            await Assert.That(results.RecordedValues[^1]).IsEqualTo(expectedSum).Because($"removing item at index {removalIndex} should leave a sum of {expectedSum}");
        }

        [Test]
        public async Task ItemIsReplaced_SumReflectsReplacement()
        {
            using var source = new TestSourceList<int>();

            source.AddRange(new[] { 10, 20, 30 });

            // UUT Construction
            using var subscription = source.Connect()
                .Sum(x => x)
                .ValidateSynchronization()
                .RecordValues(out var results);

            await Assert.That(await Assert.That(results.RecordedValues).HasSingleItem()).IsEqualTo(60).Because("the sum of items 10 + 20 + 30 is 60");

            // UUT Action: replace item at index 1 (value 20) with 50
            source.ReplaceAt(1, 50);

            await Assert.That(results.Error).IsNull();
            await Assert.That(results.HasCompleted).IsFalse();
            await Assert.That(results.RecordedValues).HasCount(2).Because("one additional sum value should have been emitted after the replacement");
            await Assert.That(results.RecordedValues[^1]).IsEqualTo(90).Because("replacing 20 with 50 should change the sum from 60 to 90");
        }

        [Test]
        public async Task ItemsAreCleared_SumReturnsToZero()
        {
            using var source = new TestSourceList<int>();

            source.AddRange(new[] { 10, 20, 30 });

            // UUT Construction
            using var subscription = source.Connect()
                .Sum(x => x)
                .ValidateSynchronization()
                .RecordValues(out var results);

            await Assert.That(await Assert.That(results.RecordedValues).HasSingleItem()).IsEqualTo(60).Because("the sum of items 10 + 20 + 30 is 60");

            // UUT Action
            source.Clear();

            await Assert.That(results.Error).IsNull();
            await Assert.That(results.HasCompleted).IsFalse();
            await Assert.That(results.RecordedValues).HasCount(2).Because("one additional sum value should have been emitted after clearing");
            await Assert.That(results.RecordedValues[^1]).IsEqualTo(0).Because("all items were removed so the sum should return to zero");
        }

        [Test]
        public async Task SourceIsEmpty_NoSumEmitted()
        {
            using var source = new TestSourceList<int>();

            // UUT Construction
            using var subscription = source.Connect()
                .Sum(x => x)
                .ValidateSynchronization()
                .RecordValues(out var results);

            await Assert.That(results.Error).IsNull();
            await Assert.That(results.HasCompleted).IsFalse();
            await Assert.That(results.RecordedValues).IsEmpty();
        }

        [Test]
        public async Task SourceCompletesAfterEmitting_CompletionPropagates()
        {
            using var source = new TestSourceList<int>();

            source.AddRange(new[] { 10, 20, 30 });

            // UUT Construction
            using var subscription = source.Connect()
                .Sum(x => x)
                .ValidateSynchronization()
                .RecordValues(out var results);

            await Assert.That(results.Error).IsNull();
            await Assert.That(results.HasCompleted).IsFalse();
            await Assert.That(results.RecordedValues).HasSingleItem();

            // UUT Action
            source.Complete();

            await Assert.That(results.Error).IsNull();
            await Assert.That(results.HasCompleted).IsTrue();
        }

        [Test]
        public async Task SourceCompletesWithoutEmitting_CompletionPropagates()
        {
            using var source = new TestSourceList<int>();

            // UUT Construction
            using var subscription = source.Connect()
                .Sum(x => x)
                .ValidateSynchronization()
                .RecordValues(out var results);

            await Assert.That(results.RecordedValues).IsEmpty();

            // UUT Action
            source.Complete();

            await Assert.That(results.Error).IsNull();
            await Assert.That(results.HasCompleted).IsTrue();
            await Assert.That(results.RecordedValues).IsEmpty();
        }

        [Test]
        public async Task SourceCompletesImmediately_InitialSumAndCompletionPropagate()
        {
            using var source = new TestSourceList<int>();

            source.AddRange(new[] { 10, 20, 30 });
            source.Complete();

            // UUT Construction: source is already completed, with pre-existing items.
            // Subscription should produce both an initial sum and a completion, synchronously.
            using var subscription = source.Connect()
                .Sum(x => x)
                .ValidateSynchronization()
                .RecordValues(out var results);

            await Assert.That(results.Error).IsNull();
            await Assert.That(results.HasCompleted).IsTrue();
            await Assert.That(await Assert.That(results.RecordedValues).HasSingleItem()).IsEqualTo(60).Because("the sum of items 10 + 20 + 30 is 60");
        }

        [Test]
        public async Task SourceCompletesImmediatelyWithoutEmitting_CompletionPropagates()
        {
            using var source = new TestSourceList<int>();

            source.Complete();

            // UUT Construction: source is already completed, with no items.
            using var subscription = source.Connect()
                .Sum(x => x)
                .ValidateSynchronization()
                .RecordValues(out var results);

            await Assert.That(results.Error).IsNull();
            await Assert.That(results.HasCompleted).IsTrue();
            await Assert.That(results.RecordedValues).IsEmpty();
        }

        [Test]
        public async Task SourceErrorsAfterEmitting_ErrorPropagates()
        {
            using var source = new TestSourceList<int>();

            source.AddRange(new[] { 10, 20, 30 });

            // UUT Construction
            using var subscription = source.Connect()
                .Sum(x => x)
                .ValidateSynchronization()
                .RecordValues(out var results);

            await Assert.That(results.Error).IsNull();
            await Assert.That(results.RecordedValues).HasSingleItem();

            // UUT Action
            var error = new Exception("Test error");
            source.SetError(error);

            await Assert.That(results.Error).IsSameReferenceAs(error).Because("the error from the source should propagate to the subscriber");
            await Assert.That(results.HasCompleted).IsFalse();
        }

        [Test]
        public async Task SourceFailsImmediately_ErrorPropagates()
        {
            using var source = new TestSourceList<int>();

            source.AddRange(new[] { 10, 20, 30 });
            var error = new Exception("Test error");
            source.SetError(error);

            // UUT Construction: source is already in error state.
            // The error should propagate synchronously upon subscription.
            using var subscription = source.Connect()
                .Sum(x => x)
                .ValidateSynchronization()
                .RecordValues(out var results);

            await Assert.That(results.Error).IsSameReferenceAs(error).Because("the error from the source should propagate to the subscriber immediately upon subscription");
            await Assert.That(results.HasCompleted).IsFalse();
        }

        [Test]
        [Arguments(new[] { 10, 20, 30 }, 60)]
        [Arguments(new[] { int.MaxValue }, int.MaxValue)]
        [Arguments(new[] { int.MinValue }, int.MinValue)]
        [Arguments(new[] { int.MaxValue, -1 }, int.MaxValue - 1)]
        [Arguments(new[] { int.MinValue, 1 }, int.MinValue + 1)]
        public async Task ItemsAreAdded_SumIsCorrect_ForInt(int[] values, int expectedSum)
        {
            using var source = new TestSourceList<int>();

            source.AddRange(values);

            using var subscription = source.Connect()
                .Sum(x => x)
                .RecordValues(out var results);

            await Assert.That(results.RecordedValues[^1]).IsEqualTo(expectedSum).Because($"the int sum of [{string.Join(", ", values)}] is {expectedSum}");
        }

        [Test]
        public async Task ItemsAreAdded_SumIsCorrect_ForNullableInt()
        {
            using var source = new TestSourceList<int>();

            source.AddRange(new[] { 10, 20, 30 });

            using var subscription = source.Connect()
                .Sum(x => (int?)x)
                .RecordValues(out var results);

            await Assert.That(results.RecordedValues[^1]).IsEqualTo(60).Because("the nullable int sum of items 10 + 20 + 30 is 60");
        }

        [Test]
        public async Task ItemsAreAdded_SumIsCorrect_ForLong()
        {
            using var source = new TestSourceList<int>();

            source.AddRange(new[] { 10, 20, 30 });

            using var subscription = source.Connect()
                .Sum(x => (long)x)
                .RecordValues(out var results);

            await Assert.That(results.RecordedValues[^1]).IsEqualTo(60L).Because("the long sum of items 10 + 20 + 30 is 60");
        }

        [Test]
        public async Task ItemsAreAdded_SumIsCorrect_ForNullableLong()
        {
            using var source = new TestSourceList<int>();

            source.AddRange(new[] { 10, 20, 30 });

            using var subscription = source.Connect()
                .Sum(x => (long?)x)
                .RecordValues(out var results);

            await Assert.That(results.RecordedValues[^1]).IsEqualTo(60L).Because("the nullable long sum of items 10 + 20 + 30 is 60");
        }

        [Test]
        public async Task ItemsAreAdded_SumIsCorrect_ForDouble()
        {
            using var source = new TestSourceList<int>();

            source.AddRange(new[] { 10, 20, 30 });

            using var subscription = source.Connect()
                .Sum(x => (double)x)
                .RecordValues(out var results);

            await Assert.That(results.RecordedValues[^1]).IsEqualTo(60.0).Because("the double sum of items 10 + 20 + 30 is 60");
        }

        [Test]
        public async Task ItemsAreAdded_SumIsCorrect_ForNullableDouble()
        {
            using var source = new TestSourceList<int>();

            source.AddRange(new[] { 10, 20, 30 });

            using var subscription = source.Connect()
                .Sum(x => (double?)x)
                .RecordValues(out var results);

            await Assert.That(results.RecordedValues[^1]).IsEqualTo(60.0).Because("the nullable double sum of items 10 + 20 + 30 is 60");
        }

        [Test]
        public async Task ItemsAreAdded_SumIsCorrect_ForDecimal()
        {
            using var source = new TestSourceList<int>();

            source.AddRange(new[] { 10, 20, 30 });

            using var subscription = source.Connect()
                .Sum(x => (decimal)x)
                .RecordValues(out var results);

            await Assert.That(results.RecordedValues[^1]).IsEqualTo(60M).Because("the decimal sum of items 10 + 20 + 30 is 60");
        }

        [Test]
        public async Task ItemsAreAdded_SumIsCorrect_ForNullableDecimal()
        {
            using var source = new TestSourceList<int>();

            source.AddRange(new[] { 10, 20, 30 });

            using var subscription = source.Connect()
                .Sum(x => (decimal?)x)
                .RecordValues(out var results);

            await Assert.That(results.RecordedValues[^1]).IsEqualTo(60M).Because("the nullable decimal sum of items 10 + 20 + 30 is 60");
        }

        [Test]
        public async Task ItemsAreAdded_SumIsCorrect_ForFloat()
        {
            using var source = new TestSourceList<int>();

            source.AddRange(new[] { 10, 20, 30 });

            using var subscription = source.Connect()
                .Sum(x => (float)x)
                .RecordValues(out var results);

            await Assert.That(results.RecordedValues[^1]).IsEqualTo(60F).Because("the float sum of items 10 + 20 + 30 is 60");
        }

        [Test]
        public async Task ItemsAreAdded_SumIsCorrect_ForNullableFloat()
        {
            using var source = new TestSourceList<int>();

            source.AddRange(new[] { 10, 20, 30 });

            using var subscription = source.Connect()
                .Sum(x => (float?)x)
                .RecordValues(out var results);

            await Assert.That(results.RecordedValues[^1]).IsEqualTo(60F).Because("the nullable float sum of items 10 + 20 + 30 is 60");
        }

        [Test]
        public async Task ItemsAreClearedAfterMoves_FloatingPointSumsResetExactly()
        {
            using var source = new TestSourceList<double>();
            using var doubleSubscription = source.Connect().Sum(value => value).RecordValues(out var doubleResults);
            using var floatSubscription = source.Connect().Sum(value => (float)value).RecordValues(out var floatResults);
            source.AddRange(new[] { 0.1, 0.2, 0.3 });
            source.Move(0, 2);
            source.Clear();
            await Assert.That(doubleResults.Error).IsNull();
            await Assert.That(floatResults.Error).IsNull();
            await Assert.That(doubleResults.RecordedValues[^1]).IsEqualTo(0D);
            await Assert.That(floatResults.RecordedValues[^1]).IsEqualTo(0F);
            source.Add(7);
            await Assert.That(doubleResults.RecordedValues[^1]).IsEqualTo(7D);
            await Assert.That(floatResults.RecordedValues[^1]).IsEqualTo(7F);
        }

        [Test]
        public async Task ItemIsRefreshed_SumReflectsMutatedValue()
        {
            using var source = new TestSourceList<Person>();
            var person = new Person("A", 10);
            source.Add(person);
            using var subscription = source.Connect().Sum(p => p.Age).RecordValues(out var results);
            person.Age = 40;
            source.Refresh(0);
            await Assert.That(results.RecordedValues).IsEquivalentTo(new[] { 10, 40 }, TUnit.Assertions.Enums.CollectionOrdering.Matching);
            source.RemoveAt(0);
            await Assert.That(results.RecordedValues[^1]).IsEqualTo(0);
        }

        [Test]
        public async Task ItemIsMoved_RefreshUsesItsNewIndex()
        {
            using var source = new TestSourceList<Person>();
            var first = new Person("A", 10);
            var second = new Person("B", 20);
            source.AddRange(new[] { first, second });
            using var subscription = source.Connect().Sum(p => p.Age).RecordValues(out var results);
            source.Move(1, 0);
            second.Age = 50;
            source.Refresh(0);
            await Assert.That(results.RecordedValues).IsEquivalentTo(new[] { 30, 30, 60 }, TUnit.Assertions.Enums.CollectionOrdering.Matching);
        }

        [Test]
        [Arguments(false)]
        [Arguments(true)]
        public async Task ItemIsMutatedWithoutRefresh_ReplaceOrRemovalSubtractsStoredValue(bool replace)
        {
            using var source = new TestSourceList<Person>();
            using var subscription = source.Connect().Sum(person => person.Age).RecordValues(out var results);
            var person = new Person("A", 10);
            source.Add(person);
            person.Age = 100;
            if (replace)
            {
                source.ReplaceAt(0, new Person("A", 25));
                await Assert.That(results.RecordedValues[^1]).IsEqualTo(25);
            }

            source.RemoveAt(0);
            await Assert.That(results.Error).IsNull();
            await Assert.That(results.RecordedValues).IsEquivalentTo(replace ? new[] { 10, 25, 0 } : new[] { 10, 0 }, TUnit.Assertions.Enums.CollectionOrdering.Matching);
        }

        [Test]
        public async Task ItemsAreInsertedAndRemovedInTheMiddle_RefreshUsesShiftedPositions()
        {
            using var source = new TestSourceList<Person>();
            using var subscription = source.Connect().Sum(person => person.Age).RecordValues(out var results);
            var first = new Person("A", 10);
            var last = new Person("E", 40);
            source.AddRange(new[] { first, last });
            source.Edit(items => items.Insert(1, new Person("B", 20)));
            await Assert.That(results.RecordedValues[^1]).IsEqualTo(70);
            source.Edit(items => items.InsertRange(new[] { new Person("C", 25), new Person("D", 35) }, 2));
            await Assert.That(results.RecordedValues[^1]).IsEqualTo(130);
            last.Age = 50;
            source.Refresh(4);
            await Assert.That(results.RecordedValues[^1]).IsEqualTo(140);
            source.Edit(items => items.RemoveRange(1, 3));
            await Assert.That(results.RecordedValues[^1]).IsEqualTo(60);
            last.Age = 70;
            source.Refresh(1);
            await Assert.That(results.Error).IsNull();
            await Assert.That(results.RecordedValues[^1]).IsEqualTo(80);
        }

        [Test]
        public async Task ReplacementChangesIndex_SubsequentRefreshAndRemovalUseNewPositions()
        {
            using var source = new ReactiveUI.Primitives.Signals.Signal<IChangeSet<Person>>();
            using var subscription = source.Sum(person => person.Age).RecordValues(out var results);
            var first = new Person("A", 10);
            var previous = new Person("B", 20);
            var last = new Person("C", 30);
            source.OnNext(new ChangeSet<Person> { new(ListChangeReason.AddRange, new[] { first, previous, last }, 0) });
            previous.Age = 100;
            var replacement = new Person("D", 5);
            source.OnNext(new ChangeSet<Person> { new(ListChangeReason.Replace, replacement, previous, currentIndex: 0, previousIndex: 1) });
            await Assert.That(results.RecordedValues[^1]).IsEqualTo(45);
            last.Age = 60;
            source.OnNext(new ChangeSet<Person> { new(ListChangeReason.Refresh, last, 2) });
            await Assert.That(results.RecordedValues[^1]).IsEqualTo(75);
            source.OnNext(new ChangeSet<Person> { new(ListChangeReason.Remove, first, 1) });
            await Assert.That(results.Error).IsNull();
            await Assert.That(results.RecordedValues[^1]).IsEqualTo(65);
        }

        [Test]
        [Arguments(ListChangeReason.Remove, false, 40, 45)]
        [Arguments(ListChangeReason.Remove, true, 50, 55)]
        [Arguments(ListChangeReason.RemoveRange, false, 10, 15)]
        [Arguments(ListChangeReason.RemoveRange, true, 20, 25)]
        public async Task IndexlessRemoval_PrefersIdentityThenEqualityAndSubtractsStoredValues(
            ListChangeReason reason, bool equalInstance, int expectedAfterRemoval, int expectedAfterRefresh)
        {
            using var source = new ReactiveUI.Primitives.Signals.Signal<IChangeSet<Person>>();
            using var subscription = source.Sum(person => person.Age).RecordValues(out var results);
            var first = new Person("A", 10);
            var second = new Person("A", 20);
            var last = new Person("C", 30);
            source.OnNext(new ChangeSet<Person> { new(ListChangeReason.AddRange, new[] { first, second, last }) });
            second.Age = 200;
            var removed = equalInstance ? new Person("A", 999) : second;
            source.OnNext(new ChangeSet<Person>
            {
                reason == ListChangeReason.Remove
                    ? new Change<Person>(reason, removed)
                    : new Change<Person>(reason, new[] { removed, last }),
            });
            await Assert.That(results.RecordedValues[^1]).IsEqualTo(expectedAfterRemoval);
            var remaining = equalInstance ? second : first;
            remaining.Age = equalInstance ? 25 : 15;
            source.OnNext(new ChangeSet<Person> { new(ListChangeReason.Refresh, remaining, 0) });
            await Assert.That(results.Error).IsNull();
            await Assert.That(results.RecordedValues[^1]).IsEqualTo(expectedAfterRefresh);
        }

        [Test]
        public async Task MixedEdits_SumMatchesLinqAfterEveryChangeset()
        {
            var randomizer = new Randomizer(1167);
            var editCount = randomizer.Int(200, 400);
            var expected = new List<Person>();
            using var source = new TestSourceList<Person>();
            using var subscription = source.Connect().Sum(person => person.Age).ValidateSynchronization().RecordValues(out var results);

            for (var edit = 0; edit < editCount; ++edit)
            {
                var operation = expected.Count == 0 ? 0 : randomizer.Int(0, 7);
                var index = randomizer.Int(0, expected.Count);
                switch (operation)
                {
                    case 0:
                        var item = new Person(edit.ToString(), randomizer.Int(1, 100));
                        expected.Insert(index, item);
                        source.Edit(items => items.Insert(index, item));
                        break;
                    case 1:
                        var added = Enumerable.Range(0, randomizer.Int(2, 5)).Select(offset => new Person($"{edit}:{offset}", randomizer.Int(1, 100))).ToArray();
                        expected.InsertRange(index, added);
                        source.Edit(items => items.InsertRange(added, index));
                        break;
                    case 2:
                        index = randomizer.Int(0, expected.Count - 1);
                        var replacement = new Person(edit.ToString(), randomizer.Int(1, 100));
                        expected[index] = replacement;
                        source.ReplaceAt(index, replacement);
                        break;
                    case 3:
                        index = randomizer.Int(0, expected.Count - 1);
                        expected.RemoveAt(index);
                        source.RemoveAt(index);
                        break;
                    case 4:
                        index = randomizer.Int(0, expected.Count - 1);
                        var destination = randomizer.Int(0, expected.Count - 1);
                        var moved = expected[index];
                        expected.RemoveAt(index);
                        expected.Insert(destination, moved);
                        source.Move(index, destination);
                        break;
                    case 5:
                        index = randomizer.Int(0, expected.Count - 1);
                        expected[index].Age = randomizer.Int(1, 100);
                        source.Refresh(index);
                        break;
                    case 6:
                        index = randomizer.Int(0, expected.Count - 1);
                        var count = randomizer.Int(1, expected.Count - index);
                        expected.RemoveRange(index, count);
                        source.Edit(items => items.RemoveRange(index, count));
                        break;
                    case 7:
                        expected.Clear();
                        source.Clear();
                        break;
                }

                await Assert.That(results.Error).IsNull();
                await Assert.That(results.RecordedValues[^1]).IsEqualTo(expected.Sum(person => person.Age));
            }

            source.Complete();
            await Assert.That(results.HasCompleted).IsTrue();
        }
    }
}
