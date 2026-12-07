// Copyright (c) 2011-2025 Roland Pheasant. All rights reserved.
// Roland Pheasant licenses this file to you under the MIT license.
// See the LICENSE file in the project root for full license information.
#if !REACTIVE_SHIM

// Runic (DD-044): deliberately in the root DynamicData namespace so that every source.Concat(...)
// extension call in DynamicData.* code binds here instead of ReactiveUI.Primitives' Concat (see
// ScanExtensions). The System.Reactive flavour keeps Observable.Concat.
namespace DynamicData;

/// <summary>
/// Primitives-flavour replacement for <c>Concat</c> that follows the System.Reactive contract.
/// </summary>
/// <remarks>
/// Since ReactiveUI.Primitives 10.2.0, <c>Concat</c> catches an exception the downstream observer throws from
/// <c>OnNext</c> while the first source delivers and sends it to that observer as <c>OnError</c> (behind a further
/// operator it is lost). <c>SourceCache.Connect()</c> concatenates the initial snapshot with later changes, so a
/// subscriber exception at the snapshot was no longer thrown from <c>Subscribe</c>. Here downstream exceptions
/// propagate to the producer, as with System.Reactive and Primitives 8.4 to 10.1; a source's error is delivered as
/// <c>OnError</c>.
/// </remarks>
internal static class ConcatExtensions
{
    /// <summary>Emits the values of <paramref name="first"/>, then, once it completes, those of <paramref name="second"/>.</summary>
    /// <typeparam name="T">The type of the values.</typeparam>
    /// <param name="first">The first source.</param>
    /// <param name="second">The source subscribed after the first completes.</param>
    /// <returns>The concatenated sequence.</returns>
    public static IObservable<T> Concat<T>(this IObservable<T> first, IObservable<T> second)
    {
        ArgumentNullException.ThrowIfNull(first);
        ArgumentNullException.ThrowIfNull(second);

        return new PairObservable<T>(first, second);
    }

    /// <summary>Subscribes to each inner source in order, each after the previous one completes.</summary>
    /// <typeparam name="T">The type of the values.</typeparam>
    /// <param name="sources">The sources, in order.</param>
    /// <returns>The concatenated sequence.</returns>
    public static IObservable<T> Concat<T>(this IObservable<IObservable<T>> sources)
    {
        ArgumentNullException.ThrowIfNull(sources);

        return new ConcatObservable<T>(sources);
    }

    private sealed class PairObservable<T>(IObservable<T> first, IObservable<T> second) : IObservable<T>
    {
        public IDisposable Subscribe(IObserver<T> observer)
        {
            ArgumentNullException.ThrowIfNull(observer);

            var sink = new ConcatSink<T>(observer);
            sink.OnNext(first);
            sink.OnNext(second);
            sink.OnCompleted();
            return sink;
        }
    }

    private sealed class ConcatObservable<T>(IObservable<IObservable<T>> sources) : IObservable<T>
    {
        public IDisposable Subscribe(IObserver<T> observer)
        {
            ArgumentNullException.ThrowIfNull(observer);

            var sink = new ConcatSink<T>(observer);
            sink.SetOuter(sources.Subscribe(sink));
            return sink;
        }
    }

    /// <summary>
    /// Subscribes the queued sources one at a time. A source that completes while it is being subscribed does not
    /// subscribe the next one recursively: the draining call continues with it.
    /// </summary>
    private sealed class ConcatSink<T>(IObserver<T> downstream) : IObserver<IObservable<T>>, IDisposable
    {
        private readonly IObserver<T> _downstream = downstream;
        private readonly Lock _gate = new();
        private readonly Queue<IObservable<T>> _queue = new();
        private IDisposable? _outer;
        private IDisposable? _inner;
        private bool _innerActive;
        private bool _outerCompleted;
        private bool _draining;
        private volatile bool _stopped;

        public void SetOuter(IDisposable outer)
        {
            if (Interlocked.CompareExchange(ref _outer, outer, null) is not null)
            {
                outer.Dispose();
            }
        }

        public void OnNext(IObservable<T> value)
        {
            lock (_gate)
            {
                if (_stopped)
                {
                    return;
                }

                _queue.Enqueue(value);
            }

            Drain();
        }

        public void OnError(Exception error) => Terminate(error);

        public void OnCompleted()
        {
            lock (_gate)
            {
                _outerCompleted = true;
            }

            Drain();
        }

        public void Dispose()
        {
            _stopped = true;
            Interlocked.Exchange(ref _outer, Disposable.Empty)?.Dispose();
            Interlocked.Exchange(ref _inner, Disposable.Empty)?.Dispose();
        }

        private void InnerCompleted()
        {
            lock (_gate)
            {
                _innerActive = false;
            }

            Drain();
        }

        private void Drain()
        {
            lock (_gate)
            {
                if (_draining)
                {
                    return;
                }

                _draining = true;
            }

            try
            {
                while (true)
                {
                    IObservable<T> next;
                    lock (_gate)
                    {
                        if (_stopped || _innerActive)
                        {
                            return;
                        }

                        if (_queue.Count == 0)
                        {
                            if (!_outerCompleted)
                            {
                                return;
                            }

                            break;
                        }

                        next = _queue.Dequeue();
                        _innerActive = true;
                    }

                    // A downstream exception thrown while the source delivers during Subscribe propagates from here.
                    var subscription = next.Subscribe(new InnerObserver(this));
                    var previous = Interlocked.Exchange(ref _inner, subscription);
                    if (ReferenceEquals(previous, Disposable.Empty) && _stopped)
                    {
                        // Disposed while subscribing.
                        Interlocked.Exchange(ref _inner, Disposable.Empty);
                        subscription.Dispose();
                        return;
                    }

                    previous?.Dispose();
                }
            }
            finally
            {
                lock (_gate)
                {
                    _draining = false;
                }
            }

            Complete();
        }

        private void Complete()
        {
            if (_stopped)
            {
                return;
            }

            _stopped = true;
            try
            {
                _downstream.OnCompleted();
            }
            finally
            {
                Dispose();
            }
        }

        private void Terminate(Exception error)
        {
            if (_stopped)
            {
                return;
            }

            _stopped = true;
            try
            {
                _downstream.OnError(error);
            }
            finally
            {
                Dispose();
            }
        }

        private sealed class InnerObserver(ConcatSink<T> parent) : IObserver<T>
        {
            private bool _done;

            public void OnNext(T value)
            {
                if (_done || parent._stopped)
                {
                    return;
                }

                // Outside any try: a downstream exception propagates to the producer.
                parent._downstream.OnNext(value);
            }

            public void OnError(Exception error)
            {
                if (_done)
                {
                    return;
                }

                _done = true;
                parent.Terminate(error);
            }

            public void OnCompleted()
            {
                if (_done)
                {
                    return;
                }

                _done = true;
                parent.InnerCompleted();
            }
        }
    }
}
#endif
