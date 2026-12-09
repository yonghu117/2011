using System;
using System.Threading;
using System.Threading.Tasks;
#if UNITY_WEBGL && !UNITY_EDITOR
using UnityEngine;
#endif

namespace Cysj.Online
{
    /// <summary>Unifies async delay, timeout, and completion-signal semantics across Unity runtimes.</summary>
    internal static class UnityAsync
    {
        /// <summary>Creates a completion signal suited to the continuation support of the current runtime.</summary>
        internal static TaskCompletionSource<T> NewCompletionSource<T>()
        {
#if UNITY_WEBGL && !UNITY_EDITOR
            return new TaskCompletionSource<T>();
#else
            return new TaskCompletionSource<T>(TaskCreationOptions.RunContinuationsAsynchronously);
#endif
        }

        /// <summary>Waits for the given duration; on WebGL the wait is driven by the Unity frame loop.</summary>
        internal static Task Delay(int milliseconds, CancellationToken cancellationToken = default)
        {
#if UNITY_WEBGL && !UNITY_EDITOR
            return DelayByFrameAsync(TimeSpan.FromMilliseconds(milliseconds), cancellationToken);
#else
            return Task.Delay(milliseconds, cancellationToken);
#endif
        }

        /// <summary>Waits until the task completes or the timeout elapses; returns whether the task completed first.</summary>
        internal static async Task<bool> TryWaitAsync(Task task, TimeSpan timeout, CancellationToken cancellationToken = default, Task signal = null)
        {
            if (task == null) throw new ArgumentNullException(nameof(task));
#if UNITY_WEBGL && !UNITY_EDITOR
            // Authentication has its own deadline and cancellation; preserve the later request timeout budget.
            var deadline = timeout == Timeout.InfiniteTimeSpan
                ? double.PositiveInfinity
                : Time.realtimeSinceStartupAsDouble + Math.Max(0, timeout.TotalSeconds);
            while (!task.IsCompleted && !(signal?.IsCompleted ?? false))
            {
                cancellationToken.ThrowIfCancellationRequested();
                if (Time.realtimeSinceStartupAsDouble >= deadline) return false;
                await Task.Yield();
            }
            return true;
#else
            var delay = Task.Delay(timeout, cancellationToken);
            var completed = await Task.WhenAny(task, signal ?? task, delay);
            if (completed == task || completed == signal) return true;
            await delay;
            return false;
#endif
        }

        /// <summary>Waits for the task within a bounded time; throws the caller-supplied exception on timeout.</summary>
        internal static async Task WaitAsync(
            Task task,
            TimeSpan timeout,
            Func<Exception> timeoutException,
            CancellationToken cancellationToken = default)
        {
            if (!await TryWaitAsync(task, timeout, cancellationToken)) throw timeoutException();
            await task;
        }

        /// <summary>Waits for the task result within a bounded time; throws the caller-supplied exception on timeout.</summary>
        internal static async Task<T> WaitAsync<T>(
            Task<T> task,
            TimeSpan timeout,
            Func<Exception> timeoutException,
            CancellationToken cancellationToken = default)
        {
            if (!await TryWaitAsync(task, timeout, cancellationToken)) throw timeoutException();
            return await task;
        }

#if UNITY_WEBGL && !UNITY_EDITOR
        /// <summary>Waits frame by frame on a real-time wall clock that does not rely on thread-pool timers.</summary>
        private static async Task DelayByFrameAsync(TimeSpan delay, CancellationToken cancellationToken)
        {
            var deadline = Time.realtimeSinceStartupAsDouble + Math.Max(0, delay.TotalSeconds);
            while (Time.realtimeSinceStartupAsDouble < deadline)
            {
                cancellationToken.ThrowIfCancellationRequested();
                await Task.Yield();
            }
            cancellationToken.ThrowIfCancellationRequested();
        }
#endif
    }
}
