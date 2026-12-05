/* Copyright 2010-present MongoDB Inc.
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 * http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

using System;
using System.Collections.Generic;
using System.Globalization;
using System.IO;
using System.Text;
using System.Threading;

namespace MongoDB.Driver.Telemetry
{
    /// <summary>
    /// A background sampler for the api usage counters of the POC.
    /// The sampler drains the counters on an interval. The sampler writes
    /// one json line per non-empty interval to the output writer.
    /// </summary>
    internal static class ApiUsageSampler
    {
        internal const int DefaultIntervalMs = 3600000;

        private static readonly object __sampleLock = new object();
        private static long __startGate;
        private static Timer __timer;
        private static int __intervalMs = ReadIntervalFromEnvironment();
        private static TextWriter __output = Console.Out;

        /// <summary>
        /// Starts the sampler once. The first instrumented call runs this method.
        /// This method never throws and never allocates.
        /// </summary>
        internal static void EnsureStarted()
        {
            if (__timer != null)
            {
                return;
            }

            if (!ApiUsageCounters.Enabled)
            {
                return;
            }

            if (Interlocked.CompareExchange(ref __startGate, 1, 0) != 0)
            {
                return;
            }

            Start(__intervalMs, __output);
        }

        /// <summary>
        /// Starts the sampler with an explicit interval and output writer.
        /// The demo and the tests use this method.
        /// </summary>
        internal static void Start(int intervalMs, TextWriter output)
        {
            __output = output;
            __intervalMs = intervalMs;
            var oldTimer = Interlocked.Exchange(ref __timer, new Timer(Sample, null, intervalMs, intervalMs));
            if (oldTimer != null)
            {
                oldTimer.Dispose();
            }
        }

        internal static void Stop()
        {
            var oldTimer = Interlocked.Exchange(ref __timer, null);
            if (oldTimer != null)
            {
                oldTimer.Dispose();
            }

            Interlocked.Exchange(ref __startGate, 0);
        }

        internal static string BuildLine(long[] deltas, int intervalMs, HashSet<string> labels = null)
        {
            var timestamp = DateTime.UtcNow.ToString("yyyy-MM-dd'T'HH:mm:ss'Z'", CultureInfo.InvariantCulture);
            var builder = new StringBuilder();
            builder.Append("{\"driver\":\"csharp\",\"ts\":\"").Append(timestamp)
                .Append("\",\"intervalMs\":").Append(intervalMs.ToString(CultureInfo.InvariantCulture))
                .Append(",\"apiUsage\":{");
            var separator = "";
            for (var i = 0; i < deltas.Length && i < (int)ApiUsageCounters.CounterKey.KeyCount; i++)
            {
                if (deltas[i] == 0)
                {
                    continue;
                }

                builder.Append(separator)
                    .Append('"').Append(GetKeyName(i)).Append("\":")
                    .Append(deltas[i].ToString(CultureInfo.InvariantCulture));
                separator = ",";
            }

            builder.Append('}');
            if (labels != null && labels.Count > 0)
            {
                // The feature labels are boolean. A latched label resends
                // always. The emitter dedups by label.
                builder.Append(",\"features\":{");
                separator = "";
                foreach (var label in labels)
                {
                    builder.Append(separator).Append('"').Append(label).Append("\":true");
                    separator = ",";
                }

                builder.Append('}');
            }

            builder.Append('}');
            return builder.ToString();
        }

        private static void Sample(object state)
        {
            try
            {
                if (!Monitor.TryEnter(__sampleLock))
                {
                    // The previous sample still runs. Skip this tick.
                    return;
                }

                try
                {
                    var deltas = ApiUsageCounters.DrainAndReset();
                    var labels = new HashSet<string>();
                    FeatureLabelStore.CollectUsedLabels(labels);
                    if (IsAllZero(deltas) && labels.Count == 0)
                    {
                        // An empty interval emits no line. A latched label
                        // resends always, so a latched label is not empty.
                        return;
                    }

                    __output.WriteLine(BuildLine(deltas, __intervalMs, labels));
                }
                finally
                {
                    Monitor.Exit(__sampleLock);
                }
            }
            catch
            {
                // A broken sampler must not break the process.
            }
        }

        private static bool IsAllZero(IReadOnlyList<long> deltas)
        {
            for (var i = 0; i < deltas.Count; i++)
            {
                if (deltas[i] != 0)
                {
                    return false;
                }
            }

            return true;
        }

        private static string GetKeyName(int index)
        {
            switch ((ApiUsageCounters.CounterKey)index)
            {
                case ApiUsageCounters.CounterKey.QueryBuilders: return "queryBuilders";
                case ApiUsageCounters.CounterKey.QueryLinq: return "queryLinq";
                case ApiUsageCounters.CounterKey.QueryFluent: return "queryFluent";
                case ApiUsageCounters.CounterKey.QueryRaw: return "queryRaw";
                case ApiUsageCounters.CounterKey.BulkWriteClient: return "bulkWriteClient";
                case ApiUsageCounters.CounterKey.BulkWriteCollection: return "bulkWriteCollection";
                default: return "unknown";
            }
        }

        internal static int ReadIntervalFromEnvironment()
        {
            var value = Environment.GetEnvironmentVariable(ApiUsageCounters.IntervalEnvironmentVariable);
            if (int.TryParse(value, NumberStyles.Integer, CultureInfo.InvariantCulture, out var intervalMs) && intervalMs > 0)
            {
                return intervalMs;
            }

            return DefaultIntervalMs;
        }
    }
}
