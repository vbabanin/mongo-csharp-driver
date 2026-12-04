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
using System.Threading;

namespace MongoDB.Driver.Telemetry
{
    /// <summary>
    /// A global store for the api usage counters of the POC.
    /// The store holds one long per counter. The store never throws.
    /// </summary>
    internal static class ApiUsageCounters
    {
        internal enum CounterKey
        {
            QueryBuilders = 0,
            QueryLinq = 1,
            QueryFluent = 2,
            QueryRaw = 3,
            BulkWriteClient = 4,
            BulkWriteCollection = 5,
            KeyCount = 6
        }

        internal const string EnabledEnvironmentVariable = "MONGODB_TELEMETRY_POC_ENABLED";
        internal const string IntervalEnvironmentVariable = "MONGODB_TELEMETRY_POC_INTERVAL_MS";

        private static long[] __counters;
        private static volatile bool __enabled;

        static ApiUsageCounters()
        {
            __counters = new long[(int)CounterKey.KeyCount];
            __enabled = ReadEnabledFromEnvironment();
        }

        /// <summary>
        /// Increments one counter. This method never throws and never allocates.
        /// </summary>
        internal static void Increment(CounterKey key)
        {
            if (!__enabled)
            {
                return;
            }

            try
            {
                Interlocked.Increment(ref __counters[(int)key]);
            }
            catch
            {
                // A broken counter must not break the instrumented api.
            }

            ApiUsageSampler.EnsureStarted();
        }

        /// <summary>
        /// Drains all counters and resets them. The result holds the delta
        /// of each counter since the previous drain.
        /// </summary>
        internal static long[] DrainAndReset()
        {
            var deltas = new long[(int)CounterKey.KeyCount];
            var counters = __counters;
            if (counters != null)
            {
                for (var i = 0; i < counters.Length; i++)
                {
                    deltas[i] = Interlocked.Exchange(ref counters[i], 0);
                }
            }

            return deltas;
        }

        internal static bool Enabled => __enabled;

        private static bool ReadEnabledFromEnvironment()
        {
            var value = Environment.GetEnvironmentVariable(EnabledEnvironmentVariable);
            if (value != null && value.Equals("false", StringComparison.OrdinalIgnoreCase))
            {
                return false;
            }

            return true;
        }

        // The test hooks below change private state. Test code only uses them.

        internal static void ReloadConfigurationForTest()
        {
            __enabled = ReadEnabledFromEnvironment();
        }

        internal static void ResetForTest()
        {
            __counters = new long[(int)CounterKey.KeyCount];
            __enabled = true;
        }

        internal static void BreakCountersForTest()
        {
            __counters = null;
        }
    }
}
