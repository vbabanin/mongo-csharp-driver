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
using System.IO;
using System.Linq;
using System.Threading;
using System.Threading.Tasks;
using FluentAssertions;
using MongoDB.Bson;
using MongoDB.Driver.Telemetry;
using Xunit;

namespace MongoDB.Driver.Tests.Telemetry
{
    public class ApiUsageTelemetryTests : IDisposable
    {
        public ApiUsageTelemetryTests()
        {
            ResetState();
        }

        public void Dispose()
        {
            ResetState();
        }

        [Fact]
        public void Increment_from_16_threads_gives_the_exact_total()
        {
            const int threadCount = 16;
            const int incrementsPerThread = 1000;

            Parallel.For(0, threadCount, _ =>
            {
                for (var i = 0; i < incrementsPerThread; i++)
                {
                    ApiUsageCounters.Increment(ApiUsageCounters.CounterKey.QueryBuilders);
                }
            });

            var deltas = ApiUsageCounters.DrainAndReset();
            deltas[(int)ApiUsageCounters.CounterKey.QueryBuilders].Should().Be(threadCount * incrementsPerThread);
        }

        [Fact]
        public void Drain_gives_the_exact_delta_and_resets_the_counters()
        {
            ApiUsageCounters.Increment(ApiUsageCounters.CounterKey.QueryBuilders);
            ApiUsageCounters.Increment(ApiUsageCounters.CounterKey.QueryBuilders);
            ApiUsageCounters.Increment(ApiUsageCounters.CounterKey.QueryRaw);

            var firstDrain = ApiUsageCounters.DrainAndReset();
            firstDrain[(int)ApiUsageCounters.CounterKey.QueryBuilders].Should().Be(2);
            firstDrain[(int)ApiUsageCounters.CounterKey.QueryRaw].Should().Be(1);

            var secondDrain = ApiUsageCounters.DrainAndReset();
            secondDrain.Should().OnlyContain(value => value == 0);
        }

        [Fact]
        public void BuildLine_omits_a_counter_with_delta_zero()
        {
            var deltas = new long[(int)ApiUsageCounters.CounterKey.KeyCount];
            deltas[(int)ApiUsageCounters.CounterKey.QueryLinq] = 3;
            deltas[(int)ApiUsageCounters.CounterKey.QueryRaw] = 0;

            var line = ApiUsageSampler.BuildLine(deltas, intervalMs: 1000);

            line.Should().Contain("\"queryLinq\":3");
            line.Should().NotContain("queryRaw");
            line.Should().NotContain("queryBuilders");
        }

        [Fact]
        public void Kill_switch_makes_the_instrumentation_a_no_op()
        {
            try
            {
                Environment.SetEnvironmentVariable(ApiUsageCounters.EnabledEnvironmentVariable, "false");
                ApiUsageCounters.ReloadConfigurationForTest();

                var filter = Builders<Person>.Filter.Eq(p => p.Name, "a");
                ApiUsageCounters.Increment(ApiUsageCounters.CounterKey.QueryBuilders);

                filter.Should().NotBeNull();
                var deltas = ApiUsageCounters.DrainAndReset();
                deltas.Should().OnlyContain(value => value == 0);
            }
            finally
            {
                Environment.SetEnvironmentVariable(ApiUsageCounters.EnabledEnvironmentVariable, null);
                ApiUsageCounters.ReloadConfigurationForTest();
            }
        }

        [Fact]
        public void Interval_environment_variable_sets_the_interval()
        {
            try
            {
                Environment.SetEnvironmentVariable(ApiUsageCounters.IntervalEnvironmentVariable, "1000");
                ApiUsageSampler.ReadIntervalFromEnvironment().Should().Be(1000);

                Environment.SetEnvironmentVariable(ApiUsageCounters.IntervalEnvironmentVariable, "not-a-number");
                ApiUsageSampler.ReadIntervalFromEnvironment().Should().Be(ApiUsageSampler.DefaultIntervalMs);

                Environment.SetEnvironmentVariable(ApiUsageCounters.IntervalEnvironmentVariable, null);
                ApiUsageSampler.ReadIntervalFromEnvironment().Should().Be(ApiUsageSampler.DefaultIntervalMs);
            }
            finally
            {
                Environment.SetEnvironmentVariable(ApiUsageCounters.IntervalEnvironmentVariable, null);
            }
        }

        [Fact]
        public void A_broken_counter_does_not_break_the_instrumented_api()
        {
            ApiUsageCounters.BreakCountersForTest();

            var filter = Builders<Person>.Filter.Eq(p => p.Name, "a");
            ApiUsageCounters.Increment(ApiUsageCounters.CounterKey.QueryBuilders);

            filter.Should().NotBeNull();
        }

        [Fact]
        public void A_broken_counter_does_not_break_a_find_call()
        {
            var collection = GetTestCollection();
            ApiUsageCounters.BreakCountersForTest();

            var documents = collection.FindSync(new BsonDocument()).ToList();

            documents.Should().NotBeNull();
        }

        [Fact]
        public void Sampler_logs_one_line_per_interval_and_the_line_sums_correctly()
        {
            const int intervalMs = 1000;
            const int workloadCount = 20;
            using var writer = new StringWriter();
            try
            {
                Environment.SetEnvironmentVariable(ApiUsageCounters.IntervalEnvironmentVariable, "1000");
                ApiUsageSampler.Start(intervalMs, writer);

                for (var i = 0; i < workloadCount; i++)
                {
                    ApiUsageCounters.Increment(ApiUsageCounters.CounterKey.QueryBuilders);
                }

                var firstLine = WaitForLine(writer, intervalMs);
                firstLine.Should().NotBeNull();
                firstLine.Should().Contain("\"driver\":\"csharp\"");
                firstLine.Should().Contain("\"intervalMs\":1000");
                SumOfApiUsageValues(firstLine).Should().Be(workloadCount);

                // The sampler drained the counters. No new operations run.
                // The next interval is empty and emits no line.
                Thread.Sleep(intervalMs + 500);
                CountLines(writer).Should().Be(1);
            }
            finally
            {
                Environment.SetEnvironmentVariable(ApiUsageCounters.IntervalEnvironmentVariable, null);
                ApiUsageCounters.DrainAndReset();
            }
        }

        [Fact]
        public void Each_query_paradigm_increments_only_its_own_counter()
        {
            var collection = GetTestCollection();

            // A builder query increments only queryBuilders.
            var builderFilter = Builders<Person>.Filter.Eq(p => p.Name, "a");
            collection.FindSync(builderFilter).ToList();
            AssertSingleDelta(ApiUsageCounters.CounterKey.QueryBuilders);

            // A linq query increments only queryLinq. The queryable alone
            // does not count. Only the execute call counts.
            var queryable = collection.AsQueryable();
            AssertAllDeltasAreZero();
            queryable.Where(p => p.Name == "a").ToList();
            AssertSingleDelta(ApiUsageCounters.CounterKey.QueryLinq);

            // A fluent chain increments only queryFluent.
            collection.Aggregate().Match(p => p.Name == "a").ToList();
            AssertSingleDelta(ApiUsageCounters.CounterKey.QueryFluent);

            // A raw BsonDocument query increments only queryRaw.
            collection.FindSync(new BsonDocument("Name", "a")).ToList();
            AssertSingleDelta(ApiUsageCounters.CounterKey.QueryRaw);
        }

        [Fact]
        public void A_bulk_write_increments_only_the_matching_bulk_counter()
        {
            var collection = GetTestCollection();

            var models = new[] { new InsertOneModel<Person>(new Person { Name = "a" }) };
            collection.BulkWriteAsync(models).Wait();
            AssertSingleDelta(ApiUsageCounters.CounterKey.BulkWriteCollection);

            var clientModels = new[] { new BulkWriteInsertOneModel<Person>("poc-instrumentation-tests.poc-instrumentation", new Person { Name = "a" }) };
            DriverTestConfiguration.Client.BulkWriteAsync(clientModels).Wait();
            AssertSingleDelta(ApiUsageCounters.CounterKey.BulkWriteClient);
        }

        private static void ResetState()
        {
            ApiUsageSampler.Stop();
            ApiUsageCounters.ResetForTest();
            Environment.SetEnvironmentVariable(ApiUsageCounters.EnabledEnvironmentVariable, null);
            Environment.SetEnvironmentVariable(ApiUsageCounters.IntervalEnvironmentVariable, null);
            ApiUsageCounters.ReloadConfigurationForTest();
        }

        private static IMongoCollection<Person> GetTestCollection()
        {
            var client = DriverTestConfiguration.Client;
            var database = client.GetDatabase("poc-instrumentation-tests");
            return database.GetCollection<Person>("poc-instrumentation");
        }

        private static void AssertSingleDelta(ApiUsageCounters.CounterKey key)
        {
            var deltas = ApiUsageCounters.DrainAndReset();
            for (var i = 0; i < deltas.Length; i++)
            {
                var expected = i == (int)key ? 1L : 0L;
                deltas[i].Should().Be(expected, $"counter {(ApiUsageCounters.CounterKey)i} must hold {expected}");
            }
        }

        private static void AssertAllDeltasAreZero()
        {
            var deltas = ApiUsageCounters.DrainAndReset();
            deltas.Should().OnlyContain(value => value == 0);
        }

        private static string WaitForLine(StringWriter writer, int intervalMs)
        {
            var deadline = DateTime.UtcNow.AddMilliseconds(intervalMs * 2 + 1000);
            while (DateTime.UtcNow < deadline)
            {
                var line = ReadLines(writer).FirstOrDefault();
                if (line != null)
                {
                    return line;
                }

                Thread.Sleep(100);
            }

            return null;
        }

        private static int CountLines(StringWriter writer) => ReadLines(writer).Count();

        private static List<string> ReadLines(StringWriter writer)
        {
            lock (writer)
            {
                return writer.ToString().Split(new[] { '\n' }, StringSplitOptions.RemoveEmptyEntries).ToList();
            }
        }

        private static int SumOfApiUsageValues(string line)
        {
            var start = line.IndexOf("\"apiUsage\":{", StringComparison.Ordinal) + "\"apiUsage\":".Length + 1;
            var end = line.LastIndexOf('}', line.Length - 2);
            var usageBody = line.Substring(start, end - start);
            if (usageBody.Length == 0)
            {
                return 0;
            }

            return usageBody.Split(',')
                .Select(part => int.Parse(part.Substring(part.IndexOf(':') + 1)))
                .Sum();
        }

        public class Person
        {
            public ObjectId Id { get; set; }
            public string Name { get; set; }
        }
    }
}
