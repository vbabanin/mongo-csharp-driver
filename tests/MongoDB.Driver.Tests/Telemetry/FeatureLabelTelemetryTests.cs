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
using MongoDB.Driver;
using MongoDB.Driver.Encryption;
using MongoDB.Driver.GridFS;
using MongoDB.Driver.Telemetry;
using Xunit;

namespace MongoDB.Driver.Tests.Telemetry
{
    public class FeatureLabelTelemetryTests : IDisposable
    {
        private const int IntervalMs = 1000;

        public FeatureLabelTelemetryTests()
        {
            ResetState();
        }

        public void Dispose()
        {
            ResetState();
        }

        [Fact]
        public void Register_alone_never_latches_and_emits_no_line()
        {
            DriverInformation.Register("label-alone");

            var lines = SampleForOneInterval();
            lines.Should().BeEmpty();
        }

        [Fact]
        public void Used_latches_once_and_the_label_resends_always()
        {
            var handle = DriverInformation.Register("label-resend");
            handle.Used();

            var lines = SampleForOneInterval();
            lines.Should().HaveCount(1);
            lines[0].Should().Contain("\"features\":{\"label-resend\":true}");

            // No new operations run. The label still resends in every line.
            var resendLines = SampleForOneInterval();
            resendLines.Should().HaveCount(1);
            resendLines[0].Should().Contain("\"features\":{\"label-resend\":true}");
        }

        [Fact]
        public void The_emitter_dedups_by_label()
        {
            var first = DriverInformation.Register("label-dedup");
            var second = DriverInformation.Register("label-dedup");
            first.Used();
            second.Used();

            var lines = SampleForOneInterval();
            lines.Should().HaveCount(1);
            lines[0].CountOccurrence("label-dedup").Should().Be(1);
        }

        [Fact]
        public void Bucket_creation_does_not_latch_and_the_first_operation_latches()
        {
            var bucket = new GridFSBucket<object>(GetTestDatabase());

            var linesBeforeOperation = SampleForOneInterval();
            linesBeforeOperation.Should().BeEmpty();

            var fileId = $"label-{Guid.NewGuid()}";
            bucket.UploadFromBytesAsync(fileId, "file", new byte[] { 1, 2, 3 }).GetAwaiter().GetResult();

            var linesAfterOperation = SampleForOneInterval();
            linesAfterOperation.Should().HaveCount(1);
            linesAfterOperation[0].Should().Contain("\"gridfs\":true");
        }

        [Fact]
        public void A_watch_call_latches_the_change_stream_label()
        {
            var database = GetTestDatabase();

            try
            {
                database.Watch(new EmptyPipelineDefinition<ChangeStreamDocument<BsonDocument>>());
            }
            catch
            {
                // The watch call may fail on a standalone mongod. The latch
                // fires before any server interaction.
            }

            var lines = SampleForOneInterval();
            lines.Should().HaveCount(1);
            lines[0].Should().Contain("\"changeStreams\":true");
        }

        [Fact]
        public void An_explicit_encrypt_call_latches_the_csfle_label()
        {
            var clientEncryption = CreateClientEncryption();

            try
            {
                clientEncryption.Encrypt(new BsonString("value"), new EncryptOptions("AEAD_AES_256_CBC_HMAC_SHA_512-Deterministic", keyId: Guid.NewGuid()));
            }
            catch
            {
                // The encrypt call may fail without a key vault. The latch
                // fires before any key lookup.
            }

            var lines = SampleForOneInterval();
            lines.Should().HaveCount(1);
            lines[0].Should().Contain("\"csfle\":true");
        }

        [Fact]
        public void WithTransactionAsync_latches_convTxn_and_not_coreTxn()
        {
            using var session = GetTestClient().StartSession();

            try
            {
                session.WithTransactionAsync((s, token) => Task.FromResult(1), cancellationToken: CancellationToken.None).GetAwaiter().GetResult();
            }
            catch
            {
                // The transaction may fail on a standalone mongod. The latch
                // fires at the convenient entry before any server interaction.
            }

            var lines = SampleForOneInterval();
            lines.Should().HaveCount(1);
            lines[0].Should().Contain("\"convTxn\":true");
            lines[0].Should().NotContain("coreTxn");
        }

        [Fact]
        public void WithTransaction_latches_convTxn_and_not_coreTxn()
        {
            using var session = GetTestClient().StartSession();

            try
            {
                session.WithTransaction((s, token) => 1, cancellationToken: CancellationToken.None);
            }
            catch
            {
                // The transaction may fail on a standalone mongod. The latch
                // fires at the convenient entry before any server interaction.
            }

            var lines = SampleForOneInterval();
            lines.Should().HaveCount(1);
            lines[0].Should().Contain("\"convTxn\":true");
            lines[0].Should().NotContain("coreTxn");
        }

        [Fact]
        public void StartTransaction_latches_coreTxn_and_not_convTxn()
        {
            using var session = GetTestClient().StartSession();

            try
            {
                session.StartTransaction();
            }
            catch
            {
                // The start call may fail without a replica set. The latch
                // fires at the core entry before any server interaction.
            }

            var lines = SampleForOneInterval();
            lines.Should().HaveCount(1);
            lines[0].Should().Contain("\"coreTxn\":true");
            lines[0].Should().NotContain("convTxn");
        }

        // helper methods

        private static ClientEncryption CreateClientEncryption()
        {
            var kmsProviders = new Dictionary<string, IReadOnlyDictionary<string, object>>
            {
                ["local"] = new Dictionary<string, object> { ["key"] = new byte[96] }
            };
            var options = new ClientEncryptionOptions(
                keyVaultClient: GetTestClient(),
                keyVaultNamespace: CollectionNamespace.FromFullName("poc-instrumentation-tests.__keyVault"),
                kmsProviders: kmsProviders);
            return new ClientEncryption(options);
        }

        private static IMongoClient GetTestClient() => DriverTestConfiguration.Client;

        private static IMongoDatabase GetTestDatabase()
        {
            var client = DriverTestConfiguration.Client;
            return client.GetDatabase("poc-instrumentation-tests");
        }

        private static void ResetState()
        {
            ApiUsageSampler.Stop();
            ApiUsageCounters.ResetForTest();
            FeatureLabelStore.ResetForTest();
        }

        private static List<string> SampleForOneInterval()
        {
            using var writer = new StringWriter();
            ApiUsageSampler.Start(IntervalMs, writer);
            Thread.Sleep(IntervalMs + 300);
            ApiUsageSampler.Stop();
            return writer.ToString().Split(new[] { '\n' }, StringSplitOptions.RemoveEmptyEntries).ToList();
        }
    }

    internal static class StringOccurrenceExtensions
    {
        public static int CountOccurrence(this string text, string value)
        {
            var count = 0;
            var index = 0;
            while ((index = text.IndexOf(value, index, StringComparison.Ordinal)) >= 0)
            {
                count++;
                index += value.Length;
            }

            return count;
        }
    }
}
