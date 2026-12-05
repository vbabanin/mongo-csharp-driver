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
using System.Linq;
using System.Threading;
using System.Threading.Tasks;
using MongoDB.Bson;
using MongoDB.Driver;
using MongoDB.Driver.GridFS;

namespace InstrumentationPocDemo
{
    /// <summary>
    /// The demo of the instrumentation poc. The demo runs one workload round
    /// every 500 ms. The sampler logs one json line every 2 s.
    /// </summary>
    public static class Program
    {
        private const int RoundIntervalMs = 500;
        private const int SamplerIntervalMs = 2000;
        private const string DemoDatabaseName = "poc-instrumentation-demo";
        private const string DemoCollectionName = "poc-instrumentation";

        public static void Main()
        {
            SetSamplerInterval();
            var uri = ReadUri();

            Console.WriteLine($"[instrumentation-poc] connected: {uri}, interval: {SamplerIntervalMs}ms");
            Console.WriteLine("[instrumentation-poc] workload: 3 builder, 2 raw, 1 linq, 1 bulk per 500ms; fluent every 2nd round; client bulk every 8th round");
            Console.WriteLine("[instrumentation-poc] labels: one gridfs upload, one convTxn, one coreTxn at start; latched labels resend in every line");

            using var stopSignal = new CancellationTokenSource();
            Console.CancelKeyPress += (_, eventArgs) =>
            {
                eventArgs.Cancel = true;
                stopSignal.Cancel();
            };

            Run(uri, stopSignal.Token);
            Console.WriteLine("[instrumentation-poc] stopped");
        }

        private static void Run(string uri, CancellationToken cancellationToken)
        {
            var client = new MongoClient(uri);
            var database = client.GetDatabase(DemoDatabaseName);
            var collection = database.GetCollection<Person>(DemoCollectionName);

            RunLabelProbes(database);

            var round = 0;
            while (!cancellationToken.IsCancellationRequested)
            {
                round++;
                RunRound(collection, client, round);
                Sleep(cancellationToken);
            }
        }

        private static void RunRound(IMongoCollection<Person> collection, IMongoClient client, int round)
        {
            // Three builder queries. Each query construction increments queryBuilders.
            for (var i = 0; i < 3; i++)
            {
                collection.FindSync(Builders<Person>.Filter.Eq(p => p.Name, "poc")).ToList();
            }

            // Two raw queries. A raw BsonDocument filter increments queryRaw.
            for (var i = 0; i < 2; i++)
            {
                collection.FindSync(new BsonDocument("Name", "poc")).ToList();
            }

            // One linq query. The execute call increments queryLinq.
            collection.AsQueryable().Count(p => p.Name == "poc");

            // One collection-level bulk write increments bulkWriteCollection.
            var models = new[] { new InsertOneModel<Person>(new Person { Name = "poc" }) };
            collection.BulkWrite(models);

            // One fluent chain starts every second round. The chain entry
            // increments queryFluent.
            if (round % 2 == 0)
            {
                collection.Aggregate().Match(p => p.Name == "poc").ToList();
            }

            // One client-level bulk write starts every eighth round. The client
            // entry increments bulkWriteClient.
            if (round % 8 == 0)
            {
                var clientModels = new[] { new BulkWriteInsertOneModel<Person>($"{DemoDatabaseName}.{DemoCollectionName}", new Person { Name = "poc" }) };
                client.BulkWriteAsync(clientModels).GetAwaiter().GetResult();
            }

            // The legacy bulk tier does not exist in this driver version.
        }

        private static void RunLabelProbes(IMongoDatabase database)
        {
            // One gridfs upload latches the gridfs label. Bucket creation
            // does not latch.
            var bucket = new GridFSBucket<object>(database);
            bucket.UploadFromBytesAsync("poc-demo", "poc-demo.txt", new byte[] { 1, 2, 3 }).GetAwaiter().GetResult();

            // One convenient transaction latches convTxn. One core
            // transaction latches coreTxn. The probes may fail on a
            // standalone mongod. The latch fires before any server
            // interaction.
            using var session = database.Client.StartSession();
            try
            {
                session.WithTransactionAsync((s, token) =>
                {
                    s.Client.GetDatabase(DemoDatabaseName).GetCollection<Person>(DemoCollectionName).InsertOneAsync(new Person { Name = "poc-txn" }, cancellationToken: token);
                    return Task.FromResult(1);
                }).GetAwaiter().GetResult();
            }
            catch
            {
                // The standalone mongod rejects the transaction.
            }

            using var coreSession = database.Client.StartSession();
            try
            {
                coreSession.StartTransaction();
                coreSession.AbortTransaction();
            }
            catch
            {
                // The standalone mongod rejects the transaction.
            }
        }

        private static void SetSamplerInterval()
        {
            // The demo hardcodes a 2 s interval. The operator can override it
            // with the interval environment variable.
            if (Environment.GetEnvironmentVariable("MONGODB_TELEMETRY_POC_INTERVAL_MS") == null)
            {
                Environment.SetEnvironmentVariable("MONGODB_TELEMETRY_POC_INTERVAL_MS", SamplerIntervalMs.ToString());
            }
        }

        private static string ReadUri()
        {
            return Environment.GetEnvironmentVariable("MONGODB_TELEMETRY_POC_URI") ?? "mongodb://localhost:27017";
        }

        private static void Sleep(CancellationToken cancellationToken)
        {
            try
            {
                Task.Delay(RoundIntervalMs, cancellationToken).Wait(cancellationToken);
            }
            catch (AggregateException)
            {
                // The stop signal ended the wait early.
            }
            catch (OperationCanceledException)
            {
                // The stop signal ended the wait early.
            }
        }

        public class Person
        {
            public ObjectId Id { get; set; }
            public string Name { get; set; }
        }
    }
}
