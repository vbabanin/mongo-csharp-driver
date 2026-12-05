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
using System.Collections.Concurrent;
using System.Collections.Generic;

namespace MongoDB.Driver.Telemetry
{
    /// <summary>
    /// The store for the registered feature handles. The register call is the
    /// only writer. The add happens once per label and is cold. The store
    /// never clears the handles. The sampler reads the store once per window.
    /// </summary>
    internal static class FeatureLabelStore
    {
        private static readonly ConcurrentDictionary<FeatureHandle, byte> __handles = new ConcurrentDictionary<FeatureHandle, byte>();

        /// <summary>
        /// Adds one handle. This is the only write path of the store.
        /// </summary>
        internal static void Add(FeatureHandle handle)
        {
            try
            {
                __handles.TryAdd(handle, 0);
            }
            catch
            {
                // A broken store must not break the register call.
            }
        }

        /// <summary>
        /// Collects the labels of the latched handles. The caller dedups by
        /// label. The store never clears the latches. The labels resend
        /// always.
        /// </summary>
        internal static void CollectUsedLabels(HashSet<string> labels)
        {
            foreach (var handle in __handles.Keys)
            {
                if (handle.IsUsed)
                {
                    labels.Add(handle.Label);
                }
            }
        }

        // The test hook below changes private state. Test code only uses it.

        internal static void ResetForTest()
        {
            foreach (var handle in __handles.Keys)
            {
                handle.ResetForTest();
            }
        }
    }
}
