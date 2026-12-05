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
    /// A handle for one feature label. The handle latches on the first use.
    /// After the first use every later call is one cheap read. The handle
    /// never touches the label store on any use path.
    /// </summary>
    public sealed class FeatureHandle
    {
        // The used flag. 0 means not used. 1 means used.
        private long __used;
        private readonly string _label;

        internal FeatureHandle(string label)
        {
            _label = label;
        }

        /// <summary>
        /// Gets the label of this handle.
        /// </summary>
        internal string Label => _label;

        /// <summary>
        /// Gets a value that shows whether this handle latched.
        /// </summary>
        internal bool IsUsed => Volatile.Read(ref __used) == 1;

        /// <summary>
        /// Latches this handle on the first use. This method never throws
        /// and never allocates.
        /// </summary>
        public void Used()
        {
            // After the first use this is one cheap volatile read.
            if (Volatile.Read(ref __used) == 1)
            {
                return;
            }

            try
            {
                Interlocked.Exchange(ref __used, 1);
            }
            catch
            {
                // A broken handle must not break the caller.
                return;
            }

            ApiUsageSampler.EnsureStarted();
        }

        // The test hook below changes private state. Test code only uses it.

        internal void ResetForTest()
        {
            Volatile.Write(ref __used, 0);
        }
    }

    /// <summary>
    /// The public registration path of the driver telemetry. This is the
    /// whole public surface for feature labels. The driver itself uses this
    /// path like any framework.
    /// </summary>
    public static class DriverInformation
    {
        /// <summary>
        /// Registers one feature label. The caller caches the returned handle
        /// and calls <see cref="FeatureHandle.Used"/> at the first real use.
        /// Registration alone never counts as use.
        /// </summary>
        /// <param name="label">The feature label.</param>
        /// <returns>The handle for the label.</returns>
        public static FeatureHandle Register(string label)
        {
            var handle = new FeatureHandle(label);
            FeatureLabelStore.Add(handle);
            return handle;
        }
    }
}
