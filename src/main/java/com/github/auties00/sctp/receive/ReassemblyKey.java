// Copyright 2025 The dcSCTP Authors
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     https://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package com.github.auties00.sctp.receive;

/**
 * Defines the ordering and adjacency of fragments.
 *
 * <p>Implementations are expected to be immutable values with a total order; the order is
 * typically serial number arithmetic, so it is formally non-transitive across the whole sequence
 * space and sound only while live keys stay within half of it.
 *
 * @param <K> the implementing key type itself
 */
interface ReassemblyKey<K extends ReassemblyKey<K>> extends Comparable<K> {
    /**
     * Returns the key that would represent the successor (next following) fragment within this
     * message.
     *
     * @return the successor key
     */
    K next();
}
