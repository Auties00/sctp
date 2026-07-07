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

package com.github.auties00.sctp.timer;

/**
 * The backoff algorithm a {@link BackoffTimer} uses to compute the duration until the next expiry when
 * the timer is restarted after having expired.
 */
public enum BackoffAlgorithm {
    /**
     * The duration until the next expiry is always the timer's base duration.
     */
    FIXED,

    /**
     * The duration until the next expiry doubles on every expiry: the base duration multiplied by
     * two to the power of the number of restarts so far (the exponent is capped at 2^10, and the
     * resulting duration is capped at the timer's maximum backoff duration).
     */
    EXPONENTIAL
}
