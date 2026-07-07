// Copyright 2026 The dcSCTP Authors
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

package com.github.auties00.sctp.jfr;

import jdk.jfr.Category;
import jdk.jfr.Description;
import jdk.jfr.Event;
import jdk.jfr.Label;
import jdk.jfr.Name;

/**
 * JFR event emitted when the association state machine transitions between states of
 * <a href="https://datatracker.ietf.org/doc/html/rfc9260#section-4">RFC 9260, section 4</a>.
 *
 * <p>Emitters must guard with {@link #enabled()} and construct the event object only when it
 * returns true, so that the disabled cost is a single static check and no allocation.
 */
@Name("sctp.AssociationState")
@Label("SCTP Association State Transition")
@Description("The association state machine transitioned to a new state")
@Category("SCTP")
public final class AssociationStateEvent extends Event {
    /**
     * A never-committed instance used only for the static {@link #enabled()} check: JFR keeps the
     * enabled state in per-class metadata, so any instance answers for the whole event type.
     */
    private static final AssociationStateEvent PROBE = new AssociationStateEvent();

    /**
     * The state the association transitioned from, e.g. {@code CookieWait}.
     */
    @Label("From")
    public String from;

    /**
     * The state the association transitioned to, e.g. {@code Established}.
     */
    @Label("To")
    public String to;

    /**
     * Returns whether this event type is enabled by at least one running recording.
     *
     * @return true if the event should be constructed and committed
     */
    public static boolean enabled() {
        return PROBE.isEnabled();
    }
}
