/*
 * (c) Copyright 2026 Palantir Technologies Inc. All rights reserved.
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package com.palantir.callcontext;

import com.google.errorprone.annotations.MustBeClosed;
import java.util.Optional;

/**
 * Thread-safe, request-scoped retry exhaustion state carried in {@link CallContext}.
 * <p>
 * Servers bind a fresh {@code RetryContext} on request entry via {@link #attach()}, and outbound clients record
 * retry exhaustion into it so the server can observe exhaustion even if application code catches or rewraps
 * downstream exceptions.
 */
public final class RetryContext {

    private static final CallContext.Key<RetryContext> KEY = CallContext.Key.create("retry-context");
    private static final RetryContext SUPPRESSED = new RetryContext();

    // Monotonic false -> true transition; volatile guarantees cross-thread visibility without an extra wrapper object.
    private volatile boolean retriesExhausted;

    private RetryContext() {}

    /** Creates a fresh retry context with retry exhaustion unset. */
    public static RetryContext create() {
        return new RetryContext();
    }

    /**
     * Returns the {@link RetryContext} bound in the current {@link CallContext}, or empty if none is bound or it
     * has been suppressed by {@link #withoutRetryContext()}.
     */
    public static Optional<RetryContext> current() {
        RetryContext context = CallContext.current().get(KEY);
        if (context == null || context == SUPPRESSED) {
            return Optional.empty();
        }
        return Optional.of(context);
    }

    /**
     * Opens a scope that hides any active {@link RetryContext} on the current thread until closed, so detached or
     * background work does not record into the enclosing request's retry state.
     */
    @MustBeClosed
    public static CallContextScope withoutRetryContext() {
        return CallContext.current().with(KEY, SUPPRESSED).attach();
    }

    /**
     * Opens a scope that binds this {@link RetryContext} in the current {@link CallContext} until closed.
     */
    @MustBeClosed
    public CallContextScope attach() {
        return CallContext.current().with(KEY, this).attach();
    }

    /** Records that a downstream call exhausted its retries or reported upstream retry exhaustion. */
    public void recordRetriesExhausted() {
        retriesExhausted = true;
    }

    /** Returns whether any downstream call in this context reported or reached retry exhaustion. */
    public boolean isRetriesExhausted() {
        return retriesExhausted;
    }
}
