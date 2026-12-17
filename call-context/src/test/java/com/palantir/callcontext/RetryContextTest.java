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

import static org.assertj.core.api.Assertions.assertThat;

import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

@Timeout(10)
final class RetryContextTest {

    @AfterEach
    void afterEach() {
        assertThat(CallContextScope.currentScope())
                .as("the test left a scope open")
                .isNull();
    }

    @Test
    void current_is_empty_when_unbound() {
        assertThat(RetryContext.current()).isEmpty();
    }

    @Test
    void attach_binds_and_restores_context() {
        RetryContext outer = RetryContext.create();
        RetryContext inner = RetryContext.create();

        try (CallContextScope ignored = outer.attach()) {
            assertThat(RetryContext.current()).containsSame(outer);

            try (CallContextScope ignoredInner = inner.attach()) {
                assertThat(RetryContext.current()).containsSame(inner);
            }

            assertThat(RetryContext.current()).containsSame(outer);
        }

        assertThat(RetryContext.current()).isEmpty();
    }

    @Test
    void without_retry_context_suppresses_current_and_restores_on_close() {
        RetryContext outer = RetryContext.create();
        RetryContext inner = RetryContext.create();

        try (CallContextScope ignored = outer.attach()) {
            assertSuppressedAndRebound(inner);
            assertThat(RetryContext.current()).containsSame(outer);
        }
    }

    private static void assertSuppressedAndRebound(RetryContext inner) {
        try (CallContextScope ignoredSuppressed = RetryContext.withoutRetryContext()) {
            assertThat(RetryContext.current()).isEmpty();

            try (CallContextScope ignoredInner = inner.attach()) {
                assertThat(RetryContext.current()).containsSame(inner);
            }

            assertThat(RetryContext.current()).isEmpty();
        }
    }

    @Test
    void records_exhaustion_idempotently() {
        RetryContext context = RetryContext.create();

        assertThat(context.isRetriesExhausted()).isFalse();

        context.recordRetriesExhausted();
        assertThat(context.isRetriesExhausted()).isTrue();

        context.recordRetriesExhausted();
        assertThat(context.isRetriesExhausted()).isTrue();
    }

    @Test
    void propagates_shared_state_across_wrapped_threads() throws Exception {
        ExecutorService raw = Executors.newSingleThreadExecutor();
        ExecutorService propagating = CallContext.propagating(raw);
        try {
            RetryContext context = RetryContext.create();
            try (CallContextScope ignored = context.attach()) {
                Future<?> task = propagating.submit(
                        () -> RetryContext.current().orElseThrow().recordRetriesExhausted());
                task.get();
            }

            assertThat(context.isRetriesExhausted()).isTrue();
        } finally {
            raw.shutdownNow();
        }
    }
}
