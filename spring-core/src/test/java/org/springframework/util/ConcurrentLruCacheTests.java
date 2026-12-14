/*
 * Copyright 2002-2023 the original author or authors.
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *      https://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package org.springframework.util;

import java.lang.reflect.Field;
import java.util.concurrent.locks.Lock;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Tests for {@link ConcurrentLruCache}.
 *
 * @author Juergen Hoeller
 * @author Sam Brannen
 */
class ConcurrentLruCacheTests {

	private final ConcurrentLruCache<String, String> cache = new ConcurrentLruCache<>(2, key -> key + "value");


	@Test
	void zeroCapacity() {
		ConcurrentLruCache<String, String> cache = new ConcurrentLruCache<>(0, key -> key + "value");

		assertThat(cache.capacity()).isZero();
		assertThat(cache.size()).isZero();

		assertThat(cache.get("k1")).isEqualTo("k1value");
		assertThat(cache.size()).isZero();
		assertThat(cache.contains("k1")).isFalse();

		assertThat(cache.get("k2")).isEqualTo("k2value");
		assertThat(cache.size()).isZero();
		assertThat(cache.contains("k1")).isFalse();
		assertThat(cache.contains("k2")).isFalse();

		assertThat(cache.get("k3")).isEqualTo("k3value");
		assertThat(cache.size()).isZero();
		assertThat(cache.contains("k1")).isFalse();
		assertThat(cache.contains("k2")).isFalse();
		assertThat(cache.contains("k3")).isFalse();
	}

	@Test
	void getAndSize() {
		assertThat(this.cache.capacity()).isEqualTo(2);
		assertThat(this.cache.size()).isEqualTo(0);
		assertThat(this.cache.get("k1")).isEqualTo("k1value");
		assertThat(this.cache.size()).isEqualTo(1);
		assertThat(this.cache.contains("k1")).isTrue();
		assertThat(this.cache.get("k2")).isEqualTo("k2value");
		assertThat(this.cache.size()).isEqualTo(2);
		assertThat(this.cache.contains("k1")).isTrue();
		assertThat(this.cache.contains("k2")).isTrue();
		assertThat(this.cache.get("k3")).isEqualTo("k3value");
		assertThat(this.cache.size()).isEqualTo(2);
		assertThat(this.cache.contains("k1")).isFalse();
		assertThat(this.cache.contains("k2")).isTrue();
		assertThat(this.cache.contains("k3")).isTrue();
	}

	@Test
	void removeAndSize() {
		assertThat(this.cache.get("k1")).isEqualTo("k1value");
		assertThat(this.cache.get("k2")).isEqualTo("k2value");
		assertThat(this.cache.size()).isEqualTo(2);
		assertThat(this.cache.contains("k1")).isTrue();
		assertThat(this.cache.contains("k2")).isTrue();
		this.cache.remove("k2");
		assertThat(this.cache.size()).isEqualTo(1);
		assertThat(this.cache.contains("k1")).isTrue();
		assertThat(this.cache.contains("k2")).isFalse();
		assertThat(this.cache.get("k3")).isEqualTo("k3value");
		assertThat(this.cache.size()).isEqualTo(2);
		assertThat(this.cache.contains("k1")).isTrue();
		assertThat(this.cache.contains("k2")).isFalse();
		assertThat(this.cache.contains("k3")).isTrue();
	}

	@Test
	void clearAndSize() {
		assertThat(this.cache.get("k1")).isEqualTo("k1value");
		assertThat(this.cache.get("k2")).isEqualTo("k2value");
		assertThat(this.cache.size()).isEqualTo(2);
		assertThat(this.cache.contains("k1")).isTrue();
		assertThat(this.cache.contains("k2")).isTrue();
		this.cache.clear();
		assertThat(this.cache.size()).isEqualTo(0);
		assertThat(this.cache.contains("k1")).isFalse();
		assertThat(this.cache.contains("k2")).isFalse();
		assertThat(this.cache.get("k3")).isEqualTo("k3value");
		assertThat(this.cache.size()).isEqualTo(1);
		assertThat(this.cache.contains("k1")).isFalse();
		assertThat(this.cache.contains("k2")).isFalse();
		assertThat(this.cache.contains("k3")).isTrue();
	}

	@Test
	@Timeout(10)
	void writerWaitsForEvictionLockWhenTooManyWriteOperationsArePending() throws Exception {
		int writes = 5_000;

		// Hold the eviction lock so that pending write operations cannot be drained
		// opportunistically: once too many of them pile up, the writer must wait.
		Field evictionLockField = ConcurrentLruCache.class.getDeclaredField("evictionLock");
		evictionLockField.setAccessible(true);
		Lock evictionLock = (Lock) evictionLockField.get(this.cache);

		Thread writer = new Thread(() -> {
			for (int i = 0; i < writes; i++) {
				this.cache.get("k" + i);
			}
		});

		evictionLock.lock();
		try {
			writer.start();
			while (writer.isAlive() && writer.getState() != Thread.State.WAITING) {
				Thread.sleep(10);
			}
			assertThat(writer.getState()).as("writer state").isEqualTo(Thread.State.WAITING);
			assertThat(this.cache.size()).as("cache size").isLessThan(writes);
		}
		finally {
			evictionLock.unlock();
		}
		writer.join();

		assertThat(this.cache.size()).as("cache size").isEqualTo(this.cache.capacity());
	}

	@Test
	@Timeout(10)
	void concurrentWritersOfDistinctKeysCannotGrowCacheUnbounded() throws Exception {
		int writerCount = 4;
		int writesPerWriter = 5_000;

		// Hold the eviction lock to simulate drains lagging behind concurrent writers:
		// pending write operations must stay bounded instead of growing with each new key.
		Field evictionLockField = ConcurrentLruCache.class.getDeclaredField("evictionLock");
		evictionLockField.setAccessible(true);
		Lock evictionLock = (Lock) evictionLockField.get(this.cache);

		Thread[] writers = new Thread[writerCount];
		for (int w = 0; w < writerCount; w++) {
			String prefix = "w" + w + "-k";
			writers[w] = new Thread(() -> {
				for (int i = 0; i < writesPerWriter; i++) {
					this.cache.get(prefix + i);
				}
			});
		}

		evictionLock.lock();
		try {
			for (Thread writer : writers) {
				writer.start();
			}
			for (Thread writer : writers) {
				while (writer.isAlive() && writer.getState() != Thread.State.WAITING) {
					Thread.sleep(10);
				}
				assertThat(writer.getState()).as("writer state").isEqualTo(Thread.State.WAITING);
			}
			// At most 64 * 16 pending writes, plus the one write per writer that triggered the wait
			assertThat(this.cache.size()).as("cache size").isLessThanOrEqualTo(64 * 16 + writerCount);
		}
		finally {
			evictionLock.unlock();
		}
		for (Thread writer : writers) {
			writer.join();
		}

		// Each uncontended write drains up to 16 pending operations: flush any leftovers
		for (int i = 0; i < 100; i++) {
			this.cache.get("drain-k" + i);
		}
		assertThat(this.cache.size()).as("cache size").isEqualTo(this.cache.capacity());
	}

}
