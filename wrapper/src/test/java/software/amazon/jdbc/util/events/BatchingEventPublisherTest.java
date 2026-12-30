/*
 * Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
 *
 * Licensed under the Apache License, Version 2.0 (the "License").
 * You may not use this file except in compliance with the License.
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

package software.amazon.jdbc.util.events;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;

import java.sql.SQLException;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashSet;
import java.util.List;
import java.util.Set;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.CyclicBarrier;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicInteger;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.mockito.Mock;
import org.mockito.MockitoAnnotations;
import software.amazon.jdbc.plugin.customendpoint.CustomEndpointInfo;

class BatchingEventPublisherTest {
  private static final Set<Class<? extends Event>> RESET_EVENT = Collections.singleton(MonitorResetEvent.class);
  private AutoCloseable closeable;
  @Mock private EventSubscriber subscriber;

  @BeforeEach
  void setUp() throws SQLException {
    closeable = MockitoAnnotations.openMocks(this);
  }

  @AfterEach
  void tearDown() throws Exception {
    closeable.close();
  }

  @Test
  public void testPublication() {
    BatchingEventPublisher publisher = new BatchingEventPublisher() {
      @Override
      protected void initPublishingThread(long messageIntervalNanos) {
        // Do nothing
      }
    };

    Set<Class<? extends Event>> eventSubscriptions = new HashSet<>(Collections.singletonList(DataAccessEvent.class));
    publisher.subscribe(subscriber, eventSubscriptions);
    publisher.subscribe(subscriber, eventSubscriptions);
    assertEquals(1, publisher.subscribersMap.size());

    DataAccessEvent event = new DataAccessEvent(CustomEndpointInfo.class, "key");
    publisher.publish(event);
    publisher.publish(event);
    publisher.sendMessages();
    assertTrue(publisher.eventMessages.isEmpty());

    verify(subscriber, times(1)).processEvent(eq(event));

    publisher.unsubscribe(subscriber, eventSubscriptions);
    publisher.publish(event);
    publisher.sendMessages();
    assertTrue(publisher.eventMessages.isEmpty());
    verify(subscriber, times(1)).processEvent(eq(event));
  }

  /**
   * An immediate-delivery event must reach its subscribers on the publishing call rather than waiting
   * for a batch. Deduplication does not apply either, since there is no batch to deduplicate within.
   */
  @Test
  public void testImmediateDeliveryBypassesBatching() {
    BatchingEventPublisher publisher = new BatchingEventPublisher() {
      @Override
      protected void initPublishingThread(long messageIntervalNanos) {
        // Do nothing
      }
    };

    Set<Class<? extends Event>> eventSubscriptions =
        new HashSet<>(Collections.singletonList(DataInvalidationEvent.class));
    publisher.subscribe(subscriber, eventSubscriptions);

    DataInvalidationEvent event = new DataInvalidationEvent(CustomEndpointInfo.class, "key");
    assertTrue(event.isImmediateDelivery());

    publisher.publish(event);

    verify(subscriber, times(1)).processEvent(eq(event));
    assertTrue(publisher.eventMessages.isEmpty(), "Immediate events must not be queued for a batch.");

    publisher.publish(event);
    verify(subscriber, times(2)).processEvent(eq(event));
  }

  @Test
  public void testReleaseResources_shutsDownExecutor() {
    BatchingEventPublisher publisher = new BatchingEventPublisher() {
      @Override
      protected void initPublishingThread(long messageIntervalNanos) {
        // Do nothing
      }
    };

    // Release resources should not throw
    BatchingEventPublisher.releaseResources();

    // The static executor should be shut down
    assertTrue(BatchingEventPublisher.publishingExecutor.isShutdown());
  }

  @Test
  public void testExecutorRecreatedAfterReleaseResources() {
    // Release resources to shut down the executor
    BatchingEventPublisher.releaseResources();
    assertTrue(BatchingEventPublisher.publishingExecutor.isShutdown());

    // Creating a new publisher should recreate the executor
    BatchingEventPublisher publisher = new BatchingEventPublisher() {
      @Override
      protected void initPublishingThread(long messageIntervalNanos) {
        // Call super to trigger executor recreation
        super.initPublishingThread(messageIntervalNanos);
      }
    };

    // Executor should be recreated and running
    assertFalse(BatchingEventPublisher.publishingExecutor.isShutdown());
  }

  @Test
  public void testPublishAfterReleaseResources() throws InterruptedException {
    // Release resources to shut down the executor
    BatchingEventPublisher.releaseResources();
    assertTrue(BatchingEventPublisher.publishingExecutor.isShutdown());

    // Create a publisher with a short interval for testing
    final long shortInterval = TimeUnit.MILLISECONDS.toNanos(100);
    final CountDownLatch latch = new CountDownLatch(1);

    BatchingEventPublisher publisher = new BatchingEventPublisher(shortInterval);

    Set<Class<? extends Event>> eventSubscriptions = new HashSet<>(Collections.singletonList(DataAccessEvent.class));
    publisher.subscribe(new EventSubscriber() {
      @Override
      public void processEvent(Event event) {
        latch.countDown();
      }
    }, eventSubscriptions);

    // Publish an event - this should trigger executor recreation via ensureExecutorRunning
    DataAccessEvent event = new DataAccessEvent(CustomEndpointInfo.class, "key");
    publisher.publish(event);

    // Wait for the scheduled task to deliver the event
    assertTrue(latch.await(2, TimeUnit.SECONDS), "Event should have been delivered after executor recreation");
  }

  @Test
  public void testSubscriberCanChangeSubscriptionsDuringDelivery() {
    final BatchingEventPublisher publisher = newPublisherWithoutThread();
    final Set<Class<? extends Event>> eventSubscriptions = Collections.singleton(DataInvalidationEvent.class);
    final AtomicInteger delivered = new AtomicInteger();
    final EventSubscriber replacement = new NoOpSubscriber();
    // Every subscriber removes itself, so the set changes during delivery whatever the iteration order is.
    final List<EventSubscriber> selfRemoving = new ArrayList<>();
    for (int i = 0; i < 5; i++) {
      selfRemoving.add(new EventSubscriber() {
        @Override
        public void processEvent(Event event) {
          delivered.incrementAndGet();
          publisher.unsubscribe(this, eventSubscriptions);
          publisher.subscribe(replacement, eventSubscriptions);
        }
      });
    }
    selfRemoving.forEach(s -> publisher.subscribe(s, eventSubscriptions));

    publisher.publish(new DataInvalidationEvent(CustomEndpointInfo.class, "key"));

    assertEquals(5, delivered.get());
    final Set<EventSubscriber> current = publisher.subscribersMap.get(DataInvalidationEvent.class);
    assertEquals(1, current.size());
    assertTrue(current.contains(replacement));
    selfRemoving.forEach(s -> assertFalse(current.contains(s)));
  }

  @Test
  public void testConcurrentSubscribesAreAllRegistered() throws InterruptedException {
    final int subscriberCount = 32;
    final ExecutorService executor = newDaemonPool(subscriberCount);
    try {
      for (int round = 0; round < 200; round++) {
        final BatchingEventPublisher publisher = newPublisherWithoutThread();
        final List<EventSubscriber> subscribers = new ArrayList<>();
        final List<Runnable> subscribes = new ArrayList<>();
        for (int i = 0; i < subscriberCount; i++) {
          final EventSubscriber subscriber = new NoOpSubscriber();
          subscribers.add(subscriber);
          subscribes.add(() -> publisher.subscribe(subscriber, RESET_EVENT));
        }

        assertTrue(runTogether(executor, subscribes), "subscribe() did not return in round " + round);

        // Subscribers are held weakly. Checking against the list keeps every subscriber reachable until the
        // assertion, so a lost subscription cannot be mistaken for one cleared by the garbage collector.
        final String lost = "subscriptions were lost in round " + round;
        final Set<EventSubscriber> registered = publisher.subscribersMap.get(MonitorResetEvent.class);
        assertEquals(subscriberCount, registered.size(), lost);
        assertTrue(registered.containsAll(subscribers), lost);
      }
    } finally {
      executor.shutdownNow();
    }
  }

  @Test
  public void testSubscribeRacingLastUnsubscribeIsNotLost() throws InterruptedException {
    final ExecutorService executor = newDaemonPool(2);
    try {
      for (int round = 0; round < 20000; round++) {
        final BatchingEventPublisher publisher = newPublisherWithoutThread();
        final EventSubscriber leaving = new NoOpSubscriber();
        final EventSubscriber joining = new NoOpSubscriber();
        publisher.subscribe(leaving, RESET_EVENT);

        assertTrue(runTogether(executor, Arrays.<Runnable>asList(
                () -> publisher.unsubscribe(leaving, RESET_EVENT),
                () -> publisher.subscribe(joining, RESET_EVENT))),
            "subscribe() or unsubscribe() did not return in round " + round);

        final String lost = "subscription was lost in round " + round;
        final Set<EventSubscriber> current = publisher.subscribersMap.get(MonitorResetEvent.class);
        assertNotNull(current, lost);
        assertTrue(current.contains(joining), lost);
      }
    } finally {
      executor.shutdownNow();
    }
  }

  @Test
  public void testMultipleReleaseResourcesCalls() {
    // Calling releaseResources multiple times should not throw
    BatchingEventPublisher.releaseResources();
    BatchingEventPublisher.releaseResources();
    BatchingEventPublisher.releaseResources();

    // Should still be able to create a publisher after multiple releases
    BatchingEventPublisher publisher = new BatchingEventPublisher();
    assertFalse(BatchingEventPublisher.publishingExecutor.isShutdown());
  }

  private static BatchingEventPublisher newPublisherWithoutThread() {
    return new BatchingEventPublisher() {
      @Override
      protected void initPublishingThread(long messageIntervalNanos) {
        // Do nothing
      }
    };
  }

  // Daemon threads, so a thread that never returns from subscribe() does not keep the test JVM from exiting.
  private static ExecutorService newDaemonPool(int threadCount) {
    return Executors.newFixedThreadPool(threadCount, task -> {
      final Thread thread = new Thread(task);
      thread.setDaemon(true);
      return thread;
    });
  }

  /**
   * Starts all tasks at the same moment and waits up to 10 seconds for them to finish. The executor needs at least
   * one thread per task.
   *
   * @return false if a task did not finish in time.
   */
  private static boolean runTogether(ExecutorService executor, List<Runnable> tasks) throws InterruptedException {
    final CyclicBarrier start = new CyclicBarrier(tasks.size());
    final List<Future<?>> futures = new ArrayList<>();
    for (final Runnable task : tasks) {
      futures.add(executor.submit(() -> {
        start.await();
        task.run();
        return null;
      }));
    }
    final long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(10);
    for (final Future<?> future : futures) {
      try {
        future.get(Math.max(0, deadline - System.nanoTime()), TimeUnit.NANOSECONDS);
      } catch (TimeoutException e) {
        return false;
      } catch (ExecutionException e) {
        throw new AssertionError(e.getCause());
      }
    }
    return true;
  }

  private static final class NoOpSubscriber implements EventSubscriber {
    @Override
    public void processEvent(Event event) {
      // Do nothing
    }
  }
}
