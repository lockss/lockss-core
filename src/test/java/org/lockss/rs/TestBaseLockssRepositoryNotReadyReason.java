/*
 * Copyright (c) 2025, Board of Trustees of Leland Stanford Jr. University,
 * All rights reserved.
 *
 * Redistribution and use in source and binary forms, with or without modification,
 * are permitted provided that the following conditions are met:
 *
 * 1. Redistributions of source code must retain the above copyright notice, this
 * list of conditions and the following disclaimer.
 *
 * 2. Redistributions in binary form must reproduce the above copyright notice,
 * this list of conditions and the following disclaimer in the documentation and/or
 * other materials provided with the distribution.
 *
 * 3. Neither the name of the copyright holder nor the names of its contributors
 * may be used to endorse or promote products derived from this software without
 * specific prior written permission.
 *
 * THIS SOFTWARE IS PROVIDED BY THE COPYRIGHT HOLDERS AND CONTRIBUTORS "AS IS" AND
 * ANY EXPRESS OR IMPLIED WARRANTIES, INCLUDING, BUT NOT LIMITED TO, THE IMPLIED
 * WARRANTIES OF MERCHANTABILITY AND FITNESS FOR A PARTICULAR PURPOSE ARE
 * DISCLAIMED. IN NO EVENT SHALL THE COPYRIGHT HOLDER OR CONTRIBUTORS BE LIABLE FOR
 * ANY DIRECT, INDIRECT, INCIDENTAL, SPECIAL, EXEMPLARY, OR CONSEQUENTIAL DAMAGES
 * (INCLUDING, BUT NOT LIMITED TO, PROCUREMENT OF SUBSTITUTE GOODS OR SERVICES;
 * LOSS OF USE, DATA, OR PROFITS; OR BUSINESS INTERRUPTION) HOWEVER CAUSED AND ON
 * ANY THEORY OF LIABILITY, WHETHER IN CONTRACT, STRICT LIABILITY, OR TORT
 * (INCLUDING NEGLIGENCE OR OTHERWISE) ARISING IN ANY WAY OUT OF THE USE OF THIS
 * SOFTWARE, EVEN IF ADVISED OF THE POSSIBILITY OF SUCH DAMAGE.
 */
package org.lockss.rs;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.lockss.rs.io.index.VolatileArtifactIndex;
import org.lockss.rs.io.storage.ReindexResult;
import org.lockss.rs.io.storage.warc.LocalWarcArtifactDataStore;
import org.lockss.test.LockssCoreTestCase5;
import org.mockito.Mockito;

import java.io.File;
import java.io.IOException;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;

/**
 * Tests for {@link BaseLockssRepository#getNotReadyReason()}.
 */
public class TestBaseLockssRepositoryNotReadyReason extends LockssCoreTestCase5 {

  private LocalWarcArtifactDataStore store;
  private VolatileArtifactIndex index;
  private BaseLockssRepository repo;

  @BeforeEach
  public void setUpRepository() throws Exception {
    getMockLockssDaemon().setAppRunning(true);

    index = Mockito.spy(new VolatileArtifactIndex());
    store = Mockito.spy(new LocalWarcArtifactDataStore(new File[]{getTempDir()}));
    repo = new BaseLockssRepository(getTempDir(), index, store);
    store.setLockssRepository(repo);
  }

  @AfterEach
  public void tearDownRepository() throws Exception {
    repo.shutdownRepository();
  }

  @Test
  public void testReasonDuringReindex() throws Exception {
    CountDownLatch reindexing = new CountDownLatch(1);
    CountDownLatch finish = new CountDownLatch(1);

    Mockito.doAnswer(invocation -> {
      reindexing.countDown();
      assertTrue(finish.await(30, TimeUnit.SECONDS));
      return new ReindexResult();
    }).when(store).reindexArtifacts(index);

    assertEquals(BaseLockssRepository.REASON_STARTING, repo.getNotReadyReason());

    ExecutorService executor = Executors.newSingleThreadExecutor();
    try {
      Future<?> init = executor.submit(() -> {
        repo.initRepository();
        return null;
      });

      assertTrue(reindexing.await(30, TimeUnit.SECONDS));
      assertFalse(repo.isReady());
      assertEquals(BaseLockssRepository.REASON_REINDEXING, repo.getNotReadyReason());

      finish.countDown();
      init.get(30, TimeUnit.SECONDS);
    } finally {
      finish.countDown();
      executor.shutdownNow();
    }

    assertTrue(repo.isReady());
    assertNull(repo.getNotReadyReason());
  }

  @Test
  public void testReasonAfterFailure() throws Exception {
    Mockito.doThrow(new IOException("simulated")).when(store).reindexArtifacts(index);

    assertThrows(IOException.class, () -> repo.initRepository());
    assertFalse(repo.isReady());
    assertEquals(BaseLockssRepository.REASON_INIT_FAILED, repo.getNotReadyReason());
  }

  @Test
  public void testReasonDuringUpgrades() throws Exception {
    // The index can be upgrading before initRepository() has done anything
    Mockito.doReturn(true).when(index).isUpgrading();
    assertEquals(BaseLockssRepository.REASON_UPGRADING_INDEX, repo.getNotReadyReason());
    Mockito.doReturn(false).when(index).isUpgrading();
    assertEquals(BaseLockssRepository.REASON_STARTING, repo.getNotReadyReason());

    AtomicReference<String> reason = new AtomicReference<>();
    Mockito.doAnswer(invocation -> {
      reason.set(repo.getNotReadyReason());
      return invocation.callRealMethod();
    }).when(store).updateDatastoreToVersion(Mockito.anyInt(), Mockito.anyInt());

    repo.initRepository();
    assertEquals(BaseLockssRepository.REASON_UPGRADING_STORE, reason.get());
    assertNull(repo.getNotReadyReason());
  }
}
