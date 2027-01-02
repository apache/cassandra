/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package org.apache.cassandra.db.lifecycle;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.LinkOption;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Collections;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Set;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import java.util.stream.Stream;

import com.google.common.util.concurrent.RateLimiter;

import org.jboss.byteman.contrib.bmunit.BMRule;
import org.jboss.byteman.contrib.bmunit.BMUnitRunner;
import org.junit.After;
import org.junit.Before;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.mockito.Mockito;

import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.cql3.CQLTester;
import org.apache.cassandra.db.ColumnFamilyStore;
import org.apache.cassandra.db.Directories;
import org.apache.cassandra.io.FSError;
import org.apache.cassandra.io.sstable.Component;
import org.apache.cassandra.io.sstable.format.SSTableFormat.Components;
import org.apache.cassandra.io.sstable.format.SSTableReader;
import org.apache.cassandra.io.util.File;
import org.apache.cassandra.io.util.FileUtils;
import org.apache.cassandra.metrics.StorageMetrics;
import org.apache.cassandra.notifications.INotification;
import org.apache.cassandra.notifications.INotificationConsumer;
import org.apache.cassandra.notifications.SSTableAddedNotification;
import org.apache.cassandra.service.DefaultDiskErrorsHandler;
import org.apache.cassandra.service.DiskErrorsHandlerService;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertTrue;
import static org.junit.Assert.fail;

/**
 * Verifies that failures while creating incremental backup hard links do not fail flushes or imports,
 * do not strand flushing memtables, roll back any partial hard links created during the failed attempt,
 * and increment {@link StorageMetrics#incrementalBackupFailures} (CASSANDRA-16047).
 */
@RunWith(BMUnitRunner.class)
public class IncrementalBackupFailureTest extends CQLTester
{
    private static final AtomicReference<Path> targetBackupsDir = new AtomicReference<>();
    private static final AtomicBoolean removeDirAfterFirstLink = new AtomicBoolean();
    private static final AtomicBoolean failOnSecondLink = new AtomicBoolean();
    private static final AtomicBoolean hookTriggered = new AtomicBoolean();
    private static final AtomicInteger linkAttempts = new AtomicInteger();

    private boolean originalIncrementalBackups;

    @Before
    public void setUpBackupFlag()
    {
        originalIncrementalBackups = DatabaseDescriptor.isIncrementalBackupsEnabled();
        resetHooks();
    }

    @After
    public void tearDownBackupFlag()
    {
        resetHooks();
        DatabaseDescriptor.setIncrementalBackupsEnabled(originalIncrementalBackups);
    }

    private static void resetHooks()
    {
        targetBackupsDir.set(null);
        removeDirAfterFirstLink.set(false);
        failOnSecondLink.set(false);
        hookTriggered.set(false);
        linkAttempts.set(0);
    }

    public static boolean shouldFailLink(File target)
    {
        if (!failOnSecondLink.get())
            return false;
        Path dir = targetBackupsDir.get();
        if (dir == null || target == null || !dir.equals(target.toPath().toAbsolutePath().normalize().getParent()))
            return false;
        if (linkAttempts.incrementAndGet() != 2)
            return false;
        hookTriggered.set(true);
        return true;
    }

    public static void afterHardLink(File target)
    {
        if (!removeDirAfterFirstLink.get())
            return;
        Path dir = targetBackupsDir.get();
        if (dir == null || target == null || !dir.equals(target.toPath().toAbsolutePath().normalize().getParent()))
            return;
        if (!hookTriggered.get())
        {
            // Simulate an external backup process removing the backups directory mid-link
            try
            {
                Files.deleteIfExists(target.toPath());
                Files.deleteIfExists(dir);
                hookTriggered.set(true);
            }
            catch (IOException e)
            {
                throw new RuntimeException(e);
            }
        }
    }

    @Test
    public void testFlushSucceedsWhenBackupsDirIsDanglingSymlink() throws Throwable
    {
        createTable("CREATE TABLE %s (k int PRIMARY KEY, v text)");
        ColumnFamilyStore cfs = getCurrentColumnFamilyStore();
        cfs.disableAutoCompaction();
        DatabaseDescriptor.setIncrementalBackupsEnabled(true);

        List<Path> createdSymlinks = new ArrayList<>();
        AtomicInteger fsErrors = new AtomicInteger();
        DiskErrorsHandlerService.set(new DefaultDiskErrorsHandler()
        {
            @Override
            public void handleFSError(FSError e)
            {
                fsErrors.incrementAndGet();
            }
        });
        try
        {
            for (File cfDir : cfs.getDirectories().getCFDirectories())
            {
                Path backupsPath = cfDir.toPath().resolve(Directories.BACKUPS_SUBDIR);
                deletePathRecursively(backupsPath);
                Files.createSymbolicLink(backupsPath, cfDir.toPath().resolve("missing-backups-target"));
                createdSymlinks.add(backupsPath);
            }

            long failuresBefore = StorageMetrics.incrementalBackupFailures.getCount();

            execute("INSERT INTO %s (k, v) VALUES (1, 'a')");
            flush();

            assertEquals(1, cfs.getLiveSSTables().size());
            assertTrue("Flushing memtable must not be stranded after backup failure",
                       cfs.getTracker().getView().flushingMemtables.isEmpty());
            assertEquals(failuresBefore + 1, StorageMetrics.incrementalBackupFailures.getCount());
            assertRows(execute("SELECT k, v FROM %s WHERE k = 1"), row(1, "a"));

            execute("INSERT INTO %s (k, v) VALUES (2, 'b')");
            flush();

            assertEquals(2, cfs.getLiveSSTables().size());
            assertTrue("Repeated flushes must not strand memtables after backup failure",
                       cfs.getTracker().getView().flushingMemtables.isEmpty());
            assertEquals(failuresBefore + 2, StorageMetrics.incrementalBackupFailures.getCount());
            assertRows(execute("SELECT k, v FROM %s WHERE k = 1"), row(1, "a"));
            assertRows(execute("SELECT k, v FROM %s WHERE k = 2"), row(2, "b"));
            assertEquals("Backup failure must not reach the disk failure policy", 0, fsErrors.get());
        }
        finally
        {
            DiskErrorsHandlerService.configure();
            for (Path symlink : createdSymlinks)
                Files.deleteIfExists(symlink);
        }
    }

    @Test
    public void testFlushSucceedsWhenBackupsPathIsRegularFile() throws Throwable
    {
        createTable("CREATE TABLE %s (k int PRIMARY KEY, v text)");
        ColumnFamilyStore cfs = getCurrentColumnFamilyStore();
        cfs.disableAutoCompaction();
        DatabaseDescriptor.setIncrementalBackupsEnabled(true);

        List<Path> createdFiles = new ArrayList<>();
        try
        {
            for (File cfDir : cfs.getDirectories().getCFDirectories())
            {
                Path backupsPath = cfDir.toPath().resolve(Directories.BACKUPS_SUBDIR);
                deletePathRecursively(backupsPath);
                Files.createFile(backupsPath);
                createdFiles.add(backupsPath);
            }

            long failuresBefore = StorageMetrics.incrementalBackupFailures.getCount();

            execute("INSERT INTO %s (k, v) VALUES (1, 'a')");
            flush();

            assertEquals(1, cfs.getLiveSSTables().size());
            assertTrue("Flushing memtable must not be stranded after AssertionError in getBackupsDirectory",
                       cfs.getTracker().getView().flushingMemtables.isEmpty());
            assertEquals(failuresBefore + 1, StorageMetrics.incrementalBackupFailures.getCount());
            assertRows(execute("SELECT k, v FROM %s WHERE k = 1"), row(1, "a"));
        }
        finally
        {
            for (Path regularFile : createdFiles)
                Files.deleteIfExists(regularFile);
        }
    }

    @Test
    @BMRule(name = "remove backups dir after first hard link",
            targetClass = "org.apache.cassandra.io.util.FileUtils",
            targetMethod = "createHardLink(org.apache.cassandra.io.util.File, org.apache.cassandra.io.util.File)",
            targetLocation = "AT EXIT",
            action = "org.apache.cassandra.db.lifecycle.IncrementalBackupFailureTest.afterHardLink($2)")
    public void testFlushSucceedsWhenBackupsDirRemovedDuringLinking() throws Throwable
    {
        createTable("CREATE TABLE %s (k int PRIMARY KEY, v text)");
        ColumnFamilyStore cfs = getCurrentColumnFamilyStore();
        cfs.disableAutoCompaction();
        DatabaseDescriptor.setIncrementalBackupsEnabled(true);

        File cfDir = cfs.getDirectories().getDirectoryForNewSSTables();
        File backupsDir = Directories.getBackupsDirectory(cfDir);
        targetBackupsDir.set(backupsDir.toCanonical().toPath().toAbsolutePath().normalize());
        removeDirAfterFirstLink.set(true);

        long failuresBefore = StorageMetrics.incrementalBackupFailures.getCount();

        execute("INSERT INTO %s (k, v) VALUES (1, 'a')");
        flush();

        assertTrue("Expected Byteman hook to remove backups directory after first component link", hookTriggered.get());
        assertEquals(1, cfs.getLiveSSTables().size());
        assertTrue("Flushing memtable must not be stranded when backups directory vanishes mid-link",
                   cfs.getTracker().getView().flushingMemtables.isEmpty());
        assertEquals(failuresBefore + 1, StorageMetrics.incrementalBackupFailures.getCount());
        assertRows(execute("SELECT k, v FROM %s WHERE k = 1"), row(1, "a"));
    }

    @Test
    @BMRule(name = "fail second incremental backup hard link",
            targetClass = "org.apache.cassandra.io.util.FileUtils",
            targetMethod = "createHardLink(org.apache.cassandra.io.util.File, org.apache.cassandra.io.util.File)",
            targetLocation = "AT ENTRY",
            condition = "org.apache.cassandra.db.lifecycle.IncrementalBackupFailureTest.shouldFailLink($2)",
            action = "throw new org.apache.cassandra.io.FSWriteError(new java.io.IOException(\"Injected incremental backup hard link failure\"))")
    public void testPartialHardLinksCleanedUpOnMidLinkFailure() throws Throwable
    {
        createTable("CREATE TABLE %s (k int PRIMARY KEY, v text)");
        ColumnFamilyStore cfs = getCurrentColumnFamilyStore();
        cfs.disableAutoCompaction();
        DatabaseDescriptor.setIncrementalBackupsEnabled(true);

        File cfDir = cfs.getDirectories().getDirectoryForNewSSTables();
        File backupsDir = Directories.getBackupsDirectory(cfDir);
        clearDirectoryEntries(backupsDir.toPath());
        targetBackupsDir.set(backupsDir.toCanonical().toPath().toAbsolutePath().normalize());
        failOnSecondLink.set(true);

        long failuresBefore = StorageMetrics.incrementalBackupFailures.getCount();

        execute("INSERT INTO %s (k, v) VALUES (1, 'a')");
        flush();

        assertTrue("Expected Byteman hook to fail the second component link", hookTriggered.get());
        assertEquals(2, linkAttempts.get());
        assertEquals(1, cfs.getLiveSSTables().size());
        assertTrue(cfs.getTracker().getView().flushingMemtables.isEmpty());
        assertEquals(failuresBefore + 1, StorageMetrics.incrementalBackupFailures.getCount());
        assertRows(execute("SELECT k, v FROM %s WHERE k = 1"), row(1, "a"));

        String[] remaining = backupsDir.tryListNames();
        assertEquals("Partial hard links created before failure must be removed",
                     0, remaining == null ? 0 : remaining.length);
    }

    @Test
    public void testCreateLinksRollbackPreservesPreExistingFiles() throws Throwable
    {
        DatabaseDescriptor.setIncrementalBackupsEnabled(false);
        createTable("CREATE TABLE %s (k int PRIMARY KEY, v text)");
        ColumnFamilyStore cfs = getCurrentColumnFamilyStore();
        cfs.disableAutoCompaction();

        execute("INSERT INTO %s (k, v) VALUES (1, 'a')");
        flush();

        SSTableReader sstable = cfs.getLiveSSTables().iterator().next();
        List<Component> existing = new ArrayList<>();
        for (Component c : sstable.getComponents())
        {
            if (sstable.descriptor.fileFor(c).exists())
                existing.add(c);
        }
        assertTrue("Expected at least 3 existing SSTable components", existing.size() >= 3);

        Component first = existing.get(0);
        Component second = existing.get(1);
        Component third = existing.get(2);
        Set<Component> ordered = new LinkedHashSet<>();
        ordered.add(first);
        ordered.add(second);
        ordered.add(third);

        Path targetDir = Files.createTempDirectory(sstable.descriptor.directory.toPath(), "create-links-rollback-test");
        try
        {
            byte[] sentinel = "pre-existing".getBytes(StandardCharsets.UTF_8);
            Path preExistingFile = targetDir.resolve(sstable.descriptor.fileFor(third).name());
            Files.write(preExistingFile, sentinel);

            try
            {
                SSTableReader.createLinks(sstable.descriptor, ordered, targetDir.toRealPath().toString(), null, false);
                fail("Expected RuntimeException on duplicate hard link");
            }
            catch (RuntimeException expected)
            {
                // expected
            }

            assertFalse("First newly created link should be rolled back",
                        Files.exists(targetDir.resolve(sstable.descriptor.fileFor(first).name())));
            assertFalse("Second newly created link should be rolled back",
                        Files.exists(targetDir.resolve(sstable.descriptor.fileFor(second).name())));
            assertTrue("Pre-existing target file must not be deleted by rollback", Files.exists(preExistingFile));
            assertEquals("pre-existing", new String(Files.readAllBytes(preExistingFile), StandardCharsets.UTF_8));
        }
        finally
        {
            deletePathRecursively(targetDir);
        }
    }

    @Test
    public void testImportNotifiesSubscribersWhenBackupFails() throws Throwable
    {
        DatabaseDescriptor.setIncrementalBackupsEnabled(false);
        createTable("CREATE TABLE %s (k int PRIMARY KEY, v text)");
        ColumnFamilyStore cfs = getCurrentColumnFamilyStore();
        cfs.disableAutoCompaction();

        execute("INSERT INTO %s (k, v) VALUES (1, 'imported')");
        flush();

        Set<SSTableReader> flushed = cfs.getLiveSSTables();
        assertEquals(1, flushed.size());

        Path importDir = Files.createTempDirectory(flushed.iterator().next().descriptor.directory.parent().parent().toPath(),
                                                   "import-backup-failure-test");
        List<Path> createdSymlinks = new ArrayList<>();
        AtomicInteger addedNotifications = new AtomicInteger();
        INotificationConsumer listener = new INotificationConsumer()
        {
            @Override
            public void handleNotification(INotification notification, Object sender)
            {
                if (notification instanceof SSTableAddedNotification)
                    addedNotifications.incrementAndGet();
            }
        };

        try
        {
            SSTableReader flushedReader = flushed.iterator().next();
            String tableDirName = flushedReader.descriptor.directory.name();
            String keyspaceDirName = flushedReader.descriptor.directory.parent().name();
            Path importTableDir = importDir.resolve(keyspaceDirName).resolve(tableDirName);
            Files.createDirectories(importTableDir);

            for (SSTableReader sstable : flushed)
                sstable.createLinks(importTableDir.toRealPath().toString());
            cfs.getTracker().dropSSTables();
            assertEquals(0, cfs.getLiveSSTables().size());

            DatabaseDescriptor.setIncrementalBackupsEnabled(true);
            for (File cfDir : cfs.getDirectories().getCFDirectories())
            {
                Path backupsPath = cfDir.toPath().resolve(Directories.BACKUPS_SUBDIR);
                deletePathRecursively(backupsPath);
                Files.createSymbolicLink(backupsPath, cfDir.toPath().resolve("missing-backups-target"));
                createdSymlinks.add(backupsPath);
            }

            cfs.getTracker().subscribe(listener);
            long failuresBefore = StorageMetrics.incrementalBackupFailures.getCount();

            List<String> failedDirs = cfs.importNewSSTables(Collections.singleton(importTableDir.toString()),
                                                            false, false, false, false, false, false);

            assertTrue("Import must succeed even when incremental backup fails: " + failedDirs, failedDirs.isEmpty());
            assertEquals(1, cfs.getLiveSSTables().size());
            assertEquals("Tracker must still deliver SSTableAddedNotification after backup failure",
                         1, addedNotifications.get());
            assertEquals(failuresBefore + 1, StorageMetrics.incrementalBackupFailures.getCount());
            assertRows(execute("SELECT k, v FROM %s WHERE k = 1"), row(1, "imported"));
        }
        finally
        {
            cfs.getTracker().unsubscribe(listener);
            for (Path symlink : createdSymlinks)
                Files.deleteIfExists(symlink);
            deletePathRecursively(importDir);
        }
    }

    @Test
    public void testFailureDoesNotStopBackupOfOtherSSTables() throws Throwable
    {
        DatabaseDescriptor.setIncrementalBackupsEnabled(false);
        createTable("CREATE TABLE %s (k int PRIMARY KEY, v text)");
        ColumnFamilyStore cfs = getCurrentColumnFamilyStore();
        cfs.disableAutoCompaction();
        for (int i = 0; i < 2; i++)
        {
            execute("INSERT INTO %s (k, v) VALUES (?, 'a')", i);
            flush();
        }
        List<SSTableReader> sstables = new ArrayList<>(cfs.getLiveSSTables());
        assertEquals(2, sstables.size());

        SSTableReader failing = sstables.get(0);
        SSTableReader healthy = sstables.get(1);
        File backupsDir = Directories.getBackupsDirectory(failing.descriptor);
        File existing = new File(backupsDir, failing.descriptor.fileFor(Components.DATA).name());
        Files.write(existing.toPath(), "pre-existing".getBytes(StandardCharsets.UTF_8));

        DatabaseDescriptor.setIncrementalBackupsEnabled(true);
        long failuresBefore = StorageMetrics.incrementalBackupFailures.getCount();
        cfs.getTracker().maybeIncrementallyBackup(sstables);

        assertEquals(failuresBefore + 1, StorageMetrics.incrementalBackupFailures.getCount());
        assertEquals("pre-existing", new String(Files.readAllBytes(existing.toPath()), StandardCharsets.UTF_8));
        for (Component component : healthy.getComponents())
        {
            File source = healthy.descriptor.fileFor(component);
            assertEquals(source.name(), source.exists(), new File(backupsDir, source.name()).exists());
        }
    }

    @Test
    public void testForcedCreateLinksRollbackPreservesPreExistingFiles() throws Throwable
    {
        DatabaseDescriptor.setIncrementalBackupsEnabled(false);
        createTable("CREATE TABLE %s (k int PRIMARY KEY, v text)");
        execute("INSERT INTO %s (k, v) VALUES (1, 'a')");
        flush();

        SSTableReader sstable = getCurrentColumnFamilyStore().getLiveSSTables().iterator().next();
        List<Component> components = new ArrayList<>(sstable.getComponents());
        components.removeIf(c -> !sstable.descriptor.fileFor(c).exists());
        assertTrue("Expected at least 3 existing SSTable components", components.size() >= 3);

        Path targetDir = Files.createTempDirectory(sstable.descriptor.directory.toPath(), "forced-create-links-rollback-test");
        try
        {
            Path existing = targetDir.resolve(sstable.descriptor.fileFor(components.get(0)).name());
            Files.write(existing, "pre-existing".getBytes(StandardCharsets.UTF_8));

            // the first target already exists, the second is linked, the third fails
            RateLimiter limiter = Mockito.mock(RateLimiter.class);
            Mockito.when(limiter.acquire()).thenReturn(0d, 0d).thenThrow(new IllegalStateException("injected"));
            try
            {
                SSTableReader.createLinks(sstable.descriptor, new LinkedHashSet<>(components), targetDir.toRealPath().toString(), limiter, true);
                fail("Expected the injected failure");
            }
            catch (IllegalStateException expected)
            {
                assertEquals("injected", expected.getMessage());
            }

            assertEquals("pre-existing", new String(Files.readAllBytes(existing), StandardCharsets.UTF_8));
            assertFalse("New link should be rolled back",
                        Files.exists(targetDir.resolve(sstable.descriptor.fileFor(components.get(1)).name())));
        }
        finally
        {
            deletePathRecursively(targetDir);
        }
    }

    private static void clearDirectoryEntries(Path dir) throws IOException
    {
        if (!Files.exists(dir))
            return;
        try (Stream<Path> entries = Files.list(dir))
        {
            for (Path entry : (Iterable<Path>) entries::iterator)
                deletePathRecursively(entry);
        }
    }

    private static void deletePathRecursively(Path path) throws IOException
    {
        if (!Files.exists(path, LinkOption.NOFOLLOW_LINKS))
            return;
        if (Files.isSymbolicLink(path) || !Files.isDirectory(path, LinkOption.NOFOLLOW_LINKS))
        {
            Files.deleteIfExists(path);
            return;
        }
        FileUtils.deleteRecursive(new File(path));
    }
}
