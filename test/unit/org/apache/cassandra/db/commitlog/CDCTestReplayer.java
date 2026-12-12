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
package org.apache.cassandra.db.commitlog;

import java.io.IOException;
import java.io.IOError;
import java.nio.file.Files;
import java.nio.file.NoSuchFileException;
import java.nio.file.Paths;
import java.util.List;

import org.apache.cassandra.io.FSWriteError;
import org.apache.cassandra.io.util.File;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.db.Mutation;
import org.apache.cassandra.db.rows.DeserializationHelper;
import org.apache.cassandra.io.util.DataInputBuffer;
import org.apache.cassandra.io.util.RebufferingInputStream;

/**
 * Utility class that flags the replayer as having seen a CDC mutation and calculates offset but doesn't apply mutations
 */
public class CDCTestReplayer extends CommitLogReplayer
{
    private static final Logger logger = LoggerFactory.getLogger(CDCTestReplayer.class);

    public CDCTestReplayer() throws IOException
    {
        super(CommitLog.instance, CommitLogPosition.NONE, null, ReplayFilter.create());
        CommitLog.instance.sync(true);
        commitLogReader = new CommitLogTestReader();
    }

    public void examineCommitLog() throws IOException
    {
        replayFiles(new File(DatabaseDescriptor.getCommitLogLocation()).tryList());
    }

    @Override
    public void replayFiles(File[] clogs) throws IOException
    {
        List<File> filteredLogs = CommitLogReader.filterCommitLogFiles(clogs);
        int i = 0;
        for (File file : filteredLogs)
        {
            i++;
            try
            {
                replayPath(file, i == filteredLogs.size());
            }
            catch (RuntimeException | IOError e)
            {
                if (isMissingSegment(file, e))
                {
                    logger.warn("Skipping commit log segment {} deleted during replay", file, e);
                }
                else
                {
                    throw e;
                }
            }
        }
    }

    /**
     * A segment listed for replay can be deleted by the running commit log before it is opened
     * or linked (CASSANDRA-21944). Opens wrap the failure in a RuntimeException and link
     * failures in an FSWriteError, both caused by NoSuchFileException. Suppression is scoped
     * to the replay source: the missing file must be this segment, so an output failure
     * (a missing CDC index, or a missing link destination parent) is never hidden. The link
     * existence check throws a RuntimeException with no cause instead, identified by its
     * message; it can only be raised for the source.
     */
    private static boolean isMissingSegment(File file, Throwable e)
    {
        Throwable wrapper = e;
        for (Throwable cause = e.getCause(); cause != null; wrapper = cause, cause = cause.getCause())
        {
            if (cause instanceof NoSuchFileException)
            {
                NoSuchFileException missing = (NoSuchFileException) cause;
                if (wrapper instanceof FSWriteError)
                    return isMissingLinkSource(file, missing);
                return isMissingPath(file, missing.getFile());
            }
        }
        return e instanceof RuntimeException
               && e.getCause() == null
               && e.getMessage() != null
               && e.getMessage().startsWith("Tried to hard link to file that does not exist");
    }

    private static boolean isMissingPath(File file, String missing)
    {
        return missing != null && Paths.get(missing).equals(file.toPath());
    }

    /**
     * OpenJDK 11's Unix provider reports the link destination in getFile() and the source
     * in getOtherFile(), whichever path caused the failure, so the source alone does not
     * prove the link failed on the source: the destination parent must still exist.
     */
    private static boolean isMissingLinkSource(File file, NoSuchFileException missing)
    {
        if (isMissingPath(file, missing.getOtherFile()))
        {
            String destination = missing.getFile();
            return destination != null
                   && Paths.get(destination).getParent() != null
                   && Files.exists(Paths.get(destination).getParent());
        }
        return isMissingPath(file, missing.getFile());
    }

    private class CommitLogTestReader extends CommitLogReader
    {
        @Override
        protected void readMutation(CommitLogReadHandler handler,
                                    byte[] inputBuffer,
                                    int size,
                                    CommitLogPosition minPosition,
                                    final int entryLocation,
                                    final CommitLogDescriptor desc) throws IOException
        {
            RebufferingInputStream bufIn = new DataInputBuffer(inputBuffer, 0, size);
            Mutation mutation;
            try
            {
                mutation = Mutation.serializer.deserialize(bufIn, desc.getMessagingVersion(), DeserializationHelper.Flag.LOCAL);
                if (mutation.trackedByCDC())
                    sawCDCMutation = true;
            }
            catch (IOException e)
            {
                // Test fails.
                throw new AssertionError(e);
            }
        }
    }
}
