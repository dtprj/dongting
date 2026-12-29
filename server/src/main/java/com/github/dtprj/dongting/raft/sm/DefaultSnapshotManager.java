/*
 * Copyright The Dongting Project
 *
 * The Dongting Project licenses this file to you under the Apache License,
 * version 2.0 (the "License"); you may not use this file except in compliance
 * with the License. You may obtain a copy of the License at:
 *
 *   https://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS, WITHOUT
 * WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied. See the
 * License for the specific language governing permissions and limitations
 * under the License.
 */
package com.github.dtprj.dongting.raft.sm;

import com.github.dtprj.dongting.buf.Buffers;
import com.github.dtprj.dongting.buf.RefBuffer;
import com.github.dtprj.dongting.buf.SimpleByteBufferPool;
import com.github.dtprj.dongting.common.Pair;
import com.github.dtprj.dongting.fiber.Fiber;
import com.github.dtprj.dongting.fiber.FiberCondition;
import com.github.dtprj.dongting.fiber.FiberFrame;
import com.github.dtprj.dongting.fiber.FiberFuture;
import com.github.dtprj.dongting.fiber.FiberGroup;
import com.github.dtprj.dongting.fiber.FrameCallResult;
import com.github.dtprj.dongting.fiber.SimpleFrame;
import com.github.dtprj.dongting.log.DtLog;
import com.github.dtprj.dongting.log.DtLogs;
import com.github.dtprj.dongting.raft.RaftException;
import com.github.dtprj.dongting.raft.impl.FileUtil;
import com.github.dtprj.dongting.raft.impl.RaftCancelException;
import com.github.dtprj.dongting.raft.RaftRole;
import com.github.dtprj.dongting.raft.impl.RaftStatusImpl;
import com.github.dtprj.dongting.raft.impl.RaftUtil;
import com.github.dtprj.dongting.raft.impl.SnapshotReader;
import com.github.dtprj.dongting.raft.server.GroupStopException;
import com.github.dtprj.dongting.raft.server.RaftGroupConfigEx;
import com.github.dtprj.dongting.raft.store.AsyncIoTask;
import com.github.dtprj.dongting.raft.store.DtFile;
import com.github.dtprj.dongting.raft.store.ForceFrame;
import com.github.dtprj.dongting.raft.store.StatusFile;

import java.io.File;
import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.file.OpenOption;
import java.nio.file.StandardOpenOption;
import java.text.SimpleDateFormat;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Date;
import java.util.Iterator;
import java.util.LinkedList;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ExecutorService;
import java.util.function.Supplier;
import java.util.zip.CRC32C;

/**
 * @author huangli
 */
public class DefaultSnapshotManager implements SnapshotManager {

    private static final DtLog log = DtLogs.getLogger(DefaultSnapshotManager.class);

    public static final String SNAPSHOT_DIR = "snapshot";

    private static final String DATA_SUFFIX = ".data";
    private static final String IDX_SUFFIX = ".idx";

    private static final String KEY_LAST_INDEX = "lastIncludedIndex";
    private static final String KEY_LAST_TERM = "lastIncludedTerm";
    private static final String KEY_MEMBERS = "members";
    private static final String KEY_OBSERVERS = "observers";
    private static final String KEY_PREPARED_MEMBERS = "preparedMembers";
    private static final String KEY_PREPARED_OBSERVERS = "preparedObservers";
    private static final String KEY_LAST_CONFIG_CHANGE_INDEX = "lastConfigChangeIndex";
    private static final String KEY_BUFFER_SIZE = "bufferSize";
    private static final String KEY_DATA_FILE_SIZE = "dataFileSize";
    private static final String KEY_NEXT_ID = "nextSnapshotId";

    private final RaftGroupConfigEx groupConfig;
    private final ExecutorService ioExecutor;
    private final RaftStatusImpl raftStatus;
    private final StateMachine stateMachine;
    private final Supplier<FiberFuture<Snapshot>> snapshotCreator;

    private final SaveSnapshotLoopFrame saveLoopFrame;

    private long nextId = 1;
    private final File snapshotDir;

    static class FileSnapshotInfo {
        final File idxFile;
        final File dataFile;

        long lastIncludeIndex;

        SnapshotInfo si;
        int bufferSize;
        long dataFileSize;

        final ArrayList<FileSnapshot> openReads = new ArrayList<>();
        // in-flight opens and reads
        int busy;
        // set when open/parse/read failed (any exception), never selected again
        boolean bad;

        boolean closing;
        final FiberCondition busyCond;

        FileSnapshotInfo(File idxFile, File dataFile, FiberGroup fiberGroup) {
            this.idxFile = idxFile;
            this.dataFile = dataFile;
            this.busyCond = fiberGroup.newCondition("snapshotBusy");
        }

        void loadMetadata(Map<String, String> p) {
            bufferSize = Integer.parseInt(p.get(KEY_BUFFER_SIZE));
            dataFileSize = Long.parseLong(p.get(KEY_DATA_FILE_SIZE));
            si = parseSnapshotInfo(p, lastIncludeIndex);
        }
    }

    final LinkedList<FileSnapshotInfo> savedSnapshots = new LinkedList<>();
    private final LinkedList<Pair<Long, FiberFuture<Long>>> saveRequest = new LinkedList<>();

    public DefaultSnapshotManager(RaftGroupConfigEx groupConfig, StateMachine stateMachine,
                                  Supplier<FiberFuture<Snapshot>> snapshotCreator) {
        this.groupConfig = groupConfig;
        this.ioExecutor = groupConfig.blockIoExecutor;
        this.raftStatus = (RaftStatusImpl) groupConfig.raftStatus;
        this.stateMachine = stateMachine;
        this.snapshotCreator = snapshotCreator;
        this.snapshotDir = new File(groupConfig.dataDir, SNAPSHOT_DIR);
        this.saveLoopFrame = new SaveSnapshotLoopFrame();
    }

    @Override
    public FiberFrame<Snapshot> init() {
        return new InitFrame();
    }

    private class InitFrame extends FiberFrame<Snapshot> {

        private StatusFile currentStatusFile;

        @Override
        public FrameCallResult execute(Void input) throws IOException {
            FileUtil.ensureDir(snapshotDir);
            if (raftStatus.installSnapshot) {
                // the logs are deleted and will be reinstalled, so all saved snapshots are useless
                log.info("in install snapshot state, delete all saved snapshots, groupId={}", groupConfig.groupId);
                File[] all = snapshotDir.listFiles();
                if (all != null) {
                    for (File f : all) {
                        deleteInIoExecutor(f);
                    }
                }
                setResult(null);
                return Fiber.frameReturn();
            }
            File[] files = snapshotDir.listFiles(f -> f.isFile() && f.getName().endsWith(IDX_SUFFIX));
            if (files == null || files.length == 0) {
                setResult(null);
                return Fiber.frameReturn();
            }
            Arrays.sort(files);
            for (int i = files.length - 1; i >= 0; i--) {
                File f = files[i];
                String baseName = FileUtil.baseName(f);
                File dataFile = new File(snapshotDir, baseName + DATA_SUFFIX);
                if (f.length() == 0) {
                    log.warn("empty status file: {}", f.getPath());
                    deleteInIoExecutor(f);
                    deleteInIoExecutor(dataFile);
                    continue;
                }
                if (dataFile.exists()) {
                    FileSnapshotInfo fsi = new FileSnapshotInfo(f, dataFile, groupConfig.fiberGroup);
                    savedSnapshots.addFirst(fsi);
                } else {
                    log.error("missing data file: {}", f.getPath());
                    deleteInIoExecutor(f);
                }
            }
            if (savedSnapshots.isEmpty()) {
                log.warn("no saved snapshot found");
                setResult(null);
                return Fiber.frameReturn();
            }

            return loadIdxInfo(savedSnapshots.iterator());
        }

        private FrameCallResult loadIdxInfo(Iterator<FileSnapshotInfo> it) throws IOException {
            if (it.hasNext()) {
                FileSnapshotInfo fsi = it.next();
                log.info("load snapshot info: {}", fsi.idxFile);

                currentStatusFile = new StatusFile(fsi.idxFile, groupConfig);

                return Fiber.call(currentStatusFile.init(), v -> afterStatusFileInit(it, fsi));
            } else {
                FileSnapshotInfo last = savedSnapshots.getLast();
                log.info("open snapshot file {}", last.dataFile);
                FileSnapshot s = new FileSnapshot(groupConfig, last);
                s.syncOpen();
                raftStatus.reservedSnapshotIndex = computeReservedSnapshotIndex();
                setResult(s);
                return Fiber.frameReturn();
            }
        }

        private FrameCallResult afterStatusFileInit(Iterator<FileSnapshotInfo> it, FileSnapshotInfo fsi) throws IOException {
            Map<String, String> p = currentStatusFile.getProperties();
            fsi.lastIncludeIndex = Long.parseLong(p.get(KEY_LAST_INDEX));

            if (!it.hasNext()) {
                nextId = Long.parseLong(p.get(KEY_NEXT_ID));
                fsi.loadMetadata(p);
            }

            currentStatusFile = null;

            return loadIdxInfo(it);
        }
    }

    private static SnapshotInfo parseSnapshotInfo(Map<String, String> p, long lastIncludeIndex) {
        int lastTerm = Integer.parseInt(p.get(KEY_LAST_TERM));
        Set<Integer> members = RaftUtil.strToIdSet(p.get(KEY_MEMBERS));
        Set<Integer> observers = RaftUtil.strToIdSet(p.get(KEY_OBSERVERS));
        Set<Integer> preparedMembers = RaftUtil.strToIdSet(p.get(KEY_PREPARED_MEMBERS));
        Set<Integer> preparedObservers = RaftUtil.strToIdSet(p.get(KEY_PREPARED_OBSERVERS));
        long lastConfigChangeIndex = Long.parseLong(p.get(KEY_LAST_CONFIG_CHANGE_INDEX));
        return new SnapshotInfo(lastIncludeIndex, lastTerm, members, observers, preparedMembers,
                preparedObservers, lastConfigChangeIndex);
    }

    @Override
    public FiberFrame<Void> recover(Snapshot snapshot) {
        return new RecoverFiberFrame(groupConfig, stateMachine, (FileSnapshot) snapshot);
    }

    private void deleteInIoExecutor(File f) {
        ioExecutor.submit(() -> {
            if (f != null && f.exists()) {
                log.info("delete file: {}", f.getPath());
                if (!f.delete()) {
                    log.error("delete file failed: {}", f.getPath());
                }
            }
        });
    }

    FiberFrame<Void> deleteOldFiles() {
        return createDeleteSnapshotsFrame(false);
    }

    private FiberFrame<Void> createDeleteSnapshotsFrame(boolean all) {
        return new SimpleFrame<>("deleteSnapshots", frame -> {
            FileSnapshotInfo fsi = all ? savedSnapshots.peekFirst() : pickNextToDelete();
            if (fsi == null) {
                raftStatus.reservedSnapshotIndex = all ? 0 : computeReservedSnapshotIndex();
                return Fiber.frameReturn();
            }
            savedSnapshots.removeFirst();
            return Fiber.call(createCloseReadersAndDeleteFrame(fsi), frame);
        });
    }

    private FileSnapshotInfo pickNextToDelete() {
        if (savedSnapshots.isEmpty()) {
            return null;
        }
        int keep = groupConfig.maxKeepSnapshots;
        if (keep <= 0) {
            // no count limit: delete only if its logs are all deleted; size > 1 keeps the latest
            if (savedSnapshots.size() > 1
                    && savedSnapshots.getFirst().lastIncludeIndex < raftStatus.firstValidIndex) {
                return savedSnapshots.getFirst();
            }
            return null;
        }
        return savedSnapshots.size() > keep ? savedSnapshots.getFirst() : null;
    }

    private FiberFrame<Void> createCloseReadersAndDeleteFrame(FileSnapshotInfo fsi) {
        return new SimpleFrame<>("closeReadersAndDelete", frame -> {
            fsi.closing = true;
            if (fsi.busy > 0) {
                return fsi.busyCond.await(frame);
            }
            // doClose removes the handle from openReads
            while (!fsi.openReads.isEmpty()) {
                fsi.openReads.get(0).close();
            }
            deleteInIoExecutor(fsi.dataFile);
            deleteInIoExecutor(fsi.idxFile);
            return Fiber.frameReturn();
        });
    }

    private long computeReservedSnapshotIndex() {
        if (savedSnapshots.isEmpty()) {
            return 0;
        }
        int keep = groupConfig.maxKeepSnapshots;
        if (keep <= 0) {
            return savedSnapshots.getLast().lastIncludeIndex;
        }
        return savedSnapshots.get(Math.max(0, savedSnapshots.size() - keep)).lastIncludeIndex;
    }

    @Override
    public FiberFrame<Void> deleteAll() {
        return createDeleteSnapshotsFrame(true);
    }

    @Override
    public FiberFrame<Snapshot> openSnapshotForInstall() {
        return new OpenForInstallFrame();
    }

    private class OpenForInstallFrame extends FiberFrame<Snapshot> {
        private FileSnapshotInfo fsi;
        private FileSnapshot snapshot;
        private boolean success;

        @Override
        public FrameCallResult execute(Void input) {
            if (raftStatus.installSnapshot || raftStatus.getRole() != RaftRole.leader) {
                setResult(null);
                return Fiber.frameReturn();
            }
            if (groupConfig.installOldestSnapshot) {
                for (FileSnapshotInfo s : savedSnapshots) {
                    if (!s.bad && s.lastIncludeIndex >= raftStatus.firstValidIndex) {
                        fsi = s;
                        break;
                    }
                }
            }
            if (fsi == null) {
                return snapshotCreator.get().await(this::justReturn);
            }
            fsi.busy++;
            if (fsi.si != null) {
                return openIt();
            }
            StatusFile statusFile = new StatusFile(fsi.idxFile, groupConfig);
            return Fiber.call(statusFile.init(), v -> afterParse(statusFile));
        }

        private FrameCallResult afterParse(StatusFile statusFile) {
            fsi.loadMetadata(statusFile.getProperties());
            return openIt();
        }

        private FrameCallResult openIt() {
            if (fsi.bufferSize > groupConfig.replicateSnapshotBufferSize) {
                if (!fsi.bad) {
                    fsi.bad = true;
                    log.warn("snapshot bufferSize {} exceeds replicateSnapshotBufferSize {}, mark bad: {}",
                            fsi.bufferSize, groupConfig.replicateSnapshotBufferSize, fsi.dataFile.getPath());
                }
                setResult(null);
                return Fiber.frameReturn();
            }
            snapshot = new FileSnapshot(groupConfig, fsi);
            return snapshot.asyncOpen().await(this::afterOpen);
        }

        private FrameCallResult afterOpen(Void v) {
            success = true;
            setResult(snapshot);
            return Fiber.frameReturn();
        }

        @Override
        protected FrameCallResult handle(Throwable ex) throws Throwable {
            if (fsi != null && !fsi.bad) {
                // blacklist on any failure, including transient io errors and cancel
                fsi.bad = true;
                log.warn("mark snapshot bad: {}, {}", fsi.dataFile.getPath(), ex.toString());
            }
            throw ex;
        }

        @Override
        protected FrameCallResult doFinally() {
            if (fsi != null && --fsi.busy == 0) {
                fsi.busyCond.signalAll();
            }
            if (!success && snapshot != null) {
                snapshot.close();
            }
            return Fiber.frameReturn();
        }
    }

    @Override
    public void startFiber() {
        Fiber f = new Fiber("save-snapshot-" + groupConfig.groupId, groupConfig.fiberGroup,
                saveLoopFrame);
        f.start();
    }

    @Override
    public void stopFiber() {
        saveLoopFrame.stopLoop = true;
        saveLoopFrame.saveSnapshotCond.signal();
        clearPendingSaveRequests();
    }

    private void clearPendingSaveRequests() {
        Pair<Long, FiberFuture<Long>> req;
        while ((req = saveRequest.pollFirst()) != null) {
            req.getRight().completeExceptionally(new GroupStopException());
        }
    }

    class SaveSnapshotLoopFrame extends FiberFrame<Void> {

        final FiberCondition saveSnapshotCond;
        private boolean stopLoop;

        @Override
        protected FrameCallResult handle(Throwable ex) throws Throwable {
            throw Fiber.fatal(ex);
        }

        @Override
        protected FrameCallResult doFinally() throws Throwable {
            clearPendingSaveRequests();
            return Fiber.frameReturn();
        }

        SaveSnapshotLoopFrame() {
            this.saveSnapshotCond = groupConfig.fiberGroup.newCondition("saveSnapshotLoop");
        }

        @Override
        public FrameCallResult execute(Void input) throws Throwable {
            if (stopLoop || raftStatus.isFatalError()) {
                return Fiber.frameReturn();
            }
            return Fiber.call(deleteOldFiles(), this::afterDeleteOldFiles);
        }

        private FrameCallResult afterDeleteOldFiles(Void v) {
            if (stopLoop || raftStatus.isFatalError()) {
                return Fiber.frameReturn();
            }
            if (saveRequest.isEmpty()) {
                return saveSnapshotCond.await(groupConfig.saveSnapshotSeconds * 1000L, this::doSave);
            } else {
                return doSave(null);
            }
        }

        private FrameCallResult doSave(Void unused) {
            if (stopLoop || raftStatus.isFatalError()) {
                return Fiber.frameReturn();
            }
            SaveFrame f = new SaveFrame(nextId++);
            return Fiber.call(f, this);
        }

    }

    @Override
    public FiberFuture<Long> saveSnapshot() {
        FiberFuture<Long> f = groupConfig.fiberGroup.newFuture("saveSnapshot-" + groupConfig.groupId);
        if (saveLoopFrame.stopLoop) {
            f.completeExceptionally(new GroupStopException());
        } else if (raftStatus.isFatalError()) {
            f.completeExceptionally(new RaftException("in fatal status"));
        } else {
            saveRequest.addLast(new Pair<>(raftStatus.getLastApplied(), f));
            saveLoopFrame.saveSnapshotCond.signal();
        }
        return f;
    }

    private class SaveFrame extends FiberFrame<Void> {
        private final long startTime = System.currentTimeMillis();

        private final CRC32C crc32c = new CRC32C();

        private final LinkedList<Pair<Long, FiberFuture<Long>>> currentProcessSaveRequests = new LinkedList<>();

        private final int bufferSize = groupConfig.diskSnapshotBufferSize;
        private final long id;
        private Buffers buffers;


        private DtFile newDataFile;

        private File newIdxFile;
        private StatusFile statusFile;

        private Snapshot readSnapshot;
        private FileSnapshotInfo fileSnapshot;

        private long currentWritePos;
        private long dataFileSize;

        private boolean success;
        private boolean cancel;

        public SaveFrame(long id) {
            currentProcessSaveRequests.addAll(saveRequest);
            saveRequest.clear();
            this.id = id;
        }

        @Override
        protected FrameCallResult handle(Throwable ex) {
            if (ex instanceof RaftCancelException) {
                log.warn("save snapshot task is cancelled");
            } else {
                log.error("save snapshot failed", ex);
            }
            complete(ex);
            return Fiber.frameReturn();
        }

        @Override
        protected FrameCallResult doFinally() {
            if (newDataFile != null) {
                newDataFile.destroy();
            }
            if (readSnapshot != null) {
                readSnapshot.close();
            }
            if (!success) {
                if (cancel) {
                    complete(new RaftCancelException("save snapshot task is cancelled"));
                }
                if (!currentProcessSaveRequests.isEmpty()) {
                    // should not happen
                    complete(new RaftException("save snapshot task failed"));
                }
                if (newDataFile != null) {
                    deleteInIoExecutor(newDataFile.getFile());
                }
                if (newIdxFile != null) {
                    deleteInIoExecutor(newIdxFile);
                }
            } else {
                complete(null);
            }
            return Fiber.frameReturn();
        }

        @Override
        public FrameCallResult execute(Void input) {
            if (checkCancel()) {
                return Fiber.frameReturn();
            }
            this.buffers = getFiberGroup().buffers;
            FiberFuture<Snapshot> f = snapshotCreator.get();
            return f.await(this::afterTakeSnapshot);
        }

        private FrameCallResult afterTakeSnapshot(Snapshot snapshot) {
            this.readSnapshot = snapshot;
            SnapshotInfo snapshotInfo = snapshot.getSnapshotInfo();
            log.info("begin save snapshot {}. groupId={}, lastIndex={}, lastTerm={}", id,
                    groupConfig.groupId, snapshotInfo.lastIncludedIndex, snapshotInfo.lastIncludedTerm);

            SimpleDateFormat sdf = new SimpleDateFormat("yyyyMMdd_HHmmss");
            String baseName = sdf.format(new Date()) + "_" + id;
            FileUtil.ensureDir(snapshotDir);
            File dataFile = new File(snapshotDir, baseName + DATA_SUFFIX);
            this.newIdxFile = new File(snapshotDir, baseName + IDX_SUFFIX);

            Set<OpenOption> options = Set.of(StandardOpenOption.CREATE_NEW, StandardOpenOption.WRITE);
            this.newDataFile = new DtFile(dataFile, groupConfig.fiberGroup, options, ioExecutor);
            return newDataFile.ensureOpen().await(this::afterDataFileOpen);
        }

        private FrameCallResult afterDataFileOpen(Void v) {
            int readConcurrency = groupConfig.snapshotConcurrency;
            int writeConcurrency = groupConfig.diskSnapshotConcurrency;
            SnapshotReader reader = new SnapshotReader(readSnapshot, readConcurrency, writeConcurrency,
                    this::writeCallback, this::checkCancel, this::createBuffer);
            return Fiber.call(reader, this::finishDataFile);
        }

        private RefBuffer createBuffer() {
            RefBuffer buf = buffers.borrowDirect(bufferSize);
            buf.getBuffer().position(4);
            buf.getBuffer().limit(bufferSize - 4);
            return buf;
        }

        private FiberFuture<Void> writeCallback(RefBuffer rb, Integer readBytes) {
            crc32c.reset();
            ByteBuffer buf = rb.getBuffer();
            buf.clear();
            int size = readBytes;
            buf.putInt(0, size);
            RaftUtil.updateCrc(crc32c, buf, 0, size + 4);
            buf.putInt(size + 4, (int) crc32c.getValue());
            buf.position(0);
            buf.limit(size + 8);
            AsyncIoTask writeTask = new AsyncIoTask(groupConfig.fiberGroup, newDataFile);
            // Blocks have a fixed stride, but the last block is not padded.
            dataFileSize = currentWritePos + buf.remaining();
            FiberFuture<Void> writeFuture = writeTask.write(buf, currentWritePos);
            currentWritePos += bufferSize;
            writeFuture.registerCallback((v, ex) -> rb.release());
            return writeFuture;
        }

        private boolean checkCancel() {
            // do not check isGroupShouldStopPlain() here

            if (raftStatus.installSnapshot || raftStatus.isFatalError()) {
                if (!cancel) {
                    log.warn("cancel save snapshot task, install={}, fatal={}",
                            raftStatus.installSnapshot, raftStatus.isFatalError());
                    cancel = true;
                }
                return true;
            }
            return false;
        }

        private FrameCallResult finishDataFile(Void v) {
            if (checkCancel()) {
                return Fiber.frameReturn();
            }
            ForceFrame ff = new ForceFrame(newDataFile, ioExecutor, true);
            return Fiber.call(ff, this::writeIdxFile);
        }

        private FrameCallResult writeIdxFile(Void v) {
            if (checkCancel()) {
                return Fiber.frameReturn();
            }
            log.info("snapshot {} data file write success: {}", id, newDataFile.getFile().getPath());

            statusFile = new StatusFile(newIdxFile, groupConfig);
            return Fiber.call(statusFile.init(), this::saveIdxFile);
        }

        private FrameCallResult saveIdxFile(Void unused) {
            SnapshotInfo si = readSnapshot.getSnapshotInfo();
            Map<String, String> p = statusFile.getProperties();
            p.put(KEY_LAST_INDEX, String.valueOf(si.lastIncludedIndex));
            p.put(KEY_LAST_TERM, String.valueOf(si.lastIncludedTerm));
            p.put(KEY_MEMBERS, RaftUtil.setToStr(si.members));
            p.put(KEY_OBSERVERS, RaftUtil.setToStr(si.observers));
            p.put(KEY_PREPARED_MEMBERS, RaftUtil.setToStr(si.preparedMembers));
            p.put(KEY_PREPARED_OBSERVERS, RaftUtil.setToStr(si.preparedObservers));
            p.put(KEY_LAST_CONFIG_CHANGE_INDEX, String.valueOf(si.lastConfigChangeIndex));
            p.put(KEY_BUFFER_SIZE, String.valueOf(bufferSize));
            p.put(KEY_DATA_FILE_SIZE, String.valueOf(dataFileSize));
            p.put(KEY_NEXT_ID, String.valueOf(id + 1));

            fileSnapshot = new FileSnapshotInfo(newIdxFile, newDataFile.getFile(), groupConfig.fiberGroup);
            fileSnapshot.lastIncludeIndex = readSnapshot.getSnapshotInfo().lastIncludedIndex;

            // just for human reading
            SimpleDateFormat sdf = new SimpleDateFormat("yyyy-MM-dd HH:mm:ss,SSS");
            statusFile.getProperties().put("saveStartTime", sdf.format(new Date(startTime)));
            statusFile.getProperties().put("saveEndTime", sdf.format(new Date()));

            return statusFile.update().await(this::finish2);
        }

        private FrameCallResult finish2(Void unused) {
            if (checkCancel()) {
                return Fiber.frameReturn();
            }
            success = true;
            log.info("snapshot status file write success: {}", newIdxFile.getPath());
            savedSnapshots.addLast(fileSnapshot);

            return Fiber.frameReturn();
        }

        private void complete(Throwable ex) {
            for (Pair<Long, FiberFuture<Long>> req : currentProcessSaveRequests) {
                if (ex != null) {
                    req.getRight().completeExceptionally(ex);
                } else {
                    if (readSnapshot == null) {
                        // should not happen
                        req.getRight().completeExceptionally(new RaftException("readSnapshot is null"));
                    } else {
                        long raftIndex = readSnapshot.getSnapshotInfo().lastIncludedIndex;
                        req.getRight().complete(raftIndex);
                    }
                }
            }
            currentProcessSaveRequests.clear();
        }
    }

}

class RecoverFiberFrame extends FiberFrame<Void> {

    private final StateMachine stateMachine;
    private final RaftGroupConfigEx groupConfig;
    private final FileSnapshot snapshot;

    private final Supplier<RefBuffer> bufferCreator;

    private long offset;

    public RecoverFiberFrame(RaftGroupConfigEx groupConfig, StateMachine stateMachine, FileSnapshot snapshot) {
        this.stateMachine = stateMachine;
        this.groupConfig = groupConfig;
        this.snapshot = snapshot;
        Buffers buffers = groupConfig.fiberGroup.buffers;
        this.bufferCreator = () -> {
            int s = snapshot.fsi.bufferSize;
            RefBuffer rb = buffers.borrowDirect(s);
            rb.getBuffer().limit(s);
            return rb;
        };
    }

    @Override
    protected FrameCallResult doFinally() {
        if (snapshot != null) {
            snapshot.close();
        }
        return Fiber.frameReturn();
    }

    @Override
    public FrameCallResult execute(Void input) {
        return stateMachine.startInstall(false).await(this::afterStartInstall);
    }

    private FrameCallResult afterStartInstall(Void v) {
        int readConcurrency = groupConfig.diskSnapshotConcurrency;
        int writeConcurrency = groupConfig.snapshotConcurrency;
        SnapshotReader reader = new SnapshotReader(snapshot, readConcurrency, writeConcurrency, this::apply,
                this::isGroupShouldStopPlain, bufferCreator);
        return Fiber.call(reader, this::finish);
    }

    private FiberFuture<Void> apply(RefBuffer rb, Integer readBytes) {
        SnapshotInfo si = snapshot.getSnapshotInfo();
        FiberFuture<Void> f = stateMachine.installSnapshot(si.lastIncludedIndex, si.lastIncludedTerm,
                offset, false, rb.getBuffer());
        offset += readBytes;
        f.registerCallback((v, ex) -> rb.release());
        return f;
    }

    private FrameCallResult finish(Void v) {
        SnapshotInfo si = snapshot.getSnapshotInfo();
        FiberFuture<Void> f = stateMachine.installSnapshot(si.lastIncludedIndex, si.lastIncludedTerm,
                offset, true, SimpleByteBufferPool.EMPTY_BUFFER);
        return f.await(this::justReturn);
    }

}
