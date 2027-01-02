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
package com.github.dtprj.dongting.raft.impl;

import com.github.dtprj.dongting.log.DtLog;
import com.github.dtprj.dongting.log.DtLogs;
import com.github.dtprj.dongting.raft.RaftException;

import java.io.File;
import java.io.IOException;
import java.io.RandomAccessFile;
import java.nio.channels.FileChannel;
import java.nio.file.DirectoryIteratorException;
import java.nio.file.DirectoryStream;
import java.nio.file.Files;
import java.nio.file.NoSuchFileException;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.util.ArrayList;
import java.util.List;
import java.util.Locale;

/**
 * @author huangli
 */
public class FileUtil {
    private static final DtLog log = DtLogs.getLogger(FileUtil.class);
    private static final boolean SUPPORT_DIR_FORCE =
            !System.getProperty("os.name", "").toLowerCase(Locale.ROOT).startsWith("windows");

    public static File ensureDir(String dataDir) {
        File dir = new File(dataDir);
        return ensureDir(dir);
    }

    public static File ensureDir(File parentDir, String subDirName) {
        File dir = new File(parentDir, subDirName);
        return ensureDir(dir);
    }

    public static File ensureDir(File dir) {
        if (dir.isDirectory()) {
            return dir;
        }
        File parent = dir.getAbsoluteFile().getParentFile();
        if (parent != null) {
            ensureDir(parent);
        }
        if (!dir.mkdir()) {
            if (dir.isDirectory()) {
                return dir;
            }
            throw new RaftException("make dir failed: " + dir.getPath());
        }
        try {
            if (parent != null) {
                forceDir(parent);
            }
        } catch (IOException e) {
            // Don't let a retry mistake an unsynced mkdir for a completed one.
            if (!dir.delete()) {
                log.warn("failed to remove new directory: {}", dir);
            }
            throw new RaftException("force parent dir failed: " + dir.getPath(), e);
        }
        log.info("make dir: {}", dir.getPath());
        return dir;
    }

    // Returns an empty list if dir does not exist; other errors throw.
    public static List<File> listFiles(File dir) throws IOException {
        DirectoryStream<Path> ds;
        try {
            ds = Files.newDirectoryStream(dir.toPath());
        } catch (NoSuchFileException e) {
            return new ArrayList<>();
        }
        try (ds) {
            ArrayList<File> list = new ArrayList<>();
            try {
                for (Path p : ds) {
                    list.add(p.toFile());
                }
            } catch (DirectoryIteratorException e) {
                throw e.getCause();
            }
            return list;
        }
    }

    public static void preAllocate(File file, long size) throws IOException {
        try (RandomAccessFile raf = new RandomAccessFile(file, "rw")) {
            raf.setLength(size);
            raf.getFD().sync();
        }
        forceParentDir(file);
    }

    public static void forceParentDir(File file) throws IOException {
        File parent = file.getAbsoluteFile().getParentFile();
        if (parent != null) {
            forceDir(parent);
        }
    }

    public static void forceDir(File dir) throws IOException {
        if (SUPPORT_DIR_FORCE) {
            try (FileChannel ch = FileChannel.open(dir.toPath(), StandardOpenOption.READ)) {
                ch.force(true);
            }
        }
    }

    public static String baseName(File f) {
        String name = f.getName();
        int i = name.lastIndexOf('.');
        if (i > 0) {
            return name.substring(0, i);
        } else {
            return name;
        }
    }
}
