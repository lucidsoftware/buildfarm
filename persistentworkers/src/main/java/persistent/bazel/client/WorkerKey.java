// Copyright 2023-2025 The Buildfarm Authors. All rights reserved.
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//    https://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package persistent.bazel.client;

import com.google.common.base.Preconditions;
import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableMap;
import com.google.common.hash.HashCode;
import java.nio.file.Path;
import java.util.Objects;
import java.util.SortedMap;
import lombok.Getter;
import lombok.ToString;

/**
 * Based off of copy-pasting from Bazel's WorkerKey. Has less dependencies, but only ProtoBuf and
 * non-multiplex support.
 *
 * <p>Data container that uniquely identifies a kind of worker process.
 */
@ToString(onlyExplicitlyIncluded = true)
public final class WorkerKey {
  @Getter @ToString.Include private final ImmutableList<String> cmd;

  @Getter @ToString.Include private final ImmutableList<String> args;

  @Getter @ToString.Include private final ImmutableMap<String, String> env;

  @Getter @ToString.Include private final Path execRoot;

  /** Mnemonic of the worker; but we don't actually have the real action mnemonic */
  @Getter @ToString.Include private final String mnemonic;

  /**
   * In a remote persistent worker we don't want to eagerly throw away an existing worker if two
   * different clients have two different workers, so we include the tool inputs hash in the
   * WorkerKey so that different clients with different implementations can each have their own
   * remote persistent workers.
   */
  @Getter @ToString.Include private final HashCode workerFilesCombinedHash;

  /**
   * Worker files with the corresponding hash code.
   *
   * <p>These paths should be stable, so use relative paths (unless it's a universal absolute path
   * like /tmp/my_tools/...)
   */
  @Getter private final SortedMap<Path, HashCode> workerFilesWithHashes;

  @Getter private final ImmutableMap<Path, Path> toolSymlinks;

  @Getter private final Path toolRoot;

  /** If true, the workers run inside a sandbox. Returns true if workers are sandboxed. */
  @Getter private final boolean sandboxed;

  /** If true, the workers for this key are able to cancel work requests. */
  @Getter private final boolean cancellable;

  /**
   * Cached value for the hash of this key, because the value is expensive to calculate
   * (ImmutableMap and ImmutableList do not cache their hashcodes).
   */
  private final int hash;

  @Getter private final WorkerResources.Profile resourceProfile;

  public WorkerKey(
      ImmutableList<String> cmd,
      ImmutableList<String> args,
      ImmutableMap<String, String> env,
      Path execRoot,
      String mnemonic,
      HashCode workerFilesCombinedHash,
      SortedMap<Path, HashCode> workerFilesWithHashes,
      ImmutableMap<Path, Path> toolSymlinks,
      boolean sandboxed,
      boolean cancellable) {
    this(
        cmd,
        args,
        env,
        execRoot,
        mnemonic,
        workerFilesCombinedHash,
        workerFilesWithHashes,
        toolSymlinks,
        sandboxed,
        cancellable,
        WorkerResources.Profile.NONE);
  }

  private WorkerKey(
      ImmutableList<String> cmd,
      ImmutableList<String> args,
      ImmutableMap<String, String> env,
      Path execRoot,
      String mnemonic,
      HashCode workerFilesCombinedHash,
      SortedMap<Path, HashCode> workerFilesWithHashes,
      ImmutableMap<Path, Path> toolSymlinks,
      boolean sandboxed,
      boolean cancellable,
      WorkerResources.Profile resourceProfile) {
    this.resourceProfile = Objects.requireNonNull(resourceProfile);
    // Part of hash
    this.cmd = Preconditions.checkNotNull(cmd);
    this.args = Preconditions.checkNotNull(args);
    this.env = Preconditions.checkNotNull(env);
    this.execRoot = Preconditions.checkNotNull(execRoot);
    this.mnemonic = Preconditions.checkNotNull(mnemonic);
    this.sandboxed = sandboxed;
    this.cancellable = cancellable;
    this.workerFilesCombinedHash = Preconditions.checkNotNull(workerFilesCombinedHash);
    // Not part of hash
    this.workerFilesWithHashes = Preconditions.checkNotNull(workerFilesWithHashes);
    this.toolSymlinks = Preconditions.checkNotNull(toolSymlinks);
    this.toolRoot = execRoot.resolve(workerFilesCombinedHash.toString());

    this.hash = calculateHashCode();
  }

  public WorkerKey withResourceProfile(WorkerResources.Profile profile) {
    return new WorkerKey(
        cmd,
        args,
        env,
        execRoot,
        mnemonic,
        workerFilesCombinedHash,
        workerFilesWithHashes,
        toolSymlinks,
        sandboxed,
        cancellable,
        profile);
  }

  @Override
  public boolean equals(Object o) {
    if (this == o) {
      return true;
    }
    if (o == null || getClass() != o.getClass()) {
      return false;
    }

    WorkerKey workerKey = (WorkerKey) o;
    if (this.hash != workerKey.hash) {
      return false;
    }
    if (!cmd.equals(workerKey.cmd)) {
      return false;
    }
    if (!args.equals(workerKey.args)) {
      return false;
    }
    if (!cancellable == workerKey.cancellable) {
      return false;
    }
    if (!sandboxed == workerKey.sandboxed) {
      return false;
    }
    if (!env.equals(workerKey.env)) {
      return false;
    }
    if (!execRoot.equals(workerKey.execRoot)) {
      return false;
    }
    if (!workerFilesCombinedHash.equals(workerKey.workerFilesCombinedHash)) {
      return false;
    }
    return mnemonic.equals(workerKey.mnemonic)
        && resourceProfile.identity().equals(workerKey.resourceProfile.identity());
  }

  /** Since all fields involved in the {@code hashCode} are final, we cache the result. */
  @Override
  public int hashCode() {
    return hash;
  }

  private int calculateHashCode() {
    // Use the string representation of the protocolFormat because the hash of the same enum value
    // can vary across instances.
    return Objects.hash(
        cmd,
        args,
        env,
        execRoot,
        mnemonic,
        cancellable,
        sandboxed,
        workerFilesCombinedHash,
        resourceProfile.identity());
  }
}
