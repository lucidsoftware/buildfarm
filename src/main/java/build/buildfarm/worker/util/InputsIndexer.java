// Copyright 2023 The Buildfarm Authors. All rights reserved.
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//    http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package build.buildfarm.worker.util;

import build.bazel.remote.execution.v2.Digest;
import build.bazel.remote.execution.v2.Directory;
import build.bazel.remote.execution.v2.FileNode;
import build.bazel.remote.execution.v2.NodeProperty;
import build.buildfarm.common.DigestUtil;
import build.buildfarm.common.ProxyDirectoriesIndex;
import build.buildfarm.v1test.Tree;
import com.google.common.collect.ImmutableMap;
import com.google.devtools.build.lib.worker.WorkerProtocol.Input;
import java.nio.file.FileSystem;
import java.nio.file.Path;
import java.util.HashSet;
import java.util.Map;
import java.util.Set;

/**
 * Organizes action Inputs into files, extracting their paths, and differentiates tool inputs (e.g.
 * JavaBuilder, Scalac, etc.)
 *
 * <p>Indexes (and partitions) Inputs from an action's Merkle Tree.
 */
public class InputsIndexer {
  // See: https://github.com/bazelbuild/bazel/issues/10091
  public static final String BAZEL_TOOL_INPUT_MARKER = "bazel_tool_input";

  final Tree tree;
  final Map<Digest, Directory> proxyDirs;

  final FileSystem fs;

  final Path opRoot;

  ImmutableMap<Path, FileNode> files = null;
  private final Set<Path> directories = new HashSet<>();
  private ImmutableMap<Path, Path> symlinks;
  ImmutableMap<Path, Input> absPathInputs = null;
  ImmutableMap<Path, Long> inputSizes = null;
  ImmutableMap<Path, Input> toolInputs = null;

  public InputsIndexer(Tree tree, Path opRoot) {
    this.tree = tree;
    this.proxyDirs = new ProxyDirectoriesIndex(tree.getDirectoriesMap());
    this.opRoot = opRoot;
    this.fs = opRoot.getFileSystem();
  }

  // https://stackoverflow.com/questions/22611919/why-do-i-get-providermismatchexception-when-i-try-to-relativize-a-path-agains
  public Path pathTransform(final Path path) {
    Path ret = fs.getPath(path.isAbsolute() ? fs.getSeparator() : "");
    for (final Path component : path) ret = ret.resolve(component.getFileName().toString());
    return ret;
  }

  public ImmutableMap<Path, Input> getAllInputs() {
    if (absPathInputs == null) {
      ImmutableMap<Path, FileNode> relFiles = getAllFiles();
      ImmutableMap.Builder<Path, Input> inputs = ImmutableMap.builder();

      for (Map.Entry<Path, FileNode> pf : relFiles.entrySet()) {
        Path absPath = this.opRoot.resolve(pf.getKey()).normalize();
        inputs.put(absPath, inputFromFile(absPath, pf.getValue()));
      }
      absPathInputs = inputs.build();
    }
    return absPathInputs;
  }

  public ImmutableMap<Path, Input> getToolInputs() {
    if (toolInputs == null) {
      ImmutableMap<Path, FileNode> relFiles = getAllFiles();
      ImmutableMap.Builder<Path, Input> inputs = ImmutableMap.builder();

      for (Map.Entry<Path, FileNode> pf : relFiles.entrySet()) {
        FileNode fn = pf.getValue();
        if (isToolInput(fn)) {
          Path absPath = this.opRoot.resolve(pf.getKey());
          inputs.put(absPath, inputFromFile(absPath, fn));
        }
      }
      toolInputs = inputs.build();
    }
    return toolInputs;
  }

  /** True when an output would occupy an input path or traverse an input symlink. */
  public boolean conflictsWithOutput(Path path) {
    Path relative = pathTransform(path).normalize();
    if (getAllFiles().containsKey(relative) || directories.contains(relative)) {
      return true;
    }
    for (Path ancestor = relative; ancestor != null; ancestor = ancestor.getParent()) {
      if (symlinks.containsKey(ancestor)) {
        return true;
      }
    }
    return false;
  }

  /** Returns the action's relative symlinks, keyed by input-root-relative paths. */
  public ImmutableMap<Path, Path> getInputSymlinks() {
    getAllFiles();
    return symlinks;
  }

  /** Returns relative links whose targets are staged with the persistent worker's tool files. */
  public ImmutableMap<Path, Path> getToolSymlinks() {
    if (getInputSymlinks().isEmpty()) {
      return ImmutableMap.of();
    }

    Path root = opRoot.toAbsolutePath().normalize();
    Set<Path> toolTargets = new HashSet<>();
    for (Path tool : getToolInputs().keySet()) {
      for (Path path = tool.toAbsolutePath().normalize();
          path.startsWith(root) && !path.equals(root) && toolTargets.add(path);
          path = path.getParent()) {
        // A directory is staged when it contains a tool file.
      }
    }

    ImmutableMap.Builder<Path, Path> toolSymlinks = ImmutableMap.builder();
    symlinks.forEach(
        (link, target) -> {
          if (isStagedToolTarget(root, link, target, toolTargets)) {
            toolSymlinks.put(link, target);
          }
        });
    return toolSymlinks.build();
  }

  private boolean isStagedToolTarget(Path root, Path link, Path target, Set<Path> toolTargets) {
    Path parent = root.resolve(link).getParent();
    Path resolved = parent.resolve(target).normalize();
    if (!toolTargets.contains(resolved)) {
      return false;
    }

    // Check intermediate components before resolving "..", so a link never traverses
    // another symlink on the way to a tool file or directory.
    for (int i = 0; i < target.getNameCount() - 1; i++) {
      parent = parent.resolve(target.getName(i)).normalize();
      if (!parent.startsWith(root) || !directories.contains(root.relativize(parent))) {
        return false;
      }
    }
    return true;
  }

  /** Returns input sizes from the already-loaded Merkle tree without filesystem metadata calls. */
  public ImmutableMap<Path, Long> getInputSizes() {
    if (inputSizes == null) {
      ImmutableMap.Builder<Path, Long> sizes = ImmutableMap.builder();
      for (Map.Entry<Path, FileNode> pathAndFile : getAllFiles().entrySet()) {
        Path absPath = this.opRoot.resolve(pathAndFile.getKey()).normalize();
        sizes.put(absPath, pathAndFile.getValue().getDigest().getSizeBytes());
      }
      inputSizes = sizes.build();
    }
    return inputSizes;
  }

  private ImmutableMap<Path, FileNode> getAllFiles() {
    if (files == null) {
      ImmutableMap.Builder<Path, FileNode> accumulator = ImmutableMap.builder();
      Directory rootDir = proxyDirs.get(DigestUtil.toDigest(tree.getRootDigest()));

      Path fsRelative = fs.getPath(".");
      ImmutableMap.Builder<Path, Path> linkAccumulator = ImmutableMap.builder();
      collectInputs(fsRelative, rootDir, accumulator, linkAccumulator);
      files = accumulator.build();
      symlinks = linkAccumulator.build();
    }
    return files;
  }

  private Input inputFromFile(Path absPath, FileNode fileNode) {
    return Input.newBuilder()
        .setPath(absPath.toString())
        .setDigest(fileNode.getDigest().getHashBytes())
        .build();
  }

  private void collectInputs(
      Path dirPath,
      Directory dir,
      ImmutableMap.Builder<Path, FileNode> acc,
      ImmutableMap.Builder<Path, Path> linkAccumulator) {
    directories.add(dirPath.normalize());
    for (var link : dir.getSymlinksList()) {
      Path path = dirPath.resolve(link.getName()).normalize();
      Path target = fs.getPath(link.getTarget());
      if (isRelativeInputSymlink(path, target)) {
        linkAccumulator.put(path, target);
      }
    }
    dir.getFilesList()
        .forEach(
            fileNode -> {
              Path path = dirPath.resolve(fileNode.getName()).normalize();
              acc.put(path, fileNode);
            });

    // Recurse into subdirectories
    dir.getDirectoriesList()
        .forEach(
            dirNode ->
                collectInputs(
                    dirPath.resolve(dirNode.getName()),
                    this.proxyDirs.get(dirNode.getDigest()),
                    acc,
                    linkAccumulator));
  }

  private boolean isRelativeInputSymlink(Path path, Path target) {
    if (path.isAbsolute()
        || path.toString().isEmpty()
        || path.startsWith("..")
        || target.isAbsolute()
        || target.toString().isEmpty()) {
      return false;
    }

    // The server validates the declared symlink graph. Also check lexical containment
    // here before projecting the link from the action root into a reused worker root.
    Path resolved = path.getParent() == null ? fs.getPath("") : path.getParent();
    for (Path component : target) {
      resolved = resolved.resolve(component).normalize();
      if (resolved.startsWith("..")) {
        return false;
      }
    }
    return true;
  }

  private static boolean isToolInput(FileNode fileNode) {
    for (NodeProperty prop : fileNode.getNodeProperties().getPropertiesList()) {
      if (prop.getName().equals(BAZEL_TOOL_INPUT_MARKER)) {
        return true;
      }
    }
    return false;
  }
}
