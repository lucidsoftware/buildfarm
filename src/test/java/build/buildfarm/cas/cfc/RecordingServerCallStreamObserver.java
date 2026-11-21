// Copyright 2026 The Buildfarm Authors. All rights reserved.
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

package build.buildfarm.cas.cfc;

import com.google.common.util.concurrent.SettableFuture;
import com.google.protobuf.ByteString;
import io.grpc.stub.ServerCallStreamObserver;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Consumer;

/**
 * A server call observer for {@code CASFileCache.get} that records what it receives. The test
 * decides when the call is ready and drives the ready and cancel handlers itself, as gRPC would.
 */
final class RecordingServerCallStreamObserver extends ServerCallStreamObserver<ByteString> {
  private final ByteString.Output output = ByteString.newOutput();
  private final AtomicInteger onNextCount = new AtomicInteger();
  private final AtomicInteger onErrorCount = new AtomicInteger();
  private final AtomicInteger onCompletedCount = new AtomicInteger();
  private final SettableFuture<Void> completed = SettableFuture.create();
  private volatile boolean ready;
  private volatile boolean cancelled = false;
  private volatile Runnable onReadyHandler;
  private volatile Runnable onCancelHandler;
  private volatile Throwable error;
  private volatile Consumer<ByteString> onNextHook = chunk -> {};

  RecordingServerCallStreamObserver(boolean ready) {
    this.ready = ready;
  }

  void setReady(boolean ready) {
    this.ready = ready;
  }

  /** Runs after each chunk is recorded, e.g. to make the call not ready. */
  void setOnNextHook(Consumer<ByteString> onNextHook) {
    this.onNextHook = onNextHook;
  }

  /** Runs the captured ready handler, as gRPC does when the call becomes ready. */
  void runOnReady() {
    onReadyHandler.run();
  }

  /** Marks the call cancelled and runs the captured cancel handler, as gRPC does. */
  void cancel() {
    cancelled = true;
    Runnable handler = onCancelHandler;
    if (handler != null) {
      handler.run();
    }
  }

  Runnable onReadyHandler() {
    return onReadyHandler;
  }

  Runnable onCancelHandler() {
    return onCancelHandler;
  }

  ByteString output() {
    synchronized (output) {
      return output.toByteString();
    }
  }

  int onNextCount() {
    return onNextCount.get();
  }

  int onErrorCount() {
    return onErrorCount.get();
  }

  int onCompletedCount() {
    return onCompletedCount.get();
  }

  /** The exact object passed to onError, or null. */
  Throwable error() {
    return error;
  }

  /** Completes on onCompleted and fails with the onError argument. */
  SettableFuture<Void> completed() {
    return completed;
  }

  @Override
  public boolean isCancelled() {
    return cancelled;
  }

  @Override
  public void setOnCancelHandler(Runnable onCancelHandler) {
    this.onCancelHandler = onCancelHandler;
  }

  @Override
  public void setCompression(String compression) {}

  @Override
  public boolean isReady() {
    return ready;
  }

  @Override
  public void setOnReadyHandler(Runnable onReadyHandler) {
    this.onReadyHandler = onReadyHandler;
  }

  @Override
  public void disableAutoInboundFlowControl() {}

  @Override
  public void request(int count) {}

  @Override
  public void setMessageCompression(boolean enable) {}

  @Override
  public void onNext(ByteString value) {
    onNextCount.incrementAndGet();
    synchronized (output) {
      output.write(value.toByteArray(), 0, value.size());
    }
    onNextHook.accept(value);
  }

  @Override
  public void onError(Throwable t) {
    onErrorCount.incrementAndGet();
    error = t;
    completed.setException(t);
  }

  @Override
  public void onCompleted() {
    onCompletedCount.incrementAndGet();
    completed.set(null);
  }
}
