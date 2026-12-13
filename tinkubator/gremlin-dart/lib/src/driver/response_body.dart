// Licensed to the Apache Software Foundation (ASF) under one
// or more contributor license agreements. See the NOTICE file
// distributed with this work for additional information
// regarding copyright ownership. The ASF licenses this file
// to you under the Apache License, Version 2.0 (the
// "License"); you may not use this file except in compliance
// with the License. You may obtain a copy of the License at
//
//   http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing,
// software distributed under the License is distributed on an
// "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
// KIND, either express or implied. See the License for the
// specific language governing permissions and limitations
// under the License.

// Reads a response body into a bounded queue as the GraphBinary reader
// consumes it. The package barrel does not export this file.

import 'dart:async';
import 'dart:convert';
import 'dart:io' show ZLibDecoder;
import 'dart:math' show min;
import 'dart:typed_data';

import 'package:meta/meta.dart';

import 'byte_queue.dart';

/// The body of one response, read from [source] into a [ByteQueue] of
/// blocks it owns, inflated first when the body is deflated.
///
/// Retained response storage is the sum of the backing-buffer sizes
/// (`buffer.lengthInBytes`, so a small view of a large buffer counts at full
/// size) of every response buffer this object still references when none of
/// its callbacks is running:
///
/// * (a) the queue's blocks, at most [queueBytes] (1 MiB);
/// * (b) a source chunk not yet fully copied because the queue filled, held
///   while the source is paused, at most `maxResponseBytes`;
/// * (c) inflater output not yet copied, at most [inflateSliceBytes] times
///   1032, deflate's largest expansion (264192 bytes).
///
/// So retained storage is at most `maxResponseBytes + 1 MiB + 264192`
/// bytes. On top of it comes the chunk `dart:io` is delivering, which
/// `dart:io` allocates and sizes before this code runs, so it is not capped
/// here. That chunk is never kept past its callback when its backing buffer
/// is larger than `maxResponseBytes`: the bytes the queue cannot take yet
/// are copied into a buffer of their own, and a chunk with more bytes than
/// `maxResponseBytes` fails the response. The partly decoded current result
/// is bounded separately, by `maxTopLevelValueBytes` and
/// `maxDecodedValues`.
class ResponseBody implements ByteSource {
  /// Most bytes the queue's blocks may take.
  static const int queueBytes = 1024 * 1024;

  /// Largest block the queue gets.
  static const int blockBytes = 64 * 1024;

  /// Bytes of compressed input fed to the inflater at a time.
  static const int inflateSliceBytes = 256;

  /// Most inflater output one slice can give: [inflateSliceBytes] at
  /// deflate's largest expansion, 1032:1.
  static const int inflatedSliceBytes = inflateSliceBytes * 1032;

  @override
  final ByteQueue queue = ByteQueue();

  /// What this body has held so far.
  @visibleForTesting
  final ResponseBodyProbe probe = ResponseBodyProbe();

  /// The most bytes the queue's blocks have taken so far.
  int get largestQueued => probe.largestQueued;

  final int _maxResponseBytes;
  final bool _deflate;
  final void Function()? _onAbort;
  late final StreamSubscription<List<int>> _subscription;
  late final ByteConversionSink? _inflater = _deflate
      ? ZLibDecoder().startChunkedConversion(_InflatedSink(_onInflated))
      : null;

  // The chunk the source is delivering, while its callback runs.
  List<int>? _inFlight;

  // (b): the source chunk being copied or inflated, and how far.
  List<int>? _held;
  int _heldOffset = 0;

  // (c): inflater output not yet copied, and how far into the first.
  final List<List<int>> _inflated = [];
  int _inflatedOffset = 0;

  // Body bytes after inflating, counted against maxResponseBytes.
  int _total = 0;

  // Inflater output of the slice being fed.
  int _sliceOutput = 0;
  bool _paused = false;
  bool _sourceDone = false;
  bool _discarding = false;
  bool _refillScheduled = false;
  Object? _error;
  StackTrace? _errorStack;
  Completer<bool>? _waiter;
  int _wanted = 0;
  final Completer<void> _done = Completer<void>();

  /// Starts reading [source]. With [deflate] the body is inflated as it
  /// arrives. A body past [maxResponseBytes] fails with a
  /// [FormatException]. [onAbort] runs when the body fails or is cancelled
  /// before its end, to destroy the socket it arrives on.
  ResponseBody(
    Stream<List<int>> source, {
    required bool deflate,
    required int maxResponseBytes,
    void Function()? onAbort,
  }) : _maxResponseBytes = maxResponseBytes,
       _deflate = deflate,
       _onAbort = onAbort {
    queue.onRelease = _scheduleRefill;
    _subscription = source.listen(
      _onData,
      onError: _onSourceError,
      onDone: _onSourceDone,
    );
  }

  @override
  Future<bool> fill(int count) {
    if (queue.length >= count) return Future.value(true);
    if (_error != null) return Future.error(_error!, _errorStack);
    if (_ended) return Future.value(false);
    _wanted = count;
    return (_waiter = Completer<bool>()).future;
  }

  /// Reads the whole body, at most `maxResponseBytes`, and returns it.
  Future<Uint8List> readAll() async {
    final bytes = BytesBuilder(copy: false);
    while (await fill(1)) {
      bytes.add(queue.read(queue.length));
    }
    return bytes.takeBytes();
  }

  /// Drops whatever else the body holds and completes once the source has
  /// ended, so its socket can be reused.
  Future<void> finish() {
    if (_error == null && !_sourceDone) {
      _discarding = true;
      _dropAll();
      _resume();
    }
    return _done.future.catchError((_) {});
  }

  /// Stops reading before the end of the body: cancels the source and
  /// destroys the socket.
  Future<void> cancel() async {
    if (_sourceDone || _error != null) return;
    _fail(StateError('response cancelled'), StackTrace.current);
  }

  bool get _ended => _sourceDone && _held == null && _inflated.isEmpty;

  void _onData(List<int> chunk) {
    probe._inFlight(_backingBytes(chunk));
    if (_discarding || _error != null) return;
    if (_inflater == null && !_count(chunk.length)) return;
    _held = chunk;
    _heldOffset = 0;
    _inFlight = chunk;
    try {
      _drain();
    } finally {
      _inFlight = null;
    }
    final held = _held;
    if (held != null && _error == null) _keep(held);
    _checkpoint();
  }

  // The queue is full and the chunk dart:io delivered is not all copied.
  // dart:io may deliver a small view of a large buffer, so a chunk whose
  // backing buffer is larger than maxResponseBytes is not kept: the bytes
  // left are copied into a buffer of their own. More bytes left than
  // maxResponseBytes fail the response.
  void _keep(List<int> held) {
    final left = held.length - _heldOffset;
    if (left > _maxResponseBytes) {
      _fail(
        FormatException(
          'GraphBinary response chunk of $left bytes at offset $_total is '
          'outside the read limit maxResponseBytes ($_maxResponseBytes)',
        ),
        StackTrace.current,
      );
    } else if (_backingBytes(held) > _maxResponseBytes) {
      _held = Uint8List(left)..setRange(0, left, held, _heldOffset);
      _heldOffset = 0;
    }
  }

  void _onSourceError(Object error, StackTrace stackTrace) {
    if (_discarding) return;
    _fail(error, stackTrace);
  }

  void _onSourceDone() {
    _sourceDone = true;
    if (_error == null && !_discarding) {
      try {
        _inflater?.close();
      } catch (e, s) {
        _fail(InflateException(e), s);
      }
      _drain();
    }
    _checkpoint();
    if (!_done.isCompleted) _done.complete();
    _wake();
  }

  // Adds the inflated length of a chunk to the body total; fails the body
  // when it goes past maxResponseBytes.
  bool _count(int length) {
    if (_total + length > _maxResponseBytes) {
      _fail(
        FormatException(
          'GraphBinary response size ${_total + length} at offset $_total is '
          'outside the read limit maxResponseBytes ($_maxResponseBytes)',
        ),
        StackTrace.current,
      );
      return false;
    }
    _total += length;
    return true;
  }

  // Moves held input into the queue as far as the queue has room, pausing
  // the source while something is still held and resuming it once nothing
  // is.
  void _drain() {
    _copyInflated();
    final held = _held;
    if (held != null && _inflated.isEmpty && _error == null) {
      final inflater = _inflater;
      if (inflater == null) {
        _heldOffset = _copy(held, _heldOffset);
      } else {
        while (_heldOffset < held.length &&
            _inflated.isEmpty &&
            _error == null &&
            queue.retainedBytes + inflatedSliceBytes <= queueBytes) {
          final end = min(_heldOffset + inflateSliceBytes, held.length);
          _sliceOutput = 0;
          try {
            inflater.addSlice(held, _heldOffset, end, false);
          } catch (e, s) {
            _fail(InflateException(e), s);
            return;
          }
          if (_sliceOutput > probe.largestSliceOutput) {
            probe.largestSliceOutput = _sliceOutput;
          }
          _sliceOutput = 0;
          _heldOffset = end;
        }
      }
      if (_heldOffset == held.length) _held = null;
    }
    if (_error != null) return;
    if (_held != null || _inflated.isNotEmpty) {
      if (!_paused) {
        _paused = true;
        _subscription.pause();
      }
    } else {
      _resume();
    }
    _wake();
  }

  void _resume() {
    if (_paused) {
      _paused = false;
      _subscription.resume();
    }
  }

  void _onInflated(List<int> output) {
    if (_error != null || _discarding) return;
    if (!_count(output.length)) return;
    _sliceOutput += output.length;
    if (_sourceDone) probe.outputAtClose += output.length;
    _inflated.add(output);
    probe._record(this);
    _copyInflated();
  }

  void _copyInflated() {
    while (_inflated.isNotEmpty) {
      final output = _inflated.first;
      _inflatedOffset = _copy(output, _inflatedOffset);
      if (_inflatedOffset < output.length) return;
      _inflated.removeAt(0);
      _inflatedOffset = 0;
    }
  }

  // Copies [source] from [offset] into new blocks of at most blockBytes
  // while the queue has room; returns how far it got.
  int _copy(List<int> source, int offset) {
    while (offset < source.length) {
      final room = queueBytes - queue.retainedBytes;
      if (room <= 0) break;
      final n = min(min(blockBytes, source.length - offset), room);
      queue.add(Uint8List(n)..setRange(0, n, source, offset));
      offset += n;
    }
    return offset;
  }

  // A block was consumed: record what is retained now, and refill the
  // queue once the reader's current read has returned.
  void _scheduleRefill() {
    _checkpoint();
    if (_refillScheduled) return;
    _refillScheduled = true;
    scheduleMicrotask(() {
      _refillScheduled = false;
      if (_error != null || _discarding) return;
      if (_held != null || _inflated.isNotEmpty) _drain();
      _checkpoint();
    });
  }

  void _wake() {
    final waiter = _waiter;
    if (waiter == null) return;
    if (_error != null) {
      _waiter = null;
      waiter.completeError(_error!, _errorStack);
    } else if (queue.length >= _wanted) {
      _waiter = null;
      waiter.complete(true);
    } else if (_ended) {
      _waiter = null;
      waiter.complete(false);
    }
  }

  void _fail(Object error, StackTrace stackTrace) {
    if (_error != null) return;
    _error = error;
    _errorStack = stackTrace;
    _dropAll();
    if (!_sourceDone) {
      unawaited(_subscription.cancel());
      _onAbort?.call();
    }
    _checkpoint();
    if (!_done.isCompleted) _done.completeError(error, stackTrace);
    _done.future.ignore();
    _wake();
  }

  void _dropAll() {
    queue.clear();
    _held = null;
    _inflated.clear();
  }

  void _checkpoint() => probe._record(this);

  static int _backingBytes(List<int> chunk) => chunk is TypedData
      ? (chunk as TypedData).buffer.lengthInBytes
      : chunk.length;
}

/// The inflater failed on the body's bytes.
class InflateException implements Exception {
  final Object cause;
  InflateException(this.cause);

  @override
  String toString() => 'InflateException: $cause';
}

/// What a [ResponseBody] has held, for tests.
class ResponseBodyProbe {
  /// The largest backing buffer of a chunk the source delivered, recorded
  /// when the chunk arrives, before any check or copy.
  int largestInFlight = 0;

  /// The largest retained total, (a) + (b) + (c), at any point recorded.
  int largestRetained = 0;

  /// The largest (a), the queue's blocks.
  int largestQueued = 0;

  /// The largest (b), the held source chunk.
  int largestHeld = 0;

  /// The retained total at the last point recorded.
  int retained = 0;

  /// The most inflater output one compressed slice gave while it was fed.
  int largestSliceOutput = 0;

  /// Inflater output given when the inflater was closed, after all input.
  int outputAtClose = 0;

  /// The backing buffers counted at the last point recorded.
  List<ByteBuffer> counted = const [];

  /// When set, every backing buffer counted at any point is passed to it.
  void Function(ByteBuffer buffer)? onCounted;

  void _inFlight(int bytes) {
    if (bytes > largestInFlight) largestInFlight = bytes;
  }

  void _record(ResponseBody body) {
    final buffers = <ByteBuffer>[];
    var queued = 0;
    for (final block in body.queue.blocks) {
      buffers.add(block.buffer);
      queued += block.buffer.lengthInBytes;
    }
    var held = 0;
    final chunk = body._held;
    // The chunk being delivered is not retained storage yet.
    if (chunk != null && !identical(chunk, body._inFlight)) {
      held = ResponseBody._backingBytes(chunk);
      if (chunk is TypedData) buffers.add((chunk as TypedData).buffer);
    }
    var inflated = 0;
    for (final output in body._inflated) {
      inflated += ResponseBody._backingBytes(output);
      if (output is TypedData) buffers.add((output as TypedData).buffer);
    }
    retained = queued + held + inflated;
    counted = buffers;
    final onCounted = this.onCounted;
    if (onCounted != null) buffers.forEach(onCounted);
    if (retained > largestRetained) largestRetained = retained;
    if (queued > largestQueued) largestQueued = queued;
    if (held > largestHeld) largestHeld = held;
  }
}

class _InflatedSink implements Sink<List<int>> {
  final void Function(List<int>) _target;
  _InflatedSink(this._target);

  @override
  void add(List<int> data) => _target(data);

  @override
  void close() {}
}
