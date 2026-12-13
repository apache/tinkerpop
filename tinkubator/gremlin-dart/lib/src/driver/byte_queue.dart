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

// The bytes of a response the GraphBinary reader has not consumed yet. The
// package barrel does not export this file.

import 'dart:collection';
import 'dart:typed_data';

/// Where the GraphBinary reader takes its bytes from: a [queue] of the bytes
/// that have arrived, refilled by [fill].
abstract interface class ByteSource {
  /// The bytes that have arrived and are not consumed yet.
  ByteQueue get queue;

  /// Completes with true once [queue] holds at least [count] bytes, and with
  /// false when the body ended before that. Completes with an error when the
  /// body failed.
  Future<bool> fill(int count);
}

/// A [ByteSource] over a body that is already in memory.
class BufferSource implements ByteSource {
  @override
  final ByteQueue queue = ByteQueue();

  BufferSource(Uint8List bytes) {
    queue.add(bytes);
  }

  @override
  Future<bool> fill(int count) async => queue.length >= count;
}

/// A FIFO of byte blocks, consumed from the front.
///
/// A block is kept until its last byte is consumed, so [retainedBytes], the
/// sum of the backing-buffer sizes of the blocks held, can be larger than
/// [length], the bytes not consumed yet.
class ByteQueue {
  final ListQueue<Uint8List> _blocks = ListQueue<Uint8List>();

  // Bytes of the first block already consumed.
  int _head = 0;
  int _length = 0;
  int _retained = 0;

  /// Called after a block is released, so the owner can queue more.
  void Function()? onRelease;

  /// Bytes not consumed yet.
  int get length => _length;

  /// The sum of `buffer.lengthInBytes` over the blocks held.
  int get retainedBytes => _retained;

  /// The blocks held, the first one possibly partly consumed.
  Iterable<Uint8List> get blocks => _blocks;

  /// Appends [block]. The queue keeps a reference to it until its last byte
  /// is consumed.
  void add(Uint8List block) {
    if (block.isEmpty) return;
    _blocks.add(block);
    _length += block.length;
    _retained += block.buffer.lengthInBytes;
  }

  /// Releases every block.
  void clear() {
    _blocks.clear();
    _head = 0;
    _length = 0;
    _retained = 0;
  }

  /// The next byte, not consumed. The queue must not be empty.
  int peekUint8() => _blocks.first[_head];

  /// Consumes and returns the next byte. The queue must not be empty.
  int readUint8() {
    final block = _blocks.first;
    final value = block[_head++];
    _length--;
    if (_head == block.length) _release();
    return value;
  }

  /// Consumes the next [count] bytes, at most [length], and returns them in
  /// a ByteData that may share a buffer with the queue: read it before the
  /// queue changes.
  ByteData readData(int count) {
    final block = _blocks.first;
    if (block.length - _head >= count) {
      final data = ByteData.sublistView(block, _head, _head + count);
      _head += count;
      _length -= count;
      if (_head == block.length) _release();
      return data;
    }
    return ByteData.sublistView(read(count));
  }

  /// Consumes the next [count] bytes, at most [length], and returns a copy
  /// of them.
  Uint8List read(int count) {
    final result = Uint8List(count);
    var filled = 0;
    while (filled < count) {
      final block = _blocks.first;
      final n = (block.length - _head) < (count - filled)
          ? block.length - _head
          : count - filled;
      result.setRange(filled, filled + n, block, _head);
      filled += n;
      _head += n;
      _length -= n;
      if (_head == block.length) _release();
    }
    return result;
  }

  void _release() {
    final block = _blocks.removeFirst();
    _head = 0;
    _retained -= block.buffer.lengthInBytes;
    onRelease?.call();
  }
}
