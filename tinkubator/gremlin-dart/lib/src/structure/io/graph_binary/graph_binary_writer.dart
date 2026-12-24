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

import 'dart:convert';
import 'dart:typed_data';

import 'package:uuid/uuid_value.dart';

import '../../../driver/request_message.dart';
import '../../../process/traversal.dart';
import '../../../structure/graph.dart';
import '../../../structure/pdt.dart';
import 'data_type.dart';

class GraphBinaryWriter {
  static const String _mimeType = 'application/vnd.graphbinary-v4.0';
  static const int _version = 0x84;

  /// The adapters for values the writer has no GraphBinary type for.
  final PdtRegistry? pdtRegistry;

  GraphBinaryWriter([this.pdtRegistry]);

  String get mimeType => _mimeType;

  /// Encodes a single fully-qualified value to its GraphBinary wire form.
  /// Useful for testing and custom serialisation pipelines.
  Uint8List encodeValue(dynamic value) {
    final w = _GraphBinaryValueWriter(pdtRegistry)..writeAny(value);
    return w.takeBytes();
  }

  Uint8List writeRequest(RequestMessage message) {
    final fields = <String, dynamic>{};
    if (message.language.isNotEmpty) fields['language'] = message.language;
    if (message.g != null) fields['g'] = message.g;
    if (message.transactionId != null) {
      fields['transactionId'] = message.transactionId;
    }
    if (message.parameters != null) fields['parameters'] = message.parameters;
    if (message.timeoutMillis != null) {
      fields['timeoutMillis'] = message.timeoutMillis;
    }
    if (message.materializeProperties != null) {
      fields['materializeProperties'] = message.materializeProperties;
    }
    if (message.bulkResults != null) {
      fields['bulkResults'] = message.bulkResults;
    }
    if (message.batchSize != null) {
      fields['batchSize'] = message.batchSize;
    }
    fields.addAll(message.fields);

    final writer = _GraphBinaryValueWriter(pdtRegistry);
    writer.addByte(_version);
    writer.writeMap(fields, fullyQualified: false);
    writer.writeString(message.gremlin, fullyQualified: false);
    return writer.takeBytes();
  }
}

class _GraphBinaryValueWriter {
  static const int _int32Min = -2147483648;
  static const int _int32Max = 2147483647;

  final BytesBuilder _builder = BytesBuilder(copy: false);
  final PdtRegistry? _pdtRegistry;

  _GraphBinaryValueWriter(this._pdtRegistry);

  void addByte(int value) => _builder.addByte(value & 0xff);

  Uint8List takeBytes() => _builder.takeBytes();

  void writeAny(dynamic value) {
    if (value == null) {
      addByte(DataType.unspecifiedNull.code);
      addByte(0x01);
    } else if (value is GInt) {
      writeInt32(value.value);
    } else if (value is GLong) {
      writeInt64(value.value);
    } else if (value is GFloat) {
      writeFloat(value.value);
    } else if (value is GDouble) {
      writeDouble(value.value);
    } else if (value is GShort) {
      writeShort(value.value);
    } else if (value is GByte) {
      writeByte(value.value);
    } else if (value is GChar) {
      writeChar(value.codePoint);
    } else if (value is int) {
      if (value >= _int32Min && value <= _int32Max) {
        writeInt32(value);
      } else {
        writeInt64(value);
      }
    } else if (value is double) {
      writeDouble(value);
    } else if (value is bool) {
      writeBoolean(value);
    } else if (value is GDecimal) {
      writeGDecimal(value);
    } else if (value is BigInt) {
      writeBigInt(value);
    } else if (value is String) {
      writeString(value);
    } else if (value is UuidValue) {
      writeUuid(value);
    } else if (value is DateTime) {
      writeDateTime(value);
    } else if (value is GDateTime) {
      writeGDateTime(value);
    } else if (value is Duration) {
      writeDuration(value);
    } else if (value is GDuration) {
      writeGDuration(value);
    } else if (value is Uint8List) {
      writeBinary(value);
    } else if (value is List) {
      writeList(value);
    } else if (value is Set) {
      writeSet(value);
    } else if (value is Tree) {
      writeTree(value);
    } else if (value is Graph) {
      writeGraph(value);
    } else if (value is Map) {
      writeMap(value);
    } else if (value is VertexProperty) {
      writeVertexProperty(value);
    } else if (value is Vertex) {
      writeVertex(value);
    } else if (value is Edge) {
      writeEdge(value);
    } else if (value is Property) {
      writeProperty(value);
    } else if (value is Path) {
      writePath(value);
    } else if (value is GremlinEnum) {
      writeEnum(value);
    } else if (value is CompositePdt) {
      writeCompositePdt(value);
    } else if (value is PrimitivePdt) {
      writePrimitivePdt(value);
    } else if (writablePdt(_pdtRegistry, value) case final Object pdt) {
      writeAny(pdt);
    } else {
      throw ArgumentError(
        'Unsupported GraphBinary value: ${value.runtimeType}',
      );
    }
  }

  void writeInt32(int value, {bool fullyQualified = true}) {
    _writeHeader(DataType.int_, fullyQualified);
    _writeInt32Bare(value);
  }

  void writeInt64(int value, {bool fullyQualified = true}) {
    _writeHeader(DataType.long, fullyQualified);
    _writeInt64Bare(value);
  }

  void writeFloat(double value, {bool fullyQualified = true}) {
    _writeHeader(DataType.float_, fullyQualified);
    final data = ByteData(4)..setFloat32(0, value, Endian.big);
    _builder.add(data.buffer.asUint8List());
  }

  void writeDouble(double value, {bool fullyQualified = true}) {
    _writeHeader(DataType.double_, fullyQualified);
    final data = ByteData(8)..setFloat64(0, value, Endian.big);
    _builder.add(data.buffer.asUint8List());
  }

  void writeShort(int value, {bool fullyQualified = true}) {
    if (value < -32768 || value > 32767) {
      throw ArgumentError.value(
        value,
        'value',
        'GShort must be in range -32768..32767',
      );
    }
    _writeHeader(DataType.short, fullyQualified);
    final data = ByteData(2)..setInt16(0, value, Endian.big);
    _builder.add(data.buffer.asUint8List());
  }

  // GraphBinary encodes char as the 1 to 4 UTF-8 bytes of the code point.
  void writeChar(int codePoint, {bool fullyQualified = true}) {
    if (codePoint < 0 ||
        codePoint > 0x10FFFF ||
        (codePoint >= 0xD800 && codePoint <= 0xDFFF)) {
      throw ArgumentError.value(
        codePoint,
        'codePoint',
        'GChar must be a Unicode scalar value',
      );
    }
    _writeHeader(DataType.char, fullyQualified);
    _builder.add(utf8.encode(String.fromCharCode(codePoint)));
  }

  void writeByte(int value, {bool fullyQualified = true}) {
    if (value < -128 || value > 127) {
      throw ArgumentError.value(
        value,
        'value',
        'GByte must be in range -128..127',
      );
    }
    _writeHeader(DataType.byte_, fullyQualified);
    addByte(value);
  }

  void writeBoolean(bool value, {bool fullyQualified = true}) {
    _writeHeader(DataType.boolean, fullyQualified);
    addByte(value ? 0x01 : 0x00);
  }

  void writeString(String value, {bool fullyQualified = true}) {
    _writeHeader(DataType.string, fullyQualified);
    final bytes = utf8.encode(value);
    _writeInt32Bare(bytes.length);
    _builder.add(bytes);
  }

  void writeUuid(UuidValue value, {bool fullyQualified = true}) {
    _writeHeader(DataType.uuid, fullyQualified);
    _builder.add(value.toBytes(validate: true));
  }

  void writeDateTime(DateTime value, {bool fullyQualified = true}) {
    _writeHeader(DataType.dateTime, fullyQualified);
    final utc = value.toUtc();
    _writeInt32Bare(utc.year);
    addByte(utc.month);
    addByte(utc.day);
    final nanos =
        BigInt.from(utc.hour * 3600 + utc.minute * 60 + utc.second) *
            BigInt.from(1000000000) +
        BigInt.from(utc.millisecond * 1000000 + utc.microsecond * 1000);
    _writeInt64BareBig(nanos);
    _writeInt32Bare(0);
  }

  // Writes the fields and the offset as given. The ranges are checked again
  // before any byte is written.
  void writeGDateTime(GDateTime value, {bool fullyQualified = true}) {
    GDateTime(
      value.year,
      value.month,
      value.day,
      value.nanoOfDay,
      value.offsetSeconds,
    );
    _writeHeader(DataType.dateTime, fullyQualified);
    _writeInt32Bare(value.year);
    addByte(value.month);
    addByte(value.day);
    _writeInt64Bare(value.nanoOfDay);
    _writeInt32Bare(value.offsetSeconds);
  }

  void writeBinary(Uint8List value, {bool fullyQualified = true}) {
    _writeHeader(DataType.binary, fullyQualified);
    _writeInt32Bare(value.length);
    _builder.add(value);
  }

  void writeDuration(Duration value, {bool fullyQualified = true}) {
    _writeHeader(DataType.duration, fullyQualified);

    final totalNanos = BigInt.from(value.inMicroseconds) * BigInt.from(1000);
    final nanosPerSecond = BigInt.from(1000000000);

    var seconds = totalNanos ~/ nanosPerSecond;
    var nanos = totalNanos.remainder(nanosPerSecond);
    if (nanos.isNegative) {
      seconds -= BigInt.one;
      nanos += nanosPerSecond;
    }

    _writeInt64BareBig(seconds);
    _writeInt32Bare(nanos.toInt());
  }

  // The ranges are checked again before any byte is written.
  void writeGDuration(GDuration value, {bool fullyQualified = true}) {
    GDuration(value.seconds, value.nanos);
    _writeHeader(DataType.duration, fullyQualified);
    _writeInt64Bare(value.seconds);
    _writeInt32Bare(value.nanos);
  }

  void writeGDecimal(GDecimal value, {bool fullyQualified = true}) {
    _writeHeader(DataType.bigDecimal, fullyQualified);
    _writeInt32Bare(value.scale);
    final bytes = _bigIntToBytes(value.unscaled);
    _writeInt32Bare(bytes.length);
    _builder.add(bytes);
  }

  void writeBigInt(BigInt value, {bool fullyQualified = true}) {
    _writeHeader(DataType.bigInt, fullyQualified);
    final bytes = _bigIntToBytes(value);
    _writeInt32Bare(bytes.length);
    _builder.add(bytes);
  }

  Uint8List _bigIntToBytes(BigInt value) {
    if (value == BigInt.zero) return Uint8List.fromList([0x00]);
    if (value > BigInt.zero) {
      final bytes = <int>[];
      var v = value;
      while (v > BigInt.zero) {
        bytes.add((v & BigInt.from(0xFF)).toInt());
        v >>= 8;
      }
      final result = bytes.reversed.toList();
      // Prepend 0x00 if MSB is set, to preserve positive sign.
      if (result[0] & 0x80 != 0) result.insert(0, 0x00);
      return Uint8List.fromList(result);
    } else {
      // Negative: compute minimum-length two's-complement encoding.
      int byteCount = 1;
      var limit = BigInt.from(0x80);
      while (-value > limit) {
        byteCount++;
        limit <<= 8;
      }
      var twos = (BigInt.one << (byteCount * 8)) + value;
      final bytes = <int>[];
      for (var i = 0; i < byteCount; i++) {
        bytes.add((twos & BigInt.from(0xFF)).toInt());
        twos >>= 8;
      }
      return Uint8List.fromList(bytes.reversed.toList());
    }
  }

  void writeList(List<dynamic> value, {bool fullyQualified = true}) {
    _writeHeader(DataType.list, fullyQualified);
    _writeInt32Bare(value.length);
    for (final item in value) {
      writeAny(item);
    }
  }

  void writeSet(Set<dynamic> value, {bool fullyQualified = true}) {
    _writeHeader(DataType.set_, fullyQualified);
    _writeInt32Bare(value.length);
    for (final item in value) {
      writeAny(item);
    }
  }

  void writeMap(Map<dynamic, dynamic> value, {bool fullyQualified = true}) {
    _writeHeader(DataType.map, fullyQualified);
    _writeInt32Bare(value.length);
    for (final entry in value.entries) {
      // Map entries are always fully-qualified, even when the map container is
      // written as a bare value by a surrounding serializer.
      _writeMapEntry(entry.key);
      _writeMapEntry(entry.value);
    }
  }

  void _writeMapEntry(dynamic value) {
    writeAny(value);
  }

  void writeVertex(Vertex value, {bool fullyQualified = true}) {
    _writeHeader(DataType.vertex, fullyQualified);
    writeAny(value.id);
    writeList(value.labels.toList(), fullyQualified: false);
    writeList(value.properties, fullyQualified: true);
  }

  void writeEdge(Edge value, {bool fullyQualified = true}) {
    _writeHeader(DataType.edge, fullyQualified);
    writeAny(value.id);
    writeList(value.labels.toList(), fullyQualified: false);
    writeAny(value.inV.id);
    writeList(value.inV.labels.toList(), fullyQualified: false);
    writeAny(value.outV.id);
    writeList(value.outV.labels.toList(), fullyQualified: false);
    writeAny(null);
    writeList(value.properties, fullyQualified: true);
  }

  void writeVertexProperty(VertexProperty value, {bool fullyQualified = true}) {
    _writeHeader(DataType.vertexProperty, fullyQualified);
    writeAny(value.id);
    writeList([value.key], fullyQualified: false);
    writeAny(value.value);
    writeAny(null);
    writeList(value.properties, fullyQualified: true);
  }

  void writeProperty(Property value, {bool fullyQualified = true}) {
    _writeHeader(DataType.property, fullyQualified);
    writeString(value.key, fullyQualified: false);
    writeAny(value.value);
    writeAny(null);
  }

  void writePath(Path value, {bool fullyQualified = true}) {
    _writeHeader(DataType.path, fullyQualified);
    writeList(value.labels.map((labels) => labels.toSet()).toList());
    writeList(value.objects);
  }

  void writeTree(Tree value, {bool fullyQualified = true}) {
    _writeHeader(DataType.tree, fullyQualified);
    _writeTreeValue(value);
  }

  void _writeTreeValue(Tree value) {
    _writeInt32Bare(value.length);
    for (final entry in value.entries) {
      writeAny(entry.key);
      _writeTreeValue(entry.value);
    }
  }

  void writeGraph(Graph value, {bool fullyQualified = true}) {
    _writeHeader(DataType.graph, fullyQualified);
    _writeInt32Bare(value.vertices.length);
    for (final vertex in value.vertices) {
      _writeGraphVertex(vertex);
    }
    _writeInt32Bare(value.edges.length);
    for (final edge in value.edges) {
      _writeGraphEdge(edge);
    }
  }

  void _writeGraphVertex(Vertex value) {
    writeAny(value.id);
    writeList(value.labels.toList(), fullyQualified: false);
    final properties = value.properties.whereType<VertexProperty>().toList();
    _writeInt32Bare(properties.length);
    for (final property in properties) {
      writeAny(property.id);
      writeList([property.key], fullyQualified: false);
      writeAny(property.value);
      writeAny(null);
      writeList(property.properties, fullyQualified: false);
    }
  }

  void _writeGraphEdge(Edge value) {
    writeAny(value.id);
    writeList(value.labels.toList(), fullyQualified: false);
    writeAny(value.inV.id);
    writeAny(null);
    writeAny(value.outV.id);
    writeAny(null);
    writeAny(null);
    writeList(value.properties, fullyQualified: false);
  }

  void writeEnum(GremlinEnum value, {bool fullyQualified = true}) {
    final type = switch (value) {
      Direction() => DataType.direction,
      Merge() => DataType.merge,
      T() => DataType.t,
      GType() => DataType.gType,
      _ => throw ArgumentError(
        'Unsupported GraphBinary enum: ${value.typeName}',
      ),
    };
    _writeHeader(type, fullyQualified);
    writeString(value.gremlinName, fullyQualified: true);
  }

  void writeCompositePdt(CompositePdt value, {bool fullyQualified = true}) {
    _writeHeader(DataType.compositePdt, fullyQualified);
    writeString(value.name);
    writeMap(value.fields);
  }

  void writePrimitivePdt(PrimitivePdt value, {bool fullyQualified = true}) {
    _writeHeader(DataType.primitivePdt, fullyQualified);
    writeString(value.name);
    writeString(value.value);
  }

  void _writeHeader(DataType type, bool fullyQualified) {
    if (fullyQualified) {
      addByte(type.code);
      addByte(0x00);
    }
  }

  void _writeInt32Bare(int value) {
    final data = ByteData(4)..setInt32(0, value, Endian.big);
    _builder.add(data.buffer.asUint8List());
  }

  void _writeInt64Bare(int value) => _writeInt64BareBig(BigInt.from(value));

  void _writeInt64BareBig(BigInt value) {
    var unsigned = value;
    if (value.isNegative) {
      unsigned += BigInt.one << 64;
    }
    final bytes = Uint8List(8);
    for (var i = 7; i >= 0; i--) {
      bytes[i] = (unsigned & BigInt.from(0xff)).toInt();
      unsigned >>= 8;
    }
    _builder.add(bytes);
  }
}
