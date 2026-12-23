import 'dart:async';
import 'dart:convert';
import 'dart:io';
import 'dart:typed_data';

import 'package:fl_clash/core/api/errors.dart';
import 'package:fl_clash/core/api/frame_channel.dart';

final _encoder = JsonUtf8Encoder();
final _decoder = utf8.decoder.fuse(json.decoder);

/// Minimal wire adapter speaking the legacy Go core protocol (`core/method.go`):
///   Request:  {"id": "...", "method": "area.verb", "arguments": ...}
///   Response: {"id": "...", "result": ..., "error": {"code", "message", "details"}, "file": "..."}
///   Event:    {"method": "message", "arguments": [{"type": "...", "data": ...}, ...]}
///
/// Reuses upstream's [FrameChannel] (FFI on Android, Unix socket / named pipe on desktop)
/// so `lib/core/api/core_client.dart` stays untouched for future upstream UI merges.
final class LegacyGoChannel {
  final FrameChannel frames;
  final Duration defaultTimeout;

  final Map<String, Completer<Object?>> _pending = {};
  final StreamController<Map<String, Object?>> _events =
      StreamController<Map<String, Object?>>.broadcast();

  StreamSubscription<Uint8List>? _frameSub;
  StreamSubscription<ChannelEvent>? _eventSub;
  int _nextId = 1;
  bool _closed = false;

  LegacyGoChannel(
    this.frames, {
    this.defaultTimeout = const Duration(minutes: 3),
  }) {
    _frameSub = frames.frames.listen(_onFrame);
    _eventSub = frames.events.listen(_onChannelEvent);
  }

  Stream<Map<String, Object?>> get events => _events.stream;

  Future<Object?> call(
    String method, {
    Object? arguments,
    Duration? timeout,
    Future<void>? abort,
  }) async {
    if (_closed) {
      throw const CoreMethodException(
        code: 'closed',
        message: 'LegacyGoChannel is closed',
      );
    }
    final id = (_nextId++).toString();
    final completer = Completer<Object?>();
    _pending[id] = completer;

    final payload = <String, Object?>{
      'id': id,
      'method': method,
      'arguments': ?arguments,
    };

    try {
      frames.send(Uint8List.fromList(_encoder.convert(payload)));
    } catch (error, stackTrace) {
      _pending.remove(id);
      if (!completer.isCompleted) {
        completer.completeError(error, stackTrace);
      }
      return completer.future;
    }

    if (abort != null) {
      unawaited(
        abort.whenComplete(() {
          final pending = _pending.remove(id);
          if (pending != null && !pending.isCompleted) {
            pending.completeError(
              CoreMethodException(
                code: 'cancelled',
                message: '$method aborted',
              ),
            );
          }
        }),
      );
    }

    final effectiveTimeout = timeout ?? defaultTimeout;
    return completer.future.timeout(
      effectiveTimeout,
      onTimeout: () {
        _pending.remove(id);
        throw CoreMethodException(
          code: 'timeout',
          message: '$method timed out after ${effectiveTimeout.inSeconds}s',
        );
      },
    );
  }

  void _onFrame(Uint8List bytes) {
    final Object? decoded;
    try {
      decoded = _decoder.convert(bytes);
    } catch (_) {
      return;
    }
    if (decoded is! Map) {
      return;
    }
    final map = Map<String, Object?>.from(decoded);

    // Push event batch from Go core (`core/message.go`)
    if (map.containsKey('method')) {
      final args = map['arguments'];
      final items = args is List ? args : [args];
      for (final item in items.whereType<Map>()) {
        _events.add(Map<String, Object?>.from(item));
      }
      return;
    }

    final id = map['id']?.toString();
    if (id == null) {
      return;
    }
    final completer = _pending.remove(id);
    if (completer == null || completer.isCompleted) {
      return;
    }

    final err = map['error'];
    if (err is Map) {
      completer.completeError(
        CoreMethodException(
          code: err['code']?.toString() ?? 'error',
          message: err['message']?.toString() ?? 'Unknown Go core error',
        ),
      );
      return;
    }

    final spillFile = map['file'];
    if (spillFile is String && spillFile.isNotEmpty) {
      _resolveSpillFile(spillFile, completer);
      return;
    }

    completer.complete(map['result']);
  }

  Future<void> _resolveSpillFile(
    String path,
    Completer<Object?> completer,
  ) async {
    try {
      final file = File(path);
      final text = await file.readAsString();
      unawaited(file.delete().catchError((_) => file));
      final value = json.decode(text);
      if (!completer.isCompleted) {
        completer.complete(value);
      }
    } catch (error, stackTrace) {
      if (!completer.isCompleted) {
        completer.completeError(error, stackTrace);
      }
    }
  }

  void _onChannelEvent(ChannelEvent event) {
    if (event is ChannelDisconnected) {
      final pending = List.of(_pending.values);
      _pending.clear();
      for (final completer in pending) {
        if (!completer.isCompleted) {
          completer.completeError(
            CoreMethodException(
              code: 'disconnected',
              message: 'Core disconnected: ${event.error}',
            ),
          );
        }
      }
    }
  }

  Future<void> close() async {
    if (_closed) return;
    _closed = true;
    await _frameSub?.cancel();
    await _eventSub?.cancel();
    for (final completer in _pending.values) {
      if (!completer.isCompleted) {
        completer.completeError(
          const CoreMethodException(
            code: 'closed',
            message: 'LegacyGoChannel closed',
          ),
        );
      }
    }
    _pending.clear();
    await _events.close();
  }
}
