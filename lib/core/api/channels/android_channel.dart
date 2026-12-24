import 'dart:async';

import 'package:fl_clash/common/common.dart';
import 'package:fl_clash/core/api/frame_channel.dart';
import 'package:fl_clash/enum/enum.dart';
import 'package:flutter/services.dart';

/// Session frames carried over gomobile's `Mobile.invokeMethod` and
/// `Mobile.setEventListener` through Kotlin's `CoreSessionChannel`, instead of
/// `libconcord.so` (which only exists on desktop FFI builds).
final class AndroidCoreFrameChannel implements SessionFrameChannel {
  static const String channelName = '$packageName/coreSession';

  final MethodChannel _channel;
  final void Function(int session)? _onSession;
  final StreamController<Uint8List> _frames =
      StreamController<Uint8List>.broadcast();
  final StreamController<ChannelEvent> _events =
      StreamController<ChannelEvent>.broadcast();

  int? _session;
  Future<int>? _opening;
  int _generation = 0;
  bool _closed = false;
  Future<void> _writes = Future<void>.value();

  AndroidCoreFrameChannel({
    MethodChannel? channel,
    void Function(int session)? onSession,
  }) : _channel = channel ?? const MethodChannel(channelName),
       _onSession = onSession {
    _channel.setMethodCallHandler(_onMethodCall);
  }

  @override
  Stream<Uint8List> get frames => _frames.stream;

  @override
  Stream<ChannelEvent> get events => _events.stream;

  @override
  int? get generation => _session == null ? null : _generation;

  @override
  void connect() {
    if (_session != null || _opening != null) {
      return;
    }
    if (_closed) {
      throw StateError('The Core channel is closed');
    }
    final generation = ++_generation;
    final completer = Completer<int>();
    final future = completer.future;
    _opening = future;
    unawaited(_open(generation, future, completer));
  }

  Future<void> _open(
    int generation,
    Future<int> future,
    Completer<int> completer,
  ) async {
    try {
      final session = await _channel.invokeMethod<int>('open');
      if (session == null || session == 0) {
        throw StateError('The Core did not open a session');
      }
      if (!identical(_opening, future) || _closed) {
        if (!completer.isCompleted) {
          completer.completeError(StateError('The Core session was closed'));
        }
        await _closeNative(session);
        return;
      }
      _opening = null;
      _session = session;
      completer.complete(session);
      _events.add(ChannelConnected(generation));
      _onSession?.call(session);
    } catch (error) {
      if (!completer.isCompleted) {
        completer.completeError(error);
      }
      if (identical(_opening, future)) {
        _opening = null;
        disconnect(error);
      }
    }
  }

  @override
  void disconnect([Object? error]) {
    final session = _session;
    if (session == null && _opening == null) {
      return;
    }
    _session = null;
    _opening = null;
    if (session != null) {
      unawaited(_closeNative(session));
    }
    _events.add(ChannelDisconnected(_generation, error: error));
  }

  Future<void> _closeNative(int session) async {
    try {
      await _channel.invokeMethod<void>('close', {'session': session});
    } catch (error) {
      commonPrint.log(
        'Unable to close the Core session: $error',
        logLevel: LogLevel.warning,
      );
    }
  }

  @override
  void send(List<int> frame) {
    if (_closed || (_session == null && _opening == null)) {
      throw StateError('The Core session is closed');
    }
    final data = frame is Uint8List ? frame : Uint8List.fromList(frame);
    _writes = _writes.then((_) => _write(data)).catchError((Object error) {
      disconnect(error);
    });
  }

  Future<void> _write(Uint8List data) async {
    final opening = _session == null ? _opening : null;
    final session = _session ?? (opening == null ? null : await opening);
    if (session == null || _session != session) {
      return;
    }
    try {
      final sent = await _channel.invokeMethod<bool>('send', {
        'session': session,
        'frame': data,
      });
      if (sent == false && _session == session) {
        disconnect(StateError('The Core ended the session'));
      }
    } catch (error) {
      if (_session == session) {
        disconnect(error);
      }
    }
  }

  Future<Object?> _onMethodCall(MethodCall call) async {
    switch (call.method) {
      case 'frame':
        final arguments = call.arguments;
        if (arguments is Uint8List) {
          _frames.add(arguments);
        } else if (arguments is List<int>) {
          _frames.add(Uint8List.fromList(arguments));
        }
        return null;
      case 'closed':
        final id = (call.arguments as num?)?.toInt();
        if (id != null && id == _session) {
          disconnect(StateError('The Core ended the session'));
        }
        return null;
      default:
        throw MissingPluginException('Unknown method ${call.method}');
    }
  }

  @override
  Future<int> waitUntilConnected(Duration timeout) {
    final live = generation;
    if (live != null) {
      return Future.value(live);
    }
    return events
        .firstWhere((event) => event is ChannelConnected)
        .then((event) => (event as ChannelConnected).generation)
        .timeout(timeout);
  }

  @override
  Future<void> close() async {
    _closed = true;
    disconnect();
    _channel.setMethodCallHandler(null);
    await _frames.close();
    await _events.close();
  }
}
