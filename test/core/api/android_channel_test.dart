import 'dart:async';
import 'dart:convert';

import 'package:fl_clash/core/api/channels/android_channel.dart';
import 'package:fl_clash/core/api/frame_channel.dart';
import 'package:fl_clash/core/legacy/legacy_channel.dart';
import 'package:flutter/services.dart';
import 'package:flutter_test/flutter_test.dart';

void main() {
  TestWidgetsFlutterBinding.ensureInitialized();

  const channel = MethodChannel(AndroidCoreFrameChannel.channelName);

  late List<MethodCall> nativeCalls;
  late AndroidCoreFrameChannel frames;
  FutureOr<Object?> Function(MethodCall call)? onNativeCall;

  Future<void> pushFromNative(MethodCall call) {
    return TestDefaultBinaryMessengerBinding.instance.defaultBinaryMessenger
        .handlePlatformMessage(
          channel.name,
          const StandardMethodCodec().encodeMethodCall(call),
          (_) {},
        );
  }

  setUp(() {
    nativeCalls = <MethodCall>[];
    onNativeCall = null;
    TestDefaultBinaryMessengerBinding.instance.defaultBinaryMessenger
        .setMockMethodCallHandler(channel, (call) async {
          nativeCalls.add(call);
          return onNativeCall?.call(call);
        });
  });

  tearDown(() async {
    await frames.close();
    TestDefaultBinaryMessengerBinding.instance.defaultBinaryMessenger
        .setMockMethodCallHandler(channel, null);
  });

  test('connect opens a native session and announces generation', () async {
    final sessions = <int>[];
    onNativeCall = (call) => call.method == 'open' ? 7 : true;
    frames = AndroidCoreFrameChannel(onSession: sessions.add);
    final connected = expectLater(
      frames.events,
      emitsInOrder([isA<ChannelConnected>()]),
    );

    frames.connect();
    await connected;

    expect(frames.generation, 1);
    expect(sessions, [7]);
  });

  test('send right after connect is queued until open completes', () async {
    final gate = Completer<int>();
    onNativeCall = (call) {
      if (call.method == 'open') return gate.future;
      return Future.value(true);
    };
    frames = AndroidCoreFrameChannel();
    frames.connect();

    final received = <String>[];
    final sub = frames.frames.listen((frame) {
      received.add(utf8.decode(frame));
    });
    addTearDown(sub.cancel);

    frames.send(utf8.encode('first'));
    frames.send(utf8.encode('second'));
    await Future<void>.delayed(Duration.zero);
    expect(nativeCalls.where((c) => c.method == 'send'), isEmpty);

    gate.complete(42);
    await Future<void>.delayed(const Duration(milliseconds: 20));
    expect(
      nativeCalls
          .where((c) => c.method == 'send')
          .map((c) => utf8.decode((c.arguments as Map)['frame'] as Uint8List)),
      ['first', 'second'],
    );

    await pushFromNative(
      MethodCall('frame', Uint8List.fromList(utf8.encode('pong'))),
    );
    await Future<void>.delayed(Duration.zero);
    expect(received, ['pong']);
  });

  test('round-trips LegacyGoChannel replies and event batches', () async {
    onNativeCall = (call) => Future.value(call.method == 'open' ? 3 : true);
    frames = AndroidCoreFrameChannel();
    final legacy = LegacyGoChannel(frames);
    addTearDown(legacy.close);

    frames.connect();
    await frames.waitUntilConnected(const Duration(seconds: 1));

    final sentBodies = <Map<String, Object?>>[];
    onNativeCall = (call) async {
      if (call.method == 'send') {
        final args = call.arguments as Map;
        final bytes = args['frame'] as Uint8List;
        final body = json.decode(utf8.decode(bytes)) as Map<String, Object?>;
        sentBodies.add(body);
        if (body['method'] == 'init') {
          unawaited(
            pushFromNative(
              MethodCall(
                'frame',
                Uint8List.fromList(
                  utf8.encode(
                    json.encode({
                      'id': body['id'],
                      'result': {'ok': true},
                    }),
                  ),
                ),
              ),
            ),
          );
        }
      }
      return true;
    };

    final reply = await legacy.call('init', arguments: {'foo': 'bar'});
    expect(reply, {'ok': true});
    expect(sentBodies.single['method'], 'init');
    expect(sentBodies.single['arguments'], {'foo': 'bar'});

    final events = legacy.events.first;
    await pushFromNative(
      MethodCall(
        'frame',
        Uint8List.fromList(
          utf8.encode(
            json.encode({
              'method': 'message',
              'arguments': [
                {'type': 'log', 'data': 'hello'},
              ],
            }),
          ),
        ),
      ),
    );
    expect(await events, {'type': 'log', 'data': 'hello'});
  });

  test('native closed frame disconnects and rejects new calls', () async {
    onNativeCall = (call) => Future.value(call.method == 'open' ? 9 : true);
    frames = AndroidCoreFrameChannel();
    final legacy = LegacyGoChannel(frames);
    addTearDown(legacy.close);
    frames.connect();
    await frames.waitUntilConnected(const Duration(seconds: 1));

    final disconnected = expectLater(
      frames.events,
      emits(isA<ChannelDisconnected>()),
    );
    await pushFromNative(const MethodCall('closed', 9));
    await disconnected;

    expect(frames.generation, isNull);
    await expectLater(legacy.call('init'), throwsA(isA<StateError>()));
  });

  test('disconnect closes the native session id', () async {
    onNativeCall = (call) => Future.value(call.method == 'open' ? 11 : true);
    frames = AndroidCoreFrameChannel();
    frames.connect();
    await frames.waitUntilConnected(const Duration(seconds: 1));

    frames.disconnect();
    await Future<void>.delayed(Duration.zero);

    final closes = nativeCalls.where((c) => c.method == 'close');
    expect(closes, hasLength(1));
    expect((closes.single.arguments as Map)['session'], 11);
    expect(frames.generation, isNull);
  });
}
